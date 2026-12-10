// Package hostfault_test runs a whole predastore host against a peer that
// fails, through the S3 API. It is its own package because each test waits
// out real QUIC timeouts, which the root package's time budget cannot take.
package hostfault_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/mulgadc/bluebottle/pkg/masterkey"
	"github.com/mulgadc/predastore"
	"github.com/mulgadc/predastore/internal/config"
	"github.com/mulgadc/predastore/internal/testcerts"
	"github.com/mulgadc/predastore/internal/transport"
	"github.com/stretchr/testify/require"
)

const (
	region    = "ap-southeast-2"
	bucket    = "hostfault"
	account   = "123456789012"
	accessKey = "AKIAHOSTFAULTTEST000"
	secretKey = "hostfault-secret-key-for-tests-only-0000"
)

// silentPeer is a UDP socket that reads QUIC datagrams and never answers, as a
// blob node stopped with SIGSTOP does. Each dial attempt sends its Initial
// packets under its own destination connection ID, so the IDs count the dials.
type silentPeer struct {
	conn  *net.UDPConn
	mu    sync.Mutex
	dials map[string]struct{}
}

func newSilentPeer(t *testing.T, ip string) *silentPeer {
	t.Helper()
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP(ip)})
	require.NoError(t, err)
	p := &silentPeer{conn: conn, dials: make(map[string]struct{})}
	t.Cleanup(func() { _ = conn.Close() })
	go p.read()
	return p
}

func (p *silentPeer) port() int { return p.conn.LocalAddr().(*net.UDPAddr).Port }

func (p *silentPeer) read() {
	buf := make([]byte, 2048)
	for {
		n, _, err := p.conn.ReadFromUDP(buf)
		if err != nil {
			return
		}
		// A long header: form bit set, 4 bytes of version, then the
		// destination connection ID's length and bytes.
		if n < 6 || buf[0]&0x80 == 0 {
			continue
		}
		idLen := int(buf[5])
		if 6+idLen > n {
			continue
		}
		p.mu.Lock()
		p.dials[string(buf[6:6+idLen])] = struct{}{}
		p.mu.Unlock()
	}
}

func (p *silentPeer) attempts() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.dials)
}

// freeUDPPort takes a UDP port on 127.0.0.1 from the kernel and hands it back,
// for a node whose QUIC listener the host binds itself.
func freeUDPPort(t *testing.T) int {
	t.Helper()
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1")})
	require.NoError(t, err)
	port := conn.LocalAddr().(*net.UDPAddr).Port
	require.NoError(t, conn.Close())
	return port
}

func freeTCPPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := ln.Addr().(*net.TCPAddr).Port
	require.NoError(t, ln.Close())
	return port
}

type gate struct {
	base   string
	client *http.Client
}

// startHostWithSilentBlobNode runs host 1 (a gate, a meta replica and blob
// nodes 3 and 4) of a cluster whose blob node 5 is on host 2, which is only
// the silent peer. Host 1 dials node 5 over QUIC and never gets an answer.
func startHostWithSilentBlobNode(t *testing.T, peer *silentPeer) gate {
	t.Helper()
	return startHost(t, []config.Node{
		{ID: 2, Role: config.RoleMeta, Port: freeUDPPort(t)},
		{ID: 3, Role: config.RoleBlob, Port: freeUDPPort(t)},
		{ID: 4, Role: config.RoleBlob, Port: freeUDPPort(t)},
	}, config.Node{ID: 5, Role: config.RoleBlob, Port: peer.port()})
}

// startHost runs host 1, a gate and the given nodes, in a cluster whose host 2
// holds only the silent node at 127.0.0.2.
func startHost(t *testing.T, local []config.Node, silent config.Node) gate {
	t.Helper()
	certPath, keyPath, roots := testcerts.Generate(t)

	secret := make([]byte, 32)
	_, err := rand.Read(secret)
	require.NoError(t, err)
	key, err := masterkey.New(secret)
	require.NoError(t, err)

	gatePort := freeTCPPort(t)
	cfg := &config.Config{
		Version: config.Version,
		Region:  region,
		RS:      config.RS{Data: 2, Parity: 1},
		Hosts: []config.Host{
			{
				ID: 1, Addr: "127.0.0.1", DataDir: t.TempDir(), TLSCert: certPath, TLSKey: keyPath,
				Nodes: append([]config.Node{
					{ID: 1, Role: config.RoleGate, Port: gatePort, BindAddr: "127.0.0.1"},
				}, local...),
			},
			{
				ID: 2, Addr: "127.0.0.2", DataDir: t.TempDir(), TLSCert: certPath, TLSKey: keyPath,
				Nodes: []config.Node{silent},
			},
		},
		Buckets: []config.Bucket{{Name: bucket, Region: region, AccountID: account}},
		Auth: []config.AuthEntry{{
			AccessKeyID: accessKey, SecretAccessKey: secretKey, AccountID: account,
			Policy: []config.PolicyRule{{Bucket: "*", Actions: []string{"s3:*"}}},
		}},
	}
	require.NoError(t, cfg.Validate())

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- predastore.Run(ctx, predastore.Options{Config: cfg, HostID: 1, MasterKey: key})
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			t.Error("host did not stop")
		}
	})

	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}}}
	return gate{base: "https://127.0.0.1:" + strconv.Itoa(gatePort), client: client}
}

func (g gate) do(t *testing.T, method, key string, body []byte) (int, []byte) {
	t.Helper()
	return g.doAt(t, method, "/"+bucket+"/"+key, body)
}

// doAt sends a signed request to a path on the gate, for a request that names
// a bucket other than the configured one.
func (g gate) doAt(t *testing.T, method, path string, body []byte) (int, []byte) {
	t.Helper()
	url := g.base + path
	req, err := http.NewRequest(method, url, bytes.NewReader(body)) //nolint:noctx // bounded by the client and the test.
	require.NoError(t, err)
	req.ContentLength = int64(len(body))
	sum := sha256.Sum256(body)
	payloadHash := hex.EncodeToString(sum[:])
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)
	signer := v4.NewSigner(func(o *v4.SignerOptions) { o.DisableURIPathEscaping = true })
	require.NoError(t, signer.SignHTTP(context.Background(),
		aws.Credentials{AccessKeyID: accessKey, SecretAccessKey: secretKey},
		req, payloadHash, "s3", region, time.Now().UTC()))

	resp, err := g.client.Do(req)
	if err != nil {
		return 0, []byte(err.Error())
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, out
}

// firstPut retries the first PUT until the host has started and elected its
// meta leader. It answers once the first dial to the silent node has timed
// out, since the stripe waits for every holder's dial.
func (g gate) firstPut(t *testing.T, key string, body []byte) {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	var status int
	var last []byte
	for time.Now().Before(deadline) {
		status, last = g.do(t, http.MethodPut, key, body)
		if status == http.StatusOK {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("first PUT never answered 200: last status %d: %s", status, last)
}

// After one dial to a silent blob node has timed out, a gate must not make each
// later PUT wait for another dial to it: two holders answer, which meets the
// RS(2,1) write floor at once. Seen in the E2E nightly gate failover test,
// where every PUT on a peer gate took 5-10 s while one node was frozen.
func TestGateDoesNotRedialASilentBlobNodeOnEachPut(t *testing.T) {
	peer := newSilentPeer(t, "127.0.0.2")
	g := startHostWithSilentBlobNode(t, peer)

	g.firstPut(t, "first", []byte("first object"))
	require.Positive(t, peer.attempts(), "the host never dialled the silent node")

	bodies := make(map[string][]byte)
	before := peer.attempts()
	start := time.Now()
	for i := range 5 {
		key := fmt.Sprintf("object-%d", i)
		body := []byte("body of " + key)
		status, out := g.do(t, http.MethodPut, key, body)
		require.Equal(t, http.StatusOK, status, "PUT %s: %s", key, out)
		bodies[key] = body
	}
	elapsed := time.Since(start)
	dials := peer.attempts() - before
	t.Logf("5 PUTs took %s and made %d new dials to the silent node", elapsed, dials)

	require.Less(t, elapsed, transport.DialHandshakeIdleTimeout(),
		"5 PUTs took %s and made %d new dials to the silent node: each PUT waited for a dial to it", elapsed, dials)
	require.LessOrEqual(t, dials, 2,
		"5 PUTs made %d new dials to the silent node", dials)

	for key, want := range bodies {
		status, got := g.do(t, http.MethodGet, key, nil)
		require.Equal(t, http.StatusOK, status, "GET %s: %s", key, got)
		require.Equal(t, want, got, "GET %s", key)
	}

	// An overwrite also releases the old object's shards, which is a second
	// round of dials to its holders, the silent node among them.
	start = time.Now()
	overwrite := []byte("first object, overwritten")
	status, out := g.do(t, http.MethodPut, "first", overwrite)
	elapsed = time.Since(start)
	require.Equal(t, http.StatusOK, status, "overwrite: %s", out)
	t.Logf("the overwrite took %s", elapsed)
	require.Less(t, elapsed, transport.DialHandshakeIdleTimeout(),
		"an overwrite waited for a dial to the silent node")
	status, got := g.do(t, http.MethodGet, "first", nil)
	require.Equal(t, http.StatusOK, status, "GET first: %s", got)
	require.Equal(t, overwrite, got)
}
