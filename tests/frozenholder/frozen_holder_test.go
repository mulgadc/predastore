// Package frozenholder_test runs two predastore hosts in one process, with a
// UDP relay in front of the second host's blob node, and freezes the relay to
// act as a holder whose process was stopped with SIGSTOP after the gate had
// pooled a connection to it. Each test waits out real QUIC timers, so the
// package is kept apart from the root package's time budget.
package frozenholder_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/mulgadc/bluebottle/pkg/masterkey"
	"github.com/mulgadc/predastore"
	"github.com/mulgadc/predastore/internal/config"
	"github.com/stretchr/testify/require"
)

const (
	region    = "ap-southeast-2"
	bucket    = "frozenholder"
	account   = "123456789012"
	accessKey = "AKIAFROZENHOLDER0000"
	secretKey = "frozenholder-secret-key-for-tests-only00"

	// frozenHolderBound is how long a PUT may wait for a holder that stopped
	// answering on a pooled connection. It is above the blob lane's 10 s idle
	// timeout and far below the 45 s shard commit bound.
	frozenHolderBound = 15 * time.Second

	// quietPause is a stop that a live holder can make, for example under
	// memory pressure. It is more than two keepalive periods of the blob lane
	// and less than its idle timeout.
	quietPause = 6 * time.Second

	holderNode = 5
)

// Hosts verify a QUIC peer against the system roots, which a process reads
// once, so the one certificate every test uses is trusted through
// SSL_CERT_FILE before any test runs, as a deployment does.
var certPath, keyPath string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "frozenholder-certs")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	certPath, keyPath, err = writeCert(dir)
	if err == nil {
		err = os.Setenv("SSL_CERT_FILE", certPath)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		_ = os.RemoveAll(dir)
		os.Exit(1)
	}
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

// writeCert writes a self-signed certificate for both hosts' addresses.
func writeCert(dir string) (string, string, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return "", "", err
	}
	tmpl := x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "frozenholder-test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("127.0.0.2")},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
	if err != nil {
		return "", "", err
	}
	ecKey, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return "", "", err
	}
	cert := filepath.Join(dir, "cert.pem")
	keyFile := filepath.Join(dir, "key.pem")
	if err := os.WriteFile(cert, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		return "", "", err
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: ecKey}), 0o600); err != nil {
		return "", "", err
	}
	return cert, keyFile, nil
}

// relay forwards QUIC datagrams between the gate and a blob node, and drops
// every datagram in both directions while it is frozen.
type relay struct {
	front *net.UDPConn
	back  *net.UDPAddr

	frozen   atomic.Bool
	answered atomic.Int64
	sent     atomic.Int64

	mu    sync.Mutex
	ups   map[string]*net.UDPConn
	conns map[string]struct{}
}

// newRelay listens on frontIP at a free port and forwards to the same port on
// backIP, where the holder binds.
func newRelay(t *testing.T, frontIP, backIP string) *relay {
	t.Helper()
	front, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP(frontIP)})
	require.NoError(t, err)
	port := front.LocalAddr().(*net.UDPAddr).Port
	r := &relay{
		front: front,
		back:  &net.UDPAddr{IP: net.ParseIP(backIP), Port: port},
		ups:   make(map[string]*net.UDPConn),
		conns: make(map[string]struct{}),
	}
	t.Cleanup(func() {
		_ = front.Close()
		r.mu.Lock()
		defer r.mu.Unlock()
		for _, up := range r.ups {
			_ = up.Close()
		}
	})
	go r.run()
	return r
}

func (r *relay) port() int { return r.back.Port }

func (r *relay) run() {
	buf := make([]byte, 65535)
	for {
		n, client, err := r.front.ReadFromUDP(buf)
		if err != nil {
			return
		}
		r.noteInitial(buf[:n])
		if r.frozen.Load() {
			continue
		}
		up, err := r.upstream(client)
		if err != nil {
			return
		}
		r.sent.Add(int64(n))
		_, _ = up.Write(buf[:n])
	}
}

// noteInitial records the source connection ID of each client Initial packet,
// so the count of IDs is the count of connections the gate opened.
func (r *relay) noteInitial(b []byte) {
	if len(b) < 7 || b[0]&0x80 == 0 || (b[0]&0x30)>>4 != 0 {
		return
	}
	at := 6 + int(b[5])
	if at >= len(b) {
		return
	}
	scidLen := int(b[at])
	if at+1+scidLen > len(b) {
		return
	}
	r.mu.Lock()
	r.conns[string(b[at+1:at+1+scidLen])] = struct{}{}
	r.mu.Unlock()
}

func (r *relay) upstream(client *net.UDPAddr) (*net.UDPConn, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if up, ok := r.ups[client.String()]; ok {
		return up, nil
	}
	up, err := net.DialUDP("udp", nil, r.back)
	if err != nil {
		return nil, err
	}
	r.ups[client.String()] = up
	go func() {
		buf := make([]byte, 65535)
		for {
			n, err := up.Read(buf)
			if err != nil {
				return
			}
			if r.frozen.Load() {
				continue
			}
			r.answered.Add(1)
			_, _ = r.front.WriteToUDP(buf[:n], client)
		}
	}()
	return up, nil
}

func (r *relay) connections() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.conns)
}

// shardFailures counts "Shard write failed" records that name the holder.
type shardFailures struct {
	slog.Handler
	n *atomic.Int64
}

func (h shardFailures) Handle(ctx context.Context, rec slog.Record) error {
	if rec.Message == "Shard write failed; the stripe is short one holder" {
		rec.Attrs(func(a slog.Attr) bool {
			if a.Key == "node" && a.Value.String() == strconv.Itoa(holderNode) {
				h.n.Add(1)
			}
			return true
		})
	}
	return h.Handler.Handle(ctx, rec)
}

func (h shardFailures) WithAttrs(as []slog.Attr) slog.Handler {
	return shardFailures{Handler: h.Handler.WithAttrs(as), n: h.n}
}

func (h shardFailures) WithGroup(name string) slog.Handler {
	return shardFailures{Handler: h.Handler.WithGroup(name), n: h.n}
}

func countShardFailures(t *testing.T) *atomic.Int64 {
	t.Helper()
	prev := slog.Default()
	n := &atomic.Int64{}
	// A fresh handler: wrapping the default one would route the log package
	// back into slog and deadlock.
	slog.SetDefault(slog.New(shardFailures{Handler: slog.NewTextHandler(os.Stderr, nil), n: n}))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return n
}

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

// startCluster runs host 1 (a gate, a meta replica and blob nodes 3 and 4) and
// host 2 (blob node 5). Host 2 binds 127.0.0.3 and is dialled at 127.0.0.2,
// where the relay forwards to it, as a host behind NAT is.
func startCluster(t *testing.T, r *relay) gate {
	t.Helper()
	pemBytes, err := os.ReadFile(certPath)
	require.NoError(t, err)
	roots := x509.NewCertPool()
	require.True(t, roots.AppendCertsFromPEM(pemBytes))

	secret := make([]byte, 32)
	_, err = rand.Read(secret)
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
				Nodes: []config.Node{
					{ID: 1, Role: config.RoleGate, Port: gatePort, BindAddr: "127.0.0.1"},
					{ID: 2, Role: config.RoleMeta, Port: freeUDPPort(t)},
					{ID: 3, Role: config.RoleBlob, Port: freeUDPPort(t)},
					{ID: 4, Role: config.RoleBlob, Port: freeUDPPort(t)},
				},
			},
			{
				ID: 2, Addr: "127.0.0.2", BindAddr: "127.0.0.3", DataDir: t.TempDir(),
				TLSCert: certPath, TLSKey: keyPath,
				Nodes: []config.Node{{ID: holderNode, Role: config.RoleBlob, Port: r.port()}},
			},
		},
		Buckets: []config.Bucket{{Name: bucket, Region: region, AccountID: account}},
		Auth: []config.AuthEntry{{
			AccessKeyID: accessKey, SecretAccessKey: secretKey, AccountID: account,
			Policy: []config.PolicyRule{{Bucket: "*", Actions: []string{"s3:*"}}},
		}},
	}
	require.NoError(t, cfg.Validate())

	for _, hostID := range []config.HostID{2, 1} {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- predastore.Run(ctx, predastore.Options{Config: cfg, HostID: hostID, MasterKey: key})
		}()
		t.Cleanup(func() {
			r.frozen.Store(false)
			cancel()
			select {
			case <-done:
			case <-time.After(30 * time.Second):
				t.Errorf("host %d did not stop", hostID)
			}
		})
	}

	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}}}
	return gate{base: "https://127.0.0.1:" + strconv.Itoa(gatePort), client: client}
}

func (g gate) do(t *testing.T, method, key string, body []byte) (int, []byte) {
	t.Helper()
	url := g.base + "/" + bucket + "/" + key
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

// warmUp retries a PUT until the hosts have started and elected a meta leader,
// and then until one PUT wrote its shard to the holder through the relay with
// no shard failure, so the gate holds a pooled connection to it.
func (g gate) warmUp(t *testing.T, r *relay, failures *atomic.Int64) {
	t.Helper()
	body := make([]byte, 1<<20)
	_, err := rand.Read(body)
	require.NoError(t, err)
	deadline := time.Now().Add(90 * time.Second)
	for i := 0; time.Now().Before(deadline); i++ {
		sent, failed := r.sent.Load(), failures.Load()
		status, _ := g.do(t, http.MethodPut, fmt.Sprintf("warm-%d", i), body)
		if status == http.StatusOK && r.sent.Load()-sent >= int64(len(body))/2 && failures.Load() == failed {
			return
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("the gate never wrote a shard to the holder through the relay")
}

func (g gate) requireRead(t *testing.T, key string, want []byte) {
	t.Helper()
	status, got := g.do(t, http.MethodGet, key, nil)
	require.Equal(t, http.StatusOK, status, "GET %s: %s", key, got)
	require.Equal(t, want, got, "GET %s", key)
}

// A holder that stops answering after the gate pooled a connection to it must
// not hold a PUT for the shard commit bound. Two holders answer, which meets
// the RS(2,1) write floor. Seen in the E2E nightly gate failover test, where
// PUTs on a peer gate waited for a frozen node's pooled connection.
func TestPutDoesNotWaitOutAPooledConnectionToAFrozenHolder(t *testing.T) {
	failures := countShardFailures(t)
	r := newRelay(t, "127.0.0.2", "127.0.0.3")
	g := startCluster(t, r)
	g.warmUp(t, r, failures)
	conns := r.connections()

	r.frozen.Store(true)
	body := []byte("written while the holder is frozen")
	start := time.Now()
	status, out := g.do(t, http.MethodPut, "frozen", body)
	elapsed := time.Since(start)
	t.Logf("PUT with a frozen holder took %s", elapsed)
	require.Equal(t, http.StatusOK, status, "PUT with a frozen holder: %s", out)
	require.Equal(t, conns, r.connections(), "the gate dialled the holder again; the pooled connection was not the one tested")
	require.Less(t, elapsed, frozenHolderBound,
		"the PUT waited %s for a holder that stopped answering on a pooled connection", elapsed)
	g.requireRead(t, "frozen", body)

	// After the thaw, the gate connects to the holder again.
	r.frozen.Store(false)
	before := r.answered.Load()
	start = time.Now()
	for i := 0; r.answered.Load() == before; i++ {
		require.Less(t, time.Since(start), 30*time.Second, "the gate never wrote to the holder after the thaw")
		status, out := g.do(t, http.MethodPut, fmt.Sprintf("thawed-%d", i), []byte("after the thaw"))
		require.Equal(t, http.StatusOK, status, "PUT after the thaw: %s", out)
	}
	t.Logf("the holder answered again %s after the thaw", time.Since(start))
}

// A holder that stops for less than the idle timeout, with large shard writes
// in flight, keeps its pooled connection: the writes complete at full width
// and the gate opens no new connection to it.
func TestAQuietLiveHolderKeepsItsPooledConnection(t *testing.T) {
	failures := countShardFailures(t)
	r := newRelay(t, "127.0.0.2", "127.0.0.3")
	g := startCluster(t, r)
	g.warmUp(t, r, failures)

	conns := r.connections()
	failed := failures.Load()

	const writers = 4
	bodies := make([][]byte, writers)
	for i := range bodies {
		bodies[i] = make([]byte, 8<<20)
		_, err := rand.Read(bodies[i])
		require.NoError(t, err)
	}

	r.frozen.Store(true)
	var wg sync.WaitGroup
	statuses := make([]int, writers)
	for i := range writers {
		wg.Go(func() {
			statuses[i], _ = g.do(t, http.MethodPut, fmt.Sprintf("large-%d", i), bodies[i])
		})
	}
	time.Sleep(quietPause)
	r.frozen.Store(false)
	wg.Wait()

	for i, status := range statuses {
		require.Equal(t, http.StatusOK, status, "PUT large-%d", i)
	}
	require.Equal(t, conns, r.connections(), "the gate opened a new connection to a holder that paused for %s", quietPause)
	require.Equal(t, failed, failures.Load(), "a shard write to the paused holder failed")
	for i, body := range bodies {
		g.requireRead(t, fmt.Sprintf("large-%d", i), body)
	}
}
