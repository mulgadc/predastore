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
	"github.com/mulgadc/predastore/internal/transport"
	"github.com/stretchr/testify/require"
)

const (
	region    = "ap-southeast-2"
	bucket    = "frozenholder"
	account   = "123456789012"
	accessKey = "AKIAFROZENHOLDER0000"
	secretKey = "frozenholder-secret-key-for-tests-only00"

	// recoveryBound is how soon a holder that answers again gets shards while
	// PUTs continue.
	recoveryBound = 10 * time.Second

	holderNode = 5

	// degradedHeader names a PUT that committed short of a holder.
	degradedHeader = "X-Spx-Degraded-Write"
)

// frozenHolderBound is how long a PUT may wait for a holder that stopped
// answering on a pooled connection: above the blob lane's idle timeout, which
// the PUT waits out, and far below the 45 s shard commit bound.
func frozenHolderBound() time.Duration { return transport.ShortMaxIdleTimeout() * 3 / 2 }

// quietPause is a stop that a live holder can make, for example under memory
// pressure: more than one keepalive period (half the idle timeout), less than
// the idle timeout.
func quietPause() time.Duration { return transport.ShortMaxIdleTimeout() * 3 / 5 }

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
	dropped  atomic.Int64

	// answeredBytes counts what the holder sent. freezeAt, when above zero,
	// freezes the relay once answeredBytes reaches it.
	answeredBytes atomic.Int64
	freezeAt      atomic.Int64

	mu    sync.Mutex
	ups   map[string]*net.UDPConn
	conns map[string]struct{}
}

// newRelay listens on frontIP at a free port and forwards to the same port on
// backIP, where the holder binds.
func newRelay(t testing.TB, frontIP, backIP string) *relay {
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
			r.dropped.Add(int64(n))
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
			total := r.answeredBytes.Add(int64(n))
			_, _ = r.front.WriteToUDP(buf[:n], client)
			if at := r.freezeAt.Load(); at > 0 && total >= at {
				r.frozen.Store(true)
			}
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

func countShardFailures(t testing.TB) *atomic.Int64 {
	t.Helper()
	prev := slog.Default()
	n := &atomic.Int64{}
	// A fresh handler: wrapping the default one would route the log package
	// back into slog and deadlock.
	slog.SetDefault(slog.New(shardFailures{Handler: slog.NewTextHandler(os.Stderr, nil), n: n}))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return n
}

func freeUDPPort(t testing.TB) int {
	t.Helper()
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.ParseIP("127.0.0.1")})
	require.NoError(t, err)
	port := conn.LocalAddr().(*net.UDPAddr).Port
	require.NoError(t, conn.Close())
	return port
}

func freeTCPPort(t testing.TB) int {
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
func startCluster(t testing.TB, r *relay) gate {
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

	client := &http.Client{
		Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}},
		Timeout:   2 * time.Minute,
	}
	return gate{base: "https://127.0.0.1:" + strconv.Itoa(gatePort), client: client}
}

func (g gate) do(t testing.TB, method, key string, body []byte) (int, []byte) {
	t.Helper()
	status, out, _ := g.doHeader(t, method, key, body)
	return status, out
}

// doHeader is do, with the response headers. It makes no assertion, so a
// goroutine other than the test's may call it; a failure is a zero status.
func (g gate) doHeader(t testing.TB, method, key string, body []byte) (int, []byte, http.Header) {
	t.Helper()
	return g.doPath(t, method, "/"+bucket+"/"+key, body)
}

// doPath is doHeader for any path, such as a bucket other than the test's.
func (g gate) doPath(t testing.TB, method, path string, body []byte) (int, []byte, http.Header) {
	t.Helper()
	url := g.base + path
	req, err := http.NewRequest(method, url, bytes.NewReader(body)) //nolint:noctx // bounded by the client and the test.
	if err != nil {
		return 0, []byte(err.Error()), nil
	}
	req.ContentLength = int64(len(body))
	sum := sha256.Sum256(body)
	payloadHash := hex.EncodeToString(sum[:])
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)
	signer := v4.NewSigner(func(o *v4.SignerOptions) { o.DisableURIPathEscaping = true })
	if err := signer.SignHTTP(context.Background(),
		aws.Credentials{AccessKeyID: accessKey, SecretAccessKey: secretKey},
		req, payloadHash, "s3", region, time.Now().UTC()); err != nil {
		return 0, []byte(err.Error()), nil
	}

	resp, err := g.client.Do(req)
	if err != nil {
		return 0, []byte(err.Error()), nil
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, out, resp.Header
}

// warmUp retries a PUT until the hosts have started and elected a meta leader,
// and then until one PUT wrote its shard to the holder through the relay with
// no shard failure, so the gate holds a pooled connection to it.
func (g gate) warmUp(t testing.TB, r *relay, failures *atomic.Int64) {
	t.Helper()
	body := make([]byte, 1<<20)
	_, err := rand.Read(body)
	require.NoError(t, err)
	deadline := time.Now().Add(90 * time.Second)
	for i := 0; time.Now().Before(deadline); i++ {
		sent, failed := r.sent.Load(), failures.Load()
		status, _, h := g.doHeader(t, http.MethodPut, fmt.Sprintf("warm-%d", i), body)
		if status == http.StatusOK && h.Get(degradedHeader) == "" &&
			r.sent.Load()-sent >= int64(len(body))/2 && failures.Load() == failed {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("the gate never wrote a shard to the holder through the relay")
}

func (g gate) requireRead(t testing.TB, key string, want []byte) {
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

	before := make([]byte, 1<<20)
	_, err := rand.Read(before)
	require.NoError(t, err)
	status, out, h := g.doHeader(t, http.MethodPut, "before", before)
	require.Equal(t, http.StatusOK, status, "PUT before the freeze: %s", out)
	require.Empty(t, h.Get(degradedHeader), "PUT before the freeze was degraded")
	conns := r.connections()

	r.frozen.Store(true)
	// A read that is on the pooled connection when it closes.
	type read struct {
		status int
		body   []byte
		took   time.Duration
	}
	readDone := make(chan read, 1)
	go func() {
		start := time.Now()
		status, body := g.do(t, http.MethodGet, "before", nil)
		readDone <- read{status, body, time.Since(start)}
	}()

	body := []byte("written while the holder is frozen")
	start := time.Now()
	status, out, h = g.doHeader(t, http.MethodPut, "frozen", body)
	elapsed := time.Since(start)
	t.Logf("PUT on the pooled connection to a frozen holder took %s", elapsed)
	require.Equal(t, http.StatusOK, status, "PUT with a frozen holder: %s", out)
	require.Equal(t, conns, r.connections(), "the gate dialled the holder again; the pooled connection was not the one tested")
	require.Less(t, elapsed, frozenHolderBound(),
		"the PUT waited %s for a holder that stopped answering on a pooled connection", elapsed)
	require.Equal(t, "1", h.Get(degradedHeader), "the PUT did not commit short of the frozen holder")
	g.requireRead(t, "frozen", body)

	got := <-readDone
	t.Logf("GET on the pooled connection to a frozen holder took %s", got.took)
	require.Equal(t, http.StatusOK, got.status, "GET with a frozen holder: %s", got.body)
	require.Equal(t, before, got.body)

	// The pooled connection is gone, so the next PUT dials the frozen holder.
	start = time.Now()
	status, out, h = g.doHeader(t, http.MethodPut, "frozen-2", body)
	t.Logf("PUT after the pooled connection closed took %s", time.Since(start))
	require.Equal(t, http.StatusOK, status, "second PUT with a frozen holder: %s", out)
	require.Equal(t, "1", h.Get(degradedHeader), "the second PUT did not commit short of the frozen holder")
	require.Greater(t, r.connections(), conns, "the second PUT made no dial to the frozen holder")

	// After the thaw, a PUT lands a shard on the holder again.
	r.frozen.Store(false)
	thawed := time.Now()
	for i := 0; ; i++ {
		status, out, h := g.doHeader(t, http.MethodPut, fmt.Sprintf("thawed-%d", i), []byte("after the thaw"))
		require.Equal(t, http.StatusOK, status, "PUT after the thaw: %s", out)
		require.Less(t, time.Since(thawed), recoveryBound, "no PUT reached the holder within %s of the thaw", recoveryBound)
		if h.Get(degradedHeader) == "" {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Logf("a PUT wrote all shards %s after the thaw", time.Since(thawed))
}

// A GET that is reading a data shard from the holder when the holder freezes
// returns the object's bytes: the read of that shard ends when the
// connection closes, and the gate rebuilds the rest from parity.
func TestGetReadingFromAHolderThatFreezesReturnsTheObject(t *testing.T) {
	failures := countShardFailures(t)
	r := newRelay(t, "127.0.0.2", "127.0.0.3")
	g := startCluster(t, r)
	g.warmUp(t, r, failures)

	// An object of which the holder has a data shard sends about half the
	// object back on a GET; one with only the parity shard sends nothing.
	const size = 32 << 20
	body := make([]byte, size)
	_, err := rand.Read(body)
	require.NoError(t, err)
	key := ""
	for i := 0; i < 8 && key == ""; i++ {
		k := fmt.Sprintf("read-%d", i)
		status, out := g.do(t, http.MethodPut, k, body)
		require.Equal(t, http.StatusOK, status, "PUT %s: %s", k, out)
		before := r.answeredBytes.Load()
		g.requireRead(t, k, body)
		if r.answeredBytes.Load()-before > size/4 {
			key = k
		}
	}
	require.NotEmpty(t, key, "no object had a data shard on the holder")

	r.freezeAt.Store(r.answeredBytes.Load() + 1<<20)
	start := time.Now()
	status, got := g.do(t, http.MethodGet, key, nil)
	t.Logf("GET whose holder froze part way through took %s", time.Since(start))
	require.True(t, r.frozen.Load(), "the holder sent the GET less than 1 MiB, so it did not freeze during the read")
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, body, got, "GET whose holder froze part way through")
}

// A holder that stops for less than the idle timeout, with large shard writes
// in flight, keeps its pooled connection: the writes complete at full width
// and the gate opens no new connection to it.
func TestAQuietLiveHolderKeepsItsPooledConnection(t *testing.T) {
	setShortMaxIdleTimeout(t, quietHolderIdleTimeout)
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
	dropped := r.dropped.Load()
	var wg sync.WaitGroup
	statuses := make([]int, writers)
	degraded := make([]string, writers)
	for i := range writers {
		wg.Go(func() {
			var h http.Header
			statuses[i], _, h = g.doHeader(t, http.MethodPut, fmt.Sprintf("large-%d", i), bodies[i])
			if h != nil {
				degraded[i] = h.Get(degradedHeader)
			}
		})
	}
	// The pause counts from when shard data to the holder is in flight.
	frozenAt := time.Now()
	for r.dropped.Load()-dropped < 16<<10 {
		require.Less(t, time.Since(frozenAt), time.Second, "no shard data went to the holder")
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(quietPause())
	r.frozen.Store(false)
	wg.Wait()

	for i, status := range statuses {
		require.Equal(t, http.StatusOK, status, "PUT large-%d", i)
		require.Empty(t, degraded[i], "PUT large-%d committed short of the paused holder", i)
	}
	require.Equal(t, conns, r.connections(), "the gate opened a new connection to a holder that paused for %s", quietPause())
	require.Equal(t, failed, failures.Load(), "a shard write to the paused holder failed")
	for i, body := range bodies {
		g.requireRead(t, fmt.Sprintf("large-%d", i), body)
	}
}

// BenchmarkPutObjectOverBlobLane is a PUT at RS(2,1) on three blob nodes, so
// each PUT sends one shard over QUIC to the blob node on the other host.
func BenchmarkPutObjectOverBlobLane(b *testing.B) {
	for _, size := range []int{64 << 10, 1 << 20, 4 << 20} {
		b.Run(fmt.Sprintf("%dKiB", size>>10), func(b *testing.B) {
			g, body := benchCluster(b, size)
			b.SetBytes(int64(size))
			for i := 0; b.Loop(); i++ {
				status, out, h := g.doHeader(b, http.MethodPut, fmt.Sprintf("bench-%d", i), body)
				if status != http.StatusOK || h.Get(degradedHeader) != "" {
					b.Fatalf("PUT: %d %q %s", status, h.Get(degradedHeader), out)
				}
			}
		})
	}
	b.Run("parallel-1024KiB", func(b *testing.B) {
		g, body := benchCluster(b, 1<<20)
		b.SetBytes(int64(len(body)))
		var next atomic.Int64
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				key := fmt.Sprintf("bench-%d", next.Add(1))
				status, out, h := g.doHeader(b, http.MethodPut, key, body)
				if status != http.StatusOK || h.Get(degradedHeader) != "" {
					b.Errorf("PUT: %d %q %s", status, h.Get(degradedHeader), out)
					return
				}
			}
		})
	})
	// Each PUT goes to a new bucket, so each one misses the versioning cache and
	// reads the status from meta. put-latency-ns is the mean PUT, without the create.
	b.Run("parallel-cold-1024KiB", func(b *testing.B) {
		g, body := benchCluster(b, 1<<20)
		b.SetBytes(int64(len(body)))
		var next, putNanos atomic.Int64
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				path := fmt.Sprintf("/cold-%d", next.Add(1))
				if status, out, _ := g.doPath(b, http.MethodPut, path, nil); status != http.StatusOK {
					b.Errorf("CreateBucket: %d %s", status, out)
					return
				}
				start := time.Now()
				status, out, h := g.doPath(b, http.MethodPut, path+"/object", body)
				putNanos.Add(int64(time.Since(start)))
				if status != http.StatusOK || h.Get(degradedHeader) != "" {
					b.Errorf("PUT: %d %q %s", status, h.Get(degradedHeader), out)
					return
				}
			}
		})
		b.ReportMetric(float64(putNanos.Load())/float64(b.N), "put-latency-ns")
	})
}

func benchCluster(b *testing.B, size int) (gate, []byte) {
	b.Helper()
	failures := countShardFailures(b)
	r := newRelay(b, "127.0.0.2", "127.0.0.3")
	g := startCluster(b, r)
	g.warmUp(b, r, failures)
	body := make([]byte, size)
	_, err := rand.Read(body)
	require.NoError(b, err)
	return g, body
}
