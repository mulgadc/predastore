package auth

import (
	"crypto/rand"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mulgadc/bluebottle/pkg/masterkey"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// connectRecorder counts CONNECT messages that reach the server.
type connectRecorder struct{ connects atomic.Int32 }

func (r *connectRecorder) Check(server.ClientAuthentication) bool {
	r.connects.Add(1)
	return true
}

var _ server.Authentication = (*connectRecorder)(nil)

// A tls:// IAM URL must not fall back to plaintext: against a server that offers
// no TLS, the provider fails and the token never reaches the server.
func TestNewNATSIAMProvider_TLSURLRefusesPlaintextServer(t *testing.T) {
	rec := &connectRecorder{}
	ns, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true,
		CustomClientAuthentication: rec,
	})
	require.NoError(t, err)
	go ns.Start()
	t.Cleanup(ns.Shutdown)
	require.True(t, ns.ReadyForConnections(10*time.Second), "embedded NATS did not start")

	raw := make([]byte, masterkey.MasterKeySize)
	_, err = rand.Read(raw)
	require.NoError(t, err)
	keyPath := filepath.Join(t.TempDir(), "master.key")
	require.NoError(t, os.WriteFile(keyPath, raw, 0o600))

	tlsURL := "tls://" + strings.TrimPrefix(ns.ClientURL(), "nats://")
	_, err = NewNATSIAMProvider(&IAMConfig{NATSUrl: tlsURL, NATSToken: "iam-token", MasterKeyPath: keyPath})

	require.Error(t, err)
	assert.Contains(t, err.Error(), "connect to NATS")
	assert.Zero(t, rec.connects.Load(), "a CONNECT reached the plaintext server")
}
