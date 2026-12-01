package transport

import (
	"errors"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
)

func TestTranslateConnErr(t *testing.T) {
	cases := []struct {
		name   string
		err    error
		closed bool
	}{
		{"remote plain close", &quic.ApplicationError{ErrorCode: 0, Remote: true}, true},
		{"local plain close", &quic.ApplicationError{ErrorCode: 0}, true},
		{"remote listener shutdown", &quic.ApplicationError{ErrorCode: quic.ApplicationErrorCode(ConnCodeShutdown), Remote: true}, true},
		{"unknown application code", &quic.ApplicationError{ErrorCode: 7, Remote: true}, false},
		{"idle timeout", &quic.IdleTimeoutError{}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := translateConnErr(tc.err)
			if errors.Is(got, ErrConnClosed) != tc.closed {
				t.Fatalf("translateConnErr(%v) = %v, want ErrConnClosed: %v", tc.err, got, tc.closed)
			}
			if !errors.Is(got, tc.err) {
				t.Fatalf("translateConnErr(%v) = %v, lost the quic error", tc.err, got)
			}
		})
	}
}

// A stream operation fails with a connection-level error when the peer closes
// the whole connection mid-stream, so the stream path must classify those the
// same way AcceptStream does while still mapping stream aborts to StreamError.
func TestTranslateQUICErrClassifiesConnectionClosesAndStreamAborts(t *testing.T) {
	var streamErr *StreamError
	got := translateQUICErr(&quic.StreamError{ErrorCode: 4})
	if !errors.As(got, &streamErr) {
		t.Fatalf("translateQUICErr(stream abort) = %v, want *StreamError", got)
	}
	if streamErr.Code != StreamErrorCode(4) {
		t.Fatalf("StreamError.Code = %v, want 4", streamErr.Code)
	}

	closes := []error{
		&quic.ApplicationError{ErrorCode: 0, Remote: true},
		&quic.ApplicationError{ErrorCode: quic.ApplicationErrorCode(ConnCodeShutdown), Remote: true},
	}
	for _, err := range closes {
		if got := translateQUICErr(err); !errors.Is(got, ErrConnClosed) {
			t.Fatalf("translateQUICErr(%v) = %v, want ErrConnClosed", err, got)
		}
	}

	fault := &quic.ApplicationError{ErrorCode: 7, Remote: true}
	if got := translateQUICErr(fault); errors.Is(got, ErrConnClosed) {
		t.Fatalf("translateQUICErr(%v) = %v, must not read an unknown code as a close", fault, got)
	}
	if translateQUICErr(nil) != nil {
		t.Fatal("translateQUICErr(nil) must stay nil")
	}
}

// A short idle timeout applies to the peers named and to nothing else on the
// same transport, so a gate's meta connections keep the default.
func TestDialConfigShortensIdleOnlyForNamedPeers(t *testing.T) {
	qt := &QUICTransport{}
	WithShortIdleTimeout("10.0.0.2:6660", "10.0.0.3:6660")(qt)

	for _, peer := range []string{"10.0.0.2:6660", "10.0.0.3:6660"} {
		cfg := qt.dialConfig(NewAddr(NetworkQUIC, peer))
		if cfg.KeepAlivePeriod != 15*time.Second || cfg.MaxIdleTimeout != 10*time.Second {
			t.Fatalf("%s: keepalive %s, idle %s; want 15s, 10s", peer, cfg.KeepAlivePeriod, cfg.MaxIdleTimeout)
		}
		if cfg.HandshakeIdleTimeout != 5*time.Second {
			t.Fatalf("%s: handshake idle %s; want 5s", peer, cfg.HandshakeIdleTimeout)
		}
	}
	for _, peer := range []string{"10.0.0.2:6661", "10.0.0.4:6660"} {
		cfg := qt.dialConfig(NewAddr(NetworkQUIC, peer))
		if cfg.KeepAlivePeriod != 15*time.Second || cfg.MaxIdleTimeout != 60*time.Second {
			t.Fatalf("%s: keepalive %s, idle %s; want 15s, 60s", peer, cfg.KeepAlivePeriod, cfg.MaxIdleTimeout)
		}
	}
	if cfg := (&QUICTransport{}).dialConfig(NewAddr(NetworkQUIC, "10.0.0.2:6660")); cfg.MaxIdleTimeout != 60*time.Second {
		t.Fatalf("a transport with no option: idle %s; want 60s", cfg.MaxIdleTimeout)
	}
	// A listener offers 60 s, so a peer that dials with the default keeps it.
	if cfg := listenQUICConfig(); cfg.KeepAlivePeriod != 15*time.Second || cfg.MaxIdleTimeout != 60*time.Second {
		t.Fatalf("listener: keepalive %s, idle %s; want 15s, 60s", cfg.KeepAlivePeriod, cfg.MaxIdleTimeout)
	}
}
