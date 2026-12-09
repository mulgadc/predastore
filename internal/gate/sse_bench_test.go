package gate

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/mulgadc/predastore/internal/blob"
	"github.com/mulgadc/predastore/internal/config"
	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/stretchr/testify/require"
)

// discardBlob accepts and commits every shard without keeping it, so a
// benchmark can put an object larger than memory.
type discardBlob struct{ fakeBlob }

func (discardBlob) Put(_ context.Context, _ config.NodeID, req blob.PutRequest, body io.Reader) (*blob.PutResponse, error) {
	n, err := io.Copy(io.Discard, io.LimitReader(body, req.Size))
	if err != nil {
		return nil, err
	}
	return &blob.PutResponse{Size: n, Epoch: req.Epoch}, nil
}

func (discardBlob) Commit(context.Context, config.NodeID, blob.CommitRequest) (bool, error) {
	return false, nil
}

func (discardBlob) Abort(context.Context, config.NodeID, blob.CommitRequest) error { return nil }

// patternReader yields n bytes made as they are read.
type patternReader struct{ n int64 }

func (p *patternReader) Read(b []byte) (int, error) {
	if p.n <= 0 {
		return 0, io.EOF
	}
	if int64(len(b)) > p.n {
		b = b[:p.n]
	}
	for i := range b {
		b[i] = byte(i)
	}
	p.n -= int64(len(b))
	return len(b), nil
}

func sseBenchGate(b *testing.B, store BlobClient) *Server {
	// The request log would be most of what is measured.
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	b.Cleanup(func() { slog.SetDefault(prev) })
	cfg := newAuthTestConfig()
	cfg.Blob = store
	cfg.RS = RS{Data: 2, Parity: 1}
	cfg.BlobNodeIDs = []config.NodeID{1, 2, 3}
	return newTestGate(b, cfg)
}

// signedHeader signs one request and returns its headers for replay, with the
// payload unsigned so a streamed body needs no hash before it is sent.
func signedHeader(b *testing.B, method, target string, size int64, extra http.Header) http.Header {
	req := httptest.NewRequest(method, target, nil)
	req.ContentLength = size
	maps.Copy(req.Header, extra)
	req.Header.Set("X-Amz-Content-Sha256", "UNSIGNED-PAYLOAD")
	signer := v4.NewSigner(func(so *v4.SignerOptions) { so.DisableURIPathEscaping = true })
	require.NoError(b, signer.SignHTTP(context.Background(),
		aws.Credentials{AccessKeyID: "AKIAIOSFODNN7EXAMPLE", SecretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"},
		req, "UNSIGNED-PAYLOAD", "s3", "ap-southeast-2", time.Now().UTC()))
	return req.Header
}

func sseServe(b *testing.B, s *Server, method, target string, header http.Header, body io.Reader, size int64, want int) {
	req := httptest.NewRequest(method, target, body)
	req.ContentLength = size
	req.Header = header.Clone()
	rr := httptest.NewRecorder()
	s.ServeHTTP(rr, req)
	if rr.Code != want {
		b.Fatalf("%s %s: status %d, body: %s", method, target, rr.Code, rr.Body.String())
	}
}

// BenchmarkSSEPutObject times PutObject through the full gate chain, with and
// without the encryption header, at the common size and the largest one.
func BenchmarkSSEPutObject(b *testing.B) {
	for _, size := range []struct {
		name string
		n    int64
	}{{"1KiB", 1 << 10}, {"5GiB", model.MaxPutObjectSize}} {
		for _, sse := range []struct {
			name   string
			header http.Header
		}{{"none", nil}, {"AES256", http.Header{"X-Amz-Server-Side-Encryption": {"AES256"}}}} {
			b.Run(size.name+"/"+sse.name, func(b *testing.B) {
				s := sseBenchGate(b, discardBlob{})
				header := signedHeader(b, http.MethodPut, "/local/bench", size.n, sse.header)
				b.SetBytes(size.n)
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					sseServe(b, s, http.MethodPut, "/local/bench", header, &patternReader{n: size.n}, size.n, http.StatusOK)
				}
			})
		}
	}
}

// BenchmarkSSEGetObject times GetObject through the full gate chain.
func BenchmarkSSEGetObject(b *testing.B) {
	for _, size := range []struct {
		name string
		n    int64
	}{{"1KiB", 1 << 10}, {"32MiB", 32 << 20}} {
		b.Run(size.name, func(b *testing.B) {
			s := sseBenchGate(b, newMemBlob())
			put := signedHeader(b, http.MethodPut, "/local/bench", size.n, nil)
			sseServe(b, s, http.MethodPut, "/local/bench", put, &patternReader{n: size.n}, size.n, http.StatusOK)
			header := signedHeader(b, http.MethodGet, "/local/bench", 0, nil)
			b.SetBytes(size.n)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				sseServe(b, s, http.MethodGet, "/local/bench", header, bytes.NewReader(nil), 0, http.StatusOK)
			}
		})
	}
}
