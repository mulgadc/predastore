package gate

import (
	"bytes"
	"crypto/md5" //nolint:gosec // Content-MD5 is the integrity check S3 defines, not a security primitive
	"encoding/base64"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/mulgadc/bluebottle/pkg/iampolicy"
	"github.com/mulgadc/predastore/internal/gate/auth"
	"github.com/mulgadc/predastore/internal/config"
	"github.com/mulgadc/predastore/internal/gate/model"
)

const benchOrigin = "https://a.example.com"

const benchCORSDoc = `<CORSConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` +
	`<CORSRule><AllowedHeader>*</AllowedHeader><AllowedMethod>GET</AllowedMethod><AllowedMethod>PUT</AllowedMethod>` +
	`<AllowedOrigin>https://a.example.com</AllowedOrigin><ExposeHeader>ETag</ExposeHeader><MaxAgeSeconds>300</MaxAgeSeconds></CORSRule>` +
	`</CORSConfiguration>`

// benchGate is a signed gate with in-memory blob storage, one bucket with a
// CORS rule for benchOrigin, and one 1 KiB object in it.
func benchGate(b *testing.B) *Server {
	b.Helper()
	// The request log would be most of what is measured.
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	b.Cleanup(func() { slog.SetDefault(prev) })
	server := newTestGate(b, Config{
		Region: "ap-southeast-2",
		Meta:   newFakeMeta(b, model.BucketMetadata{Name: "owner-bucket", Region: "ap-southeast-2", AccountID: acctOwner}),
		CredProv: &stubCredProvider{creds: map[string]*auth.CredentialResult{
			keyOwner: {SecretAccessKey: secret, AccountID: acctOwner, PolicyDocuments: []iampolicy.PolicyDocument{allowAllPolicy}},
		}},
		Blob: newMemBlob(), RS: RS{Data: 2, Parity: 1}, BlobNodeIDs: []config.NodeID{1, 2, 3},
	})
	doc := []byte(benchCORSDoc)
	sum := md5.Sum(doc) //nolint:gosec // Content-MD5 is the integrity check S3 defines, not a security primitive
	req := benchSigned(b, http.MethodPut, "/owner-bucket?cors", doc, map[string]string{
		"Content-MD5": base64.StdEncoding.EncodeToString(sum[:])})
	// Not checked: a build without CORS refuses the rules, and then this
	// measures the same requests without them.
	benchServe(server, req, doc)
	if rr := benchServe(server, benchSigned(b, http.MethodPut, "/owner-bucket/obj", benchBody, nil), benchBody); rr.Code != http.StatusOK {
		b.Fatalf("seed object: %d %s", rr.Code, rr.Body.String())
	}
	return server
}

var benchBody = bytes.Repeat([]byte("x"), 1024)

func benchSigned(b *testing.B, method, target string, body []byte, headers map[string]string) *http.Request {
	b.Helper()
	req := httptest.NewRequest(method, target, nil)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	signTestReq(b, req, body, keyOwner, secret, "ap-southeast-2", "s3")
	return req
}

// benchServe sends one request again. The signature stays valid for the
// length of a run, and the body is given back each time.
func benchServe(server *Server, req *http.Request, body []byte) *httptest.ResponseRecorder {
	req.Body = io.NopCloser(bytes.NewReader(body))
	req.ContentLength = int64(len(body))
	rr := httptest.NewRecorder()
	server.ServeHTTP(rr, req)
	return rr
}

// BenchmarkCORSObjectRequests is the cost a matching Origin adds to a 1 KiB
// GET and PUT, against the same requests with no Origin.
func BenchmarkCORSObjectRequests(b *testing.B) {
	for _, op := range []struct {
		name, method string
		body         []byte
	}{{"GetObject", http.MethodGet, nil}, {"PutObject", http.MethodPut, benchBody}} {
		for _, origin := range []string{"", benchOrigin} {
			name := op.name + "/NoOrigin"
			if origin != "" {
				name = op.name + "/Origin"
			}
			b.Run(name, func(b *testing.B) {
				server := benchGate(b)
				headers := map[string]string{}
				if origin != "" {
					headers["Origin"] = origin
				}
				req := benchSigned(b, op.method, "/owner-bucket/obj", op.body, headers)
				b.ReportAllocs()
				for b.Loop() {
					if rr := benchServe(server, req, op.body); rr.Code != http.StatusOK {
						b.Fatalf("%s: %d %s", op.name, rr.Code, rr.Body.String())
					}
				}
			})
		}
	}
}

// benchPreflight sends one unsigned preflight for a bucket name not seen
// before, so each one misses the rules cache and adds an entry to it.
func benchPreflight(server *Server, n uint64) {
	req := httptest.NewRequest(http.MethodOptions, fmt.Sprintf("/never-%012d/obj", n), nil)
	req.Header.Set("Origin", benchOrigin)
	req.Header.Set("Access-Control-Request-Method", http.MethodGet)
	server.ServeHTTP(httptest.NewRecorder(), req)
}

// BenchmarkCORSGetWithFullCache is GetObject with a matching Origin from many
// goroutines while preflights for new names keep the rules cache full, so
// every insert evicts.
func BenchmarkCORSGetWithFullCache(b *testing.B) {
	server := benchGate(b)
	var names atomic.Uint64
	for range 10_001 {
		benchPreflight(server, names.Add(1))
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
				benchPreflight(server, names.Add(1))
			}
		}
	})
	b.Cleanup(func() { close(stop); wg.Wait() })

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		req := benchSigned(b, http.MethodGet, "/owner-bucket/obj", nil, map[string]string{"Origin": benchOrigin})
		for pb.Next() {
			if rr := benchServe(server, req, nil); rr.Code != http.StatusOK {
				b.Errorf("GetObject: %d", rr.Code)
				return
			}
		}
	})
}

// BenchmarkCORSPreflightUnknownBuckets is what an anonymous caller can make
// the gate do: one rules read and one cache insert per preflight.
func BenchmarkCORSPreflightUnknownBuckets(b *testing.B) {
	server := benchGate(b)
	var n uint64
	b.ReportAllocs()
	for b.Loop() {
		n++
		benchPreflight(server, n)
	}
}
