package gate

import (
	"crypto/md5"
	"encoding/base64"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sseCHeaders is a well-formed customer-provided key, as an SDK sends one.
func sseCHeaders() http.Header {
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i)
	}
	sum := md5.Sum(key)
	h := http.Header{}
	h.Set("X-Amz-Server-Side-Encryption-Customer-Algorithm", "AES256")
	h.Set("X-Amz-Server-Side-Encryption-Customer-Key", base64.StdEncoding.EncodeToString(key))
	h.Set("X-Amz-Server-Side-Encryption-Customer-Key-Md5", base64.StdEncoding.EncodeToString(sum[:]))
	return h
}

// A write that asks for an encryption predastore does not do is refused and
// stores nothing, so the object is never kept under a weaker key than asked.
func TestPutObjectRefusesUnservedEncryption(t *testing.T) {
	kms := http.Header{}
	kms.Set("X-Amz-Server-Side-Encryption", "aws:kms")
	dsse := http.Header{}
	dsse.Set("X-Amz-Server-Side-Encryption", "aws:kms:dsse")
	bogus := http.Header{}
	bogus.Set("X-Amz-Server-Side-Encryption", "bogus")

	for _, tc := range []struct {
		name   string
		header http.Header
		status int
		code   string
	}{
		{"sse-kms", kms, http.StatusNotImplemented, "NotImplemented"},
		{"sse-kms-dsse", dsse, http.StatusNotImplemented, "NotImplemented"},
		{"sse-c", sseCHeaders(), http.StatusForbidden, "AccessDenied"},
		{"unknown algorithm", bogus, http.StatusBadRequest, "InvalidArgument"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newKeyGate(t)

			rr := g.do(http.MethodPut, "/local/sse-object", []byte("hello"), tc.header)
			require.Equal(t, tc.status, rr.Code, "body: %s", rr.Body.String())
			assert.Contains(t, rr.Body.String(), tc.code)

			head := g.do(http.MethodHead, "/local/sse-object", nil, nil)
			assert.Equal(t, http.StatusNotFound, head.Code, "a refused write must store nothing")
		})
	}
}

// Every object is sealed with AES-256-GCM at rest, so every object write and
// read says so, as S3 does for its SSE-S3 default.
func TestObjectResponsesReportAES256(t *testing.T) {
	g := newKeyGate(t)

	put := g.do(http.MethodPut, "/local/plain", []byte("hello"), nil)
	require.Equal(t, http.StatusOK, put.Code, "body: %s", put.Body.String())
	assert.Equal(t, "AES256", put.Header().Get("X-Amz-Server-Side-Encryption"), "PutObject")

	get := g.do(http.MethodGet, "/local/plain", nil, nil)
	require.Equal(t, http.StatusOK, get.Code, "body: %s", get.Body.String())
	assert.Equal(t, "AES256", get.Header().Get("X-Amz-Server-Side-Encryption"), "GetObject")

	head := g.do(http.MethodHead, "/local/plain", nil, nil)
	require.Equal(t, http.StatusOK, head.Code)
	assert.Equal(t, "AES256", head.Header().Get("X-Amz-Server-Side-Encryption"), "HeadObject")
}

// No bucket encryption configuration can be read or written, so the read says
// the operation is not implemented rather than that the bucket is unencrypted.
func TestGetBucketEncryptionIsNotImplemented(t *testing.T) {
	rr := serveBucketSubResource(t, http.MethodGet, "/local?encryption", nil)

	require.Equal(t, http.StatusNotImplemented, rr.Code, "body: %s", rr.Body.String())
	assert.Contains(t, rr.Body.String(), "NotImplemented")
}
