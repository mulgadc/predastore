package gate

import (
	"bytes"
	"crypto/md5"
	"encoding/base64"
	"encoding/xml"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/mulgadc/predastore/internal/gate/handlers"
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

	ranged := g.do(http.MethodGet, "/local/plain", nil, http.Header{"Range": {"bytes=0-1"}})
	require.Equal(t, http.StatusPartialContent, ranged.Code, "body: %s", ranged.Body.String())
	assert.Equal(t, "AES256", ranged.Header().Get("X-Amz-Server-Side-Encryption"), "ranged GetObject")

	copied := g.do(http.MethodPut, "/local/copied", nil, http.Header{"X-Amz-Copy-Source": {"/local/plain"}})
	require.Equal(t, http.StatusOK, copied.Code, "body: %s", copied.Body.String())
	assert.Equal(t, "AES256", copied.Header().Get("X-Amz-Server-Side-Encryption"), "CopyObject")

	created := g.do(http.MethodPost, "/local/multi?uploads", nil, nil)
	require.Equal(t, http.StatusOK, created.Code, "body: %s", created.Body.String())
	var initiated handlers.InitiateMultipartUploadResult
	require.NoError(t, xml.Unmarshal(created.Body.Bytes(), &initiated))

	part := g.do(http.MethodPut, "/local/multi?partNumber=1&uploadId="+initiated.UploadId, []byte("part"), nil)
	require.Equal(t, http.StatusOK, part.Code, "body: %s", part.Body.String())

	complete := fmt.Sprintf("<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>%s</ETag></Part></CompleteMultipartUpload>",
		part.Header().Get("ETag"))
	done := g.do(http.MethodPost, "/local/multi?uploadId="+initiated.UploadId, []byte(complete), nil)
	require.Equal(t, http.StatusOK, done.Code, "body: %s", done.Body.String())
	assert.Equal(t, "AES256", done.Header().Get("X-Amz-Server-Side-Encryption"), "CompleteMultipartUpload")
}

// A copy or an upload refused for its encryption leaves nothing behind.
func TestRefusedEncryptionWritesStoreNothing(t *testing.T) {
	g := newKeyGate(t)
	require.Equal(t, http.StatusOK, g.do(http.MethodPut, "/local/source", []byte("hello"), nil).Code)

	copyHeader := sseCHeaders()
	copyHeader.Set("X-Amz-Copy-Source", "/local/source")
	copied := g.do(http.MethodPut, "/local/copied", nil, copyHeader)
	require.Equal(t, http.StatusForbidden, copied.Code, "body: %s", copied.Body.String())
	assert.Equal(t, http.StatusNotFound, g.do(http.MethodHead, "/local/copied", nil, nil).Code)

	sourceHeader := http.Header{"X-Amz-Copy-Source": {"/local/source"}}
	for k, v := range sseCHeaders() {
		sourceHeader["X-Amz-Copy-Source-"+k[len("X-Amz-"):]] = v
	}
	copied = g.do(http.MethodPut, "/local/copied-source-ssec", nil, sourceHeader)
	require.Equal(t, http.StatusBadRequest, copied.Code, "body: %s", copied.Body.String())
	assert.Equal(t, http.StatusNotFound, g.do(http.MethodHead, "/local/copied-source-ssec", nil, nil).Code)

	repeated := http.Header{"X-Amz-Server-Side-Encryption": {"AES256", "aws:kms"}}
	put := g.do(http.MethodPut, "/local/repeated", []byte("hello"), repeated)
	require.Equal(t, http.StatusBadRequest, put.Code, "body: %s", put.Body.String())
	assert.Equal(t, http.StatusNotFound, g.do(http.MethodHead, "/local/repeated", nil, nil).Code)

	for _, tc := range []struct {
		header http.Header
		status int
	}{{http.Header{"X-Amz-Server-Side-Encryption": {"aws:kms"}}, http.StatusNotImplemented}, {sseCHeaders(), http.StatusForbidden}} {
		created := g.do(http.MethodPost, "/local/multi?uploads", nil, tc.header)
		require.Equal(t, tc.status, created.Code, "body: %s", created.Body.String())
	}

	uploads := g.do(http.MethodGet, "/local?uploads", nil, nil)
	require.Equal(t, http.StatusOK, uploads.Code, "body: %s", uploads.Body.String())
	assert.NotContains(t, uploads.Body.String(), "<Upload>", "a refused CreateMultipartUpload must start no upload")
}

// A completion that asks for SSE-C is refused, and the upload stays open with
// its parts, so the client can complete it without the customer key.
func TestCompleteWithSSECLeavesTheUploadOpen(t *testing.T) {
	g := newKeyGate(t)

	created := g.do(http.MethodPost, "/local/multi?uploads", nil, nil)
	require.Equal(t, http.StatusOK, created.Code, "body: %s", created.Body.String())
	var initiated handlers.InitiateMultipartUploadResult
	require.NoError(t, xml.Unmarshal(created.Body.Bytes(), &initiated))
	upload := "/local/multi?uploadId=" + initiated.UploadId

	part := g.do(http.MethodPut, "/local/multi?partNumber=1&uploadId="+initiated.UploadId, []byte("part"), nil)
	require.Equal(t, http.StatusOK, part.Code, "body: %s", part.Body.String())
	complete := []byte(fmt.Sprintf("<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>%s</ETag></Part></CompleteMultipartUpload>",
		part.Header().Get("ETag")))

	refused := g.do(http.MethodPost, upload, complete, sseCHeaders())
	require.Equal(t, http.StatusBadRequest, refused.Code, "body: %s", refused.Body.String())
	assert.Contains(t, refused.Body.String(), "InvalidRequest")
	assert.Equal(t, http.StatusNotFound, g.do(http.MethodHead, "/local/multi", nil, nil).Code)

	parts := g.do(http.MethodGet, upload, nil, nil)
	require.Equal(t, http.StatusOK, parts.Code, "body: %s", parts.Body.String())
	assert.Contains(t, parts.Body.String(), "<PartNumber>1</PartNumber>")

	done := g.do(http.MethodPost, upload, complete, nil)
	require.Equal(t, http.StatusOK, done.Code, "body: %s", done.Body.String())
}

// S3 sends no encryption header on a 304, which carries no object.
func TestNotModifiedHasNoSSEHeader(t *testing.T) {
	g := newKeyGate(t)
	put := g.do(http.MethodPut, "/local/plain", []byte("hello"), nil)
	require.Equal(t, http.StatusOK, put.Code)

	rr := g.do(http.MethodGet, "/local/plain", nil, http.Header{"If-None-Match": {put.Header().Get("ETag")}})
	require.Equal(t, http.StatusNotModified, rr.Code)
	assert.Empty(t, rr.Header().Get("X-Amz-Server-Side-Encryption"))
}

// Authentication answers first: an unsigned request is refused as it was
// before, whatever encryption it asks for.
func TestUnsignedEncryptionRequestIsRefusedByAuth(t *testing.T) {
	g := newKeyGate(t)
	req := httptest.NewRequest(http.MethodPut, "/private/k", bytes.NewReader([]byte("x")))
	req.Header.Set("X-Amz-Server-Side-Encryption", "aws:kms")
	rr := httptest.NewRecorder()
	g.server.ServeHTTP(rr, req)

	require.Equal(t, http.StatusForbidden, rr.Code, "body: %s", rr.Body.String())
	assert.Contains(t, rr.Body.String(), "AccessDenied")
}
