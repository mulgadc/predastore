package handlers

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const sseCKey = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="

func ssec(prefix string) map[string]string {
	return map[string]string{
		prefix + "Server-Side-Encryption-Customer-Algorithm": "AES256",
		prefix + "Server-Side-Encryption-Customer-Key":       sseCKey,
		prefix + "Server-Side-Encryption-Customer-Key-MD5":   "Nw+HW4AQIXnsxJdF6gqgIQ==",
	}
}

const blockedPut = `Not authorized to perform: s3:PutObject on resource: "arn:aws:s3:::b/k" because this bucket has blocked upload requests that specify Server Side Encryption with Customer provided keys (SSE-C). Please specify a different server-side encryption type.`

// The rows are the answers AWS S3 gave a new bucket in ap-southeast-2 on
// 2026-12-09, except SSE-KMS, which AWS serves and predastore refuses.
func TestCheckSSEAnswersAsS3(t *testing.T) {
	const kmsKey = "arn:aws:kms:ap-southeast-2:000000000000:key/00000000-0000-0000-0000-000000000000"
	notApplicable := "The encryption parameters are not applicable to this object."
	unsupported := "The encryption method specified is not supported"
	needsKMS := "Server Side Encryption with AWS KMS managed key requires HTTP header x-amz-server-side-encryption : aws:kms"

	for _, tc := range []struct {
		name     string
		op       string
		header   map[string]string
		multi    []string // values of a repeated x-amz-server-side-encryption
		status   int      // 0 means the request passes
		code     string
		message  string
		argName  string
		argValue string
		hdr      string
	}{
		{name: "put, no header", op: "PutObject"},
		{name: "put, AES256", op: "PutObject", header: map[string]string{"x-amz-server-side-encryption": "AES256"}},
		{name: "put, AES256 and bucket key", op: "PutObject", header: map[string]string{"x-amz-server-side-encryption": "AES256", "x-amz-server-side-encryption-bucket-key-enabled": "true"}},
		{name: "put, bucket key only", op: "PutObject", header: map[string]string{"x-amz-server-side-encryption-bucket-key-enabled": "true"}},
		{name: "put, aws:kms", op: "PutObject", header: map[string]string{"x-amz-server-side-encryption": "aws:kms"},
			status: http.StatusNotImplemented, code: "NotImplemented", message: "A header you provided implies functionality that is not implemented", hdr: "x-amz-server-side-encryption"},
		{name: "put, aws:kms:dsse", op: "PutObject", header: map[string]string{"x-amz-server-side-encryption": "aws:kms:dsse"},
			status: http.StatusNotImplemented, code: "NotImplemented", message: "A header you provided implies functionality that is not implemented", hdr: "x-amz-server-side-encryption"},
		{name: "put, aws:kms with key id", op: "PutObject", header: map[string]string{"x-amz-server-side-encryption": "aws:kms", "x-amz-server-side-encryption-aws-kms-key-id": kmsKey},
			status: http.StatusNotImplemented, code: "NotImplemented", message: "A header you provided implies functionality that is not implemented", hdr: "x-amz-server-side-encryption"},
		{name: "put, unknown algorithm", op: "PutObject", header: map[string]string{"x-amz-server-side-encryption": "bogus"},
			status: http.StatusBadRequest, code: "InvalidArgument", message: unsupported, argName: "x-amz-server-side-encryption", argValue: "bogus"},
		{name: "put, lower-case aes256", op: "PutObject", header: map[string]string{"x-amz-server-side-encryption": "aes256"},
			status: http.StatusBadRequest, code: "InvalidArgument", message: unsupported, argName: "x-amz-server-side-encryption", argValue: "aes256"},
		{name: "put, AES256 then aws:kms", op: "PutObject", multi: []string{"AES256", "aws:kms"},
			status: http.StatusBadRequest, code: "InvalidArgument", message: unsupported, argName: "x-amz-server-side-encryption", argValue: "AES256,aws:kms"},
		{name: "create multipart, unknown algorithm", op: "CreateMultipartUpload", header: map[string]string{"x-amz-server-side-encryption": "bogus"},
			status: http.StatusBadRequest, code: "InvalidArgument", message: unsupported, argName: "x-amz-server-side-encryption", argValue: "bogus"},
		{name: "put, AES256 and kms key id", op: "PutObject", header: map[string]string{"x-amz-server-side-encryption": "AES256", "x-amz-server-side-encryption-aws-kms-key-id": kmsKey},
			status: http.StatusBadRequest, code: "InvalidArgument", message: needsKMS, argName: "x-amz-server-side-encryption", argValue: "AES256"},
		{name: "put, kms key id only", op: "PutObject", header: map[string]string{"x-amz-server-side-encryption-aws-kms-key-id": kmsKey},
			status: http.StatusBadRequest, code: "InvalidArgument", message: needsKMS, argName: "x-amz-server-side-encryption"},
		{name: "put, AES256 and kms context", op: "PutObject", header: map[string]string{"x-amz-server-side-encryption": "AES256", "x-amz-server-side-encryption-context": "eyJhIjoiYiJ9"},
			status: http.StatusBadRequest, code: "InvalidArgument", message: needsKMS, argName: "x-amz-server-side-encryption", argValue: "AES256"},
		{name: "put, sse-c", op: "PutObject", header: ssec("x-amz-"),
			status: http.StatusForbidden, code: "AccessDenied", message: blockedPut},
		{name: "copy, sse-c destination", op: "CopyObject", header: ssec("x-amz-"),
			status: http.StatusForbidden, code: "AccessDenied", message: `Not authorized to perform: s3:CopyObject on resource: "arn:aws:s3:::b/k" because this bucket has blocked upload requests that specify Server Side Encryption with Customer provided keys (SSE-C). Please specify a different server-side encryption type.`},
		{name: "create multipart, sse-c", op: "CreateMultipartUpload", header: ssec("x-amz-"),
			status: http.StatusForbidden, code: "AccessDenied", message: blockedPut},
		{name: "upload part, sse-c", op: "UploadPart", header: ssec("x-amz-"),
			status: http.StatusForbidden, code: "AccessDenied", message: blockedPut},
		{name: "copy, sse-c copy source", op: "CopyObject", header: ssec("x-amz-copy-source-"),
			status: http.StatusBadRequest, code: "InvalidRequest", message: notApplicable},
		{name: "upload part copy, sse-c copy source", op: "UploadPartCopy", header: ssec("x-amz-copy-source-"),
			status: http.StatusBadRequest, code: "InvalidRequest", message: notApplicable},
		{name: "complete, sse-c", op: "CompleteMultipartUpload", header: ssec("x-amz-"),
			status: http.StatusBadRequest, code: "InvalidRequest", message: "The object was stored using a form of Server Side Encryption. Correct SSE-C request parameters are required for this request when specifying checksums for each part."},
		{name: "get, sse-c", op: "GetObject", header: ssec("x-amz-"),
			status: http.StatusBadRequest, code: "InvalidRequest", message: notApplicable},
		{name: "head, sse-c", op: "HeadObject", header: ssec("x-amz-"),
			status: http.StatusBadRequest, code: "InvalidRequest", message: notApplicable},
		{name: "get, sse header", op: "GetObject", header: map[string]string{"x-amz-server-side-encryption": "AES256"},
			status: http.StatusBadRequest, code: "InvalidArgument", message: "x-amz-server-side-encryption header is not supported for this operation.", argName: "x-amz-server-side-encryption", argValue: "AES256"},
		{name: "head, sse header", op: "HeadObject", header: map[string]string{"x-amz-server-side-encryption": "AES256"},
			status: http.StatusBadRequest, code: "InvalidArgument", message: "x-amz-server-side-encryption header is not supported for this operation.", argName: "x-amz-server-side-encryption", argValue: "AES256"},
		{name: "get, no header", op: "GetObject"},
		{name: "complete, no header", op: "CompleteMultipartUpload"},
		{name: "delete ignores sse headers", op: "DeleteObject", header: ssec("x-amz-")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPut, "/b/k", nil)
			r = r.WithContext(WithObject(r.Context(), model.Object{Bucket: model.Bucket{Name: "b"}, Key: "k"}))
			for k, v := range tc.header {
				r.Header.Set(k, v)
			}
			for _, v := range tc.multi {
				r.Header.Add("X-Amz-Server-Side-Encryption", v)
			}

			served := false
			w := httptest.NewRecorder()
			SSEChecked(tc.op, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { served = true })).ServeHTTP(w, r)

			if tc.status == 0 {
				assert.True(t, served, "body: %s", w.Body.String())
				return
			}
			require.False(t, served, "a refused request must not reach the handler")
			require.Equal(t, tc.status, w.Code)
			got := decodeS3Error(t, w)
			assert.Equal(t, tc.code, got.Code)
			assert.Equal(t, tc.message, got.Message)
			assert.Equal(t, tc.argName, got.ArgumentName)
			assert.Equal(t, tc.argValue, got.ArgumentValue)
			assert.Equal(t, tc.hdr, got.Header)
		})
	}
}
