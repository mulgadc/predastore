package handlers

import (
	"fmt"
	"net/http"
	"strings"
)

// sseHeader names the encryption an object has at rest. Every fragment is
// sealed with AES-256-GCM under the cluster key, so the answer is always the
// one S3 gives for its SSE-S3 default.
const sseHeader = "X-Amz-Server-Side-Encryption"

const (
	sseKMSKeyIDHeader   = "X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id"
	sseKMSContextHeader = "X-Amz-Server-Side-Encryption-Context"
)

// sseCustomerHeaders and sseCopySourceCustomerHeaders carry a customer-provided
// key (SSE-C) for the object and for a copy's source.
var (
	sseCustomerHeaders = []string{
		"X-Amz-Server-Side-Encryption-Customer-Algorithm",
		"X-Amz-Server-Side-Encryption-Customer-Key",
		"X-Amz-Server-Side-Encryption-Customer-Key-Md5",
	}
	sseCopySourceCustomerHeaders = []string{
		"X-Amz-Copy-Source-Server-Side-Encryption-Customer-Algorithm",
		"X-Amz-Copy-Source-Server-Side-Encryption-Customer-Key",
		"X-Amz-Copy-Source-Server-Side-Encryption-Customer-Key-Md5",
	}
)

// setSSEHeader reports the encryption every stored object has.
func setSSEHeader(h http.Header) {
	h.Set(sseHeader, "AES256")
}

// SSEChecked refuses a request to the route op when it asks for an encryption
// predastore does not do, before the handler reads the body or stores
// anything. Routes that take no encryption headers pass through unchanged.
func SSEChecked(op string, next http.Handler) http.Handler {
	switch op {
	case "PutObject", "CopyObject", "CreateMultipartUpload", "UploadPart",
		"UploadPartCopy", "CompleteMultipartUpload", "GetObject", "HeadObject":
	default:
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if refusal := checkSSE(op, r); refusal != nil {
			writeS3ErrorBody(w, r, refusal.status, *refusal.body)
			return
		}
		next.ServeHTTP(w, r)
	})
}

type sseRefusal struct {
	status int
	body   *S3Error
}

func refuse(status int, code, message string) *sseRefusal {
	return &sseRefusal{status: status, body: &S3Error{Code: code, Message: message}}
}

// checkSSE returns the answer S3 gives the request, or nil when it may go on.
// The answers are the ones S3 gives a bucket with SSE-C blocked, its default
// since April 2026, except that SSE-KMS is not implemented.
func checkSSE(op string, r *http.Request) *sseRefusal {
	h := r.Header
	switch op {
	case "PutObject", "CopyObject", "CreateMultipartUpload":
		if refusal := checkAlgorithm(h); refusal != nil {
			return refusal
		}
		if anyHeader(h, sseCustomerHeaders) {
			return blockedSSEC(op, r)
		}
	case "UploadPart", "UploadPartCopy":
		if anyHeader(h, sseCustomerHeaders) {
			return blockedSSEC(op, r)
		}
	case "CompleteMultipartUpload":
		if anyHeader(h, sseCustomerHeaders) {
			return refuse(http.StatusBadRequest, "InvalidRequest",
				"The object was stored using a form of Server Side Encryption. Correct SSE-C request parameters are required for this request when specifying checksums for each part.")
		}
	case "GetObject", "HeadObject":
		if v := h.Get(sseHeader); v != "" {
			refusal := refuse(http.StatusBadRequest, "InvalidArgument",
				"x-amz-server-side-encryption header is not supported for this operation.")
			refusal.body.ArgumentName, refusal.body.ArgumentValue = "x-amz-server-side-encryption", v
			return refusal
		}
		if anyHeader(h, sseCustomerHeaders) {
			return notApplicable()
		}
	}
	if (op == "CopyObject" || op == "UploadPartCopy") && anyHeader(h, sseCopySourceCustomerHeaders) {
		return notApplicable()
	}
	return nil
}

// checkAlgorithm validates the encryption a write asks for. AES256 is what
// every object gets; the KMS modes need a KMS, which the platform lacks.
func checkAlgorithm(h http.Header) *sseRefusal {
	// A repeated header is one value with the parts joined, as HTTP defines it,
	// so a second algorithm cannot hide behind an accepted first one.
	v := strings.Join(h.Values(sseHeader), ",")
	switch v {
	case "", "AES256":
	case "aws:kms", "aws:kms:dsse":
		refusal := refuse(http.StatusNotImplemented, "NotImplemented",
			"A header you provided implies functionality that is not implemented")
		refusal.body.Header = "x-amz-server-side-encryption"
		return refusal
	default:
		refusal := refuse(http.StatusBadRequest, "InvalidArgument", "The encryption method specified is not supported")
		refusal.body.ArgumentName, refusal.body.ArgumentValue = "x-amz-server-side-encryption", v
		return refusal
	}
	if h.Get(sseKMSKeyIDHeader) != "" || h.Get(sseKMSContextHeader) != "" {
		refusal := refuse(http.StatusBadRequest, "InvalidArgument",
			"Server Side Encryption with AWS KMS managed key requires HTTP header x-amz-server-side-encryption : aws:kms")
		refusal.body.ArgumentName, refusal.body.ArgumentValue = "x-amz-server-side-encryption", v
		return refusal
	}
	return nil
}

// blockedSSEC is the refusal S3 gives an upload that asks for SSE-C on a bucket
// that blocks it. S3 names the caller too; the handlers do not carry it.
func blockedSSEC(op string, r *http.Request) *sseRefusal {
	action := "s3:PutObject"
	if op == "CopyObject" {
		action = "s3:CopyObject"
	}
	object, _ := ObjectFrom(r.Context())
	return refuse(http.StatusForbidden, "AccessDenied", fmt.Sprintf(
		"Not authorized to perform: %s on resource: \"arn:aws:s3:::%s/%s\" because this bucket has blocked upload requests that specify Server Side Encryption with Customer provided keys (SSE-C). Please specify a different server-side encryption type.",
		action, object.Bucket.Name, object.Key))
}

// notApplicable answers SSE-C parameters for an object that was not stored
// with SSE-C, which is every object here.
func notApplicable() *sseRefusal {
	return refuse(http.StatusBadRequest, "InvalidRequest", "The encryption parameters are not applicable to this object.")
}

func anyHeader(h http.Header, names []string) bool {
	for _, name := range names {
		if _, ok := h[name]; ok {
			return true
		}
	}
	return false
}
