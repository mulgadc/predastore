package handlers

import "net/http"

// sseHeader names the encryption an object has at rest. Every fragment is
// sealed with AES-256-GCM under the cluster key, so the answer is always the
// one S3 gives for its SSE-S3 default.
const sseHeader = "X-Amz-Server-Side-Encryption"

// setSSEHeader reports the encryption every stored object has.
func setSSEHeader(h http.Header) {
	h.Set(sseHeader, "AES256")
}
