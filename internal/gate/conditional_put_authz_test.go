package gate

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/mulgadc/bluebottle/pkg/iampolicy"
	"github.com/mulgadc/predastore/internal/config"
	"github.com/mulgadc/predastore/internal/gate/auth"
	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	keyPutOnly = "AKIAPUTONLY"
	keyPutGet  = "AKIAPUTGET"
)

// readGate serves one bucket of the owner's account to two callers in it: one
// granted s3:PutObject alone, one granted s3:PutObject and s3:GetObject.
type readGate struct {
	t      *testing.T
	server *Server
	blob   *memBlob
}

func newReadGate(t *testing.T) readGate {
	t.Helper()
	grant := func(actions ...string) []iampolicy.PolicyDocument {
		return []iampolicy.PolicyDocument{{Version: iampolicy.Version2012, Statement: []iampolicy.Statement{{
			Effect: "Allow", Action: iampolicy.StringOrArr(actions), Resource: iampolicy.StringOrArr{"*"},
		}}}}
	}
	blob := newMemBlob()
	server := newTestGate(t, Config{
		Region:      "ap-southeast-2",
		Meta:        newFakeMeta(t, model.BucketMetadata{Name: "owner-bucket", Region: "ap-southeast-2", AccountID: acctOwner}),
		Blob:        blob,
		RS:          RS{Data: 2, Parity: 1},
		BlobNodeIDs: []config.NodeID{1, 2, 3},
		CredProv: &stubCredProvider{creds: map[string]*auth.CredentialResult{
			keyOwner:   {SecretAccessKey: secret, AccountID: acctOwner, PolicyDocuments: []iampolicy.PolicyDocument{allowAllPolicy}},
			keyPutOnly: {SecretAccessKey: secret, AccountID: acctOwner, PolicyDocuments: grant("s3:PutObject")},
			keyPutGet:  {SecretAccessKey: secret, AccountID: acctOwner, PolicyDocuments: grant("s3:PutObject", "s3:GetObject")},
		}},
	})
	return readGate{t: t, server: server, blob: blob}
}

// do sends a signed request as accessKey, through endpoint when one is given.
func (g readGate) do(method, target, accessKey string, body []byte, header http.Header, endpoint *iampolicy.PolicyDocument) *httptest.ResponseRecorder {
	g.t.Helper()
	req := httptest.NewRequest(method, target, bytes.NewReader(body))
	req.ContentLength = int64(len(body))
	for k, v := range header {
		req.Header[k] = v
	}
	if endpoint != nil {
		h := testHeader()
		req.RemoteAddr = h.Source.String()
		req = req.WithContext(withEndpoint(req.Context(), h, endpoint))
	}
	signTestReq(g.t, req, body, accessKey, secret, "ap-southeast-2", "s3")
	rr := httptest.NewRecorder()
	g.server.ServeHTTP(rr, req)
	return rr
}

// read is what the owner reads back of key: its status, and its body when
// the read succeeds.
func (g readGate) read(key string) (int, string) {
	g.t.Helper()
	rr := g.do(http.MethodGet, "/owner-bucket/"+key, keyOwner, nil, nil, nil)
	if rr.Code != http.StatusOK {
		return rr.Code, ""
	}
	return rr.Code, rr.Body.String()
}

// An If-Match PutObject reveals the destination's ETag, so a caller needs
// s3:GetObject on it as well as s3:PutObject, as on AWS. A PUT-only caller is
// refused with 403 on a present and on an absent key and writes nothing.
// Verifies: Q-68.
func TestAnIfMatchPutNeedsGetObjectOnTheDestination(t *testing.T) {
	g := newReadGate(t)
	put := g.do(http.MethodPut, "/owner-bucket/present", keyOwner, []byte("first"), nil, nil)
	require.Equal(t, http.StatusOK, put.Code, put.Body.String())
	etag := put.Header().Get("ETag")

	for _, key := range []string{"present", "absent"} {
		t.Run(key, func(t *testing.T) {
			code, body := g.read(key)
			mutations := g.blob.mutationCount()

			rr := g.do(http.MethodPut, "/owner-bucket/"+key, keyPutOnly, []byte("second"),
				http.Header{"If-Match": {etag}}, nil)

			require.Equal(t, http.StatusForbidden, rr.Code, rr.Body.String())
			assert.Contains(t, rr.Body.String(), "<Code>AccessDenied</Code>")
			assert.Equal(t, mutations, g.blob.mutationCount(), "a shard was written")
			gotCode, gotBody := g.read(key)
			assert.Equal(t, code, gotCode)
			assert.Equal(t, body, gotBody)
		})
	}

	t.Run("both grants", func(t *testing.T) {
		rr := g.do(http.MethodPut, "/owner-bucket/present", keyPutGet, []byte("second"),
			http.Header{"If-Match": {etag}}, nil)
		require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
		code, body := g.read("present")
		assert.Equal(t, http.StatusOK, code)
		assert.Equal(t, "second", body)
	})

	t.Run("If-None-Match needs only PutObject", func(t *testing.T) {
		rr := g.do(http.MethodPut, "/owner-bucket/fresh", keyPutOnly, []byte("new"),
			http.Header{"If-None-Match": {"*"}}, nil)
		require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
		code, body := g.read("fresh")
		assert.Equal(t, http.StatusOK, code)
		assert.Equal(t, "new", body)
	})
}

// An endpoint policy that denies s3:GetObject on the destination refuses an
// If-Match PutObject from a caller whose identity holds both grants, and
// leaves an unconditional write through the same endpoint alone.
// Verifies: Q-68.
func TestAnEndpointPolicyThatDeniesTheReadRefusesAnIfMatchPut(t *testing.T) {
	g := newReadGate(t)
	put := g.do(http.MethodPut, "/owner-bucket/k", keyOwner, []byte("first"), nil, nil)
	require.Equal(t, http.StatusOK, put.Code, put.Body.String())
	denyRead, err := iampolicy.ParseEndpointPolicy([]byte(`{"Version":"2012-10-17","Statement":[` +
		`{"Effect":"Allow","Principal":"*","Action":"s3:*","Resource":"*"},` +
		`{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::owner-bucket/k"}]}`))
	require.NoError(t, err)
	mutations := g.blob.mutationCount()

	rr := g.do(http.MethodPut, "/owner-bucket/k", keyPutGet, []byte("second"),
		http.Header{"If-Match": {put.Header().Get("ETag")}}, &denyRead)

	require.Equal(t, http.StatusForbidden, rr.Code, rr.Body.String())
	assert.Equal(t, mutations, g.blob.mutationCount(), "a shard was written")
	_, body := g.read("k")
	assert.Equal(t, "first", body)

	rr = g.do(http.MethodPut, "/owner-bucket/k", keyPutGet, []byte("third"), nil, &denyRead)
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
}

// Only the routed PutObject needs the read. A copy, a part upload and a part
// copy that carry If-Match reach their handlers on s3:PutObject alone.
func TestOnlyThePutObjectRouteNeedsTheIfMatchRead(t *testing.T) {
	for name, tc := range map[string]struct {
		target, source string
		want           bool
	}{
		"PutObject":      {target: "/b/k", want: true},
		"versioned put":  {target: "/b/k?versionId=v", want: true},
		"CopyObject":     {target: "/b/k", source: "/b/src"},
		"UploadPart":     {target: "/b/k?partNumber=1&uploadId=u"},
		"UploadPartCopy": {target: "/b/k?partNumber=1&uploadId=u", source: "/b/src"},
		"sub-resource":   {target: "/b/k?tagging"},
	} {
		req := httptest.NewRequest(http.MethodPut, tc.target, nil)
		req.Header.Set("If-Match", `"etag"`)
		if tc.source != "" {
			req.Header.Set("X-Amz-Copy-Source", tc.source)
		}
		assert.Equal(t, tc.want, needsIfMatchRead(req), name)
		req.Header.Del("If-Match")
		assert.False(t, needsIfMatchRead(req), "%s without If-Match", name)
	}
}
