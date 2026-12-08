package gate

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"hash/crc32"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/mulgadc/bluebottle/pkg/iampolicy"
	"github.com/mulgadc/predastore/internal/gate/auth"
	"github.com/mulgadc/predastore/internal/gate/handlers"
	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/mulgadc/predastore/internal/meta"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	keyCORSReadOnly = "AKIACORSREAD"
	keyDenyCORS     = "AKIADENYCORS"
)

func policyOf(statements ...iampolicy.Statement) []iampolicy.PolicyDocument {
	return []iampolicy.PolicyDocument{{Version: "2012-10-17", Statement: statements}}
}

func stmt(effect string, actions ...string) iampolicy.Statement {
	return iampolicy.Statement{Effect: effect, Action: iampolicy.StringOrArr(actions), Resource: iampolicy.StringOrArr{"*"}}
}

// corsServer is a gate over an in-memory meta store, with the bucket and
// principal set the CORS tests need.
func corsServer(t *testing.T, mc MetaClient) *Server {
	t.Helper()
	if mc == nil {
		mc = newFakeMeta(t,
			model.BucketMetadata{Name: "owner-bucket", Region: "ap-southeast-2", AccountID: acctOwner},
			model.BucketMetadata{Name: "public-bucket", Region: "ap-southeast-2", AccountID: acctOwner, Public: true},
		)
	}
	return newTestGate(t, Config{
		Region: "ap-southeast-2",
		Meta:   mc,
		CredProv: &stubCredProvider{creds: map[string]*auth.CredentialResult{
			keyOwner:        {SecretAccessKey: secret, AccountID: acctOwner, PolicyDocuments: []iampolicy.PolicyDocument{allowAllPolicy}},
			keyOther:        {SecretAccessKey: secret, AccountID: acctOther, PolicyDocuments: []iampolicy.PolicyDocument{allowAllPolicy}},
			keyCORSReadOnly: {SecretAccessKey: secret, AccountID: acctOwner, PolicyDocuments: policyOf(stmt("Allow", "s3:GetBucketCORS"))},
			keyDenyCORS: {SecretAccessKey: secret, AccountID: acctOwner, PolicyDocuments: policyOf(
				stmt("Allow", "s3:*"), stmt("Deny", "s3:PutBucketCORS"))},
		}},
	})
}

// send drives one signed request through the whole gate. Headers are set
// before signing, as a client sets them.
func send(t *testing.T, server *Server, method, target, accessKey string, body []byte, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, target, bytes.NewReader(body))
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	if accessKey != "" {
		signTestReq(t, req, body, accessKey, secret, "ap-southeast-2", "s3")
	}
	rr := httptest.NewRecorder()
	server.ServeHTTP(rr, req)
	return rr
}

func md5Header(body []byte) map[string]string {
	return map[string]string{"Content-MD5": contentMD5(body)}
}

const corsDoc = `<CORSConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` +
	`<CORSRule><AllowedHeader>*</AllowedHeader><AllowedMethod>GET</AllowedMethod><AllowedMethod>PUT</AllowedMethod>` +
	`<AllowedOrigin>https://a.example.com</AllowedOrigin><ExposeHeader>ETag</ExposeHeader><MaxAgeSeconds>300</MaxAgeSeconds><ID>r1</ID></CORSRule>` +
	`<CORSRule><AllowedMethod>GET</AllowedMethod><AllowedOrigin>*</AllowedOrigin></CORSRule>` +
	`</CORSConfiguration>`

// The rules in the element order AWS returns them, whatever order they came in.
const corsDocAsReturned = `<CORSConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` +
	`<CORSRule><ID>r1</ID><AllowedOrigin>https://a.example.com</AllowedOrigin><AllowedMethod>GET</AllowedMethod><AllowedMethod>PUT</AllowedMethod>` +
	`<MaxAgeSeconds>300</MaxAgeSeconds><ExposeHeader>ETag</ExposeHeader><AllowedHeader>*</AllowedHeader></CORSRule>` +
	`<CORSRule><AllowedOrigin>*</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule>` +
	`</CORSConfiguration>`

func putCORS(t *testing.T, server *Server, bucket, key string) *httptest.ResponseRecorder {
	t.Helper()
	return send(t, server, http.MethodPut, "/"+bucket+"?cors", key, []byte(corsDoc), md5Header([]byte(corsDoc)))
}

func TestBucketCORSRoundTrip(t *testing.T) {
	server := corsServer(t, nil)

	rr := send(t, server, http.MethodGet, "/owner-bucket?cors", keyOwner, nil, nil)
	require.Equal(t, http.StatusNotFound, rr.Code, "body: %s", rr.Body.String())
	assert.Contains(t, rr.Body.String(), "<Code>NoSuchCORSConfiguration</Code>")
	assert.Contains(t, rr.Body.String(), "<BucketName>owner-bucket</BucketName>")

	rr = putCORS(t, server, "owner-bucket", keyOwner)
	require.Equal(t, http.StatusOK, rr.Code, "body: %s", rr.Body.String())
	assert.Empty(t, rr.Body.String())

	rr = send(t, server, http.MethodGet, "/owner-bucket?cors", keyOwner, nil, nil)
	require.Equal(t, http.StatusOK, rr.Code, "body: %s", rr.Body.String())
	assert.Equal(t, corsDocAsReturned, strings.TrimSpace(rr.Body.String()))

	rr = send(t, server, http.MethodDelete, "/owner-bucket?cors", keyOwner, nil, nil)
	require.Equal(t, http.StatusNoContent, rr.Code, "body: %s", rr.Body.String())

	rr = send(t, server, http.MethodGet, "/owner-bucket?cors", keyOwner, nil, nil)
	assert.Equal(t, http.StatusNotFound, rr.Code, "body: %s", rr.Body.String())

	// Deleting again is not an error, as on S3.
	rr = send(t, server, http.MethodDelete, "/owner-bucket?cors", keyOwner, nil, nil)
	assert.Equal(t, http.StatusNoContent, rr.Code, "body: %s", rr.Body.String())
}

func TestBucketCORSOnMissingBucketIsNoSuchBucket(t *testing.T) {
	server := corsServer(t, nil)
	for _, rr := range []*httptest.ResponseRecorder{
		putCORS(t, server, "absent-bucket", keyOwner),
		send(t, server, http.MethodGet, "/absent-bucket?cors", keyOwner, nil, nil),
		send(t, server, http.MethodDelete, "/absent-bucket?cors", keyOwner, nil, nil),
	} {
		assert.Equal(t, http.StatusNotFound, rr.Code, "body: %s", rr.Body.String())
		assert.Contains(t, rr.Body.String(), "NoSuchBucket")
	}
}

func crc32Of(body []byte) string {
	sum := crc32.ChecksumIEEE(body)
	return base64.StdEncoding.EncodeToString([]byte{byte(sum >> 24), byte(sum >> 16), byte(sum >> 8), byte(sum)})
}

func TestPutBucketCORSDigests(t *testing.T) {
	body := []byte(corsDoc)
	wrongMD5 := md5.Sum([]byte("other"))
	for _, tc := range []struct {
		name    string
		headers map[string]string
		status  int
		code    string
		message string
	}{
		{"no digest", nil, http.StatusBadRequest, "InvalidRequest",
			"Missing required header for this request: Content-MD5 OR x-amz-checksum-*"},
		{"wrong Content-MD5", map[string]string{"Content-MD5": base64.StdEncoding.EncodeToString(wrongMD5[:])},
			http.StatusBadRequest, "BadDigest", ""},
		{"Content-MD5 not base64", map[string]string{"Content-MD5": "%%%"}, http.StatusBadRequest, "InvalidDigest", ""},
		{"right CRC32 only", map[string]string{"X-Amz-Checksum-Crc32": crc32Of(body)}, http.StatusOK, "", ""},
		{"wrong CRC32 only", map[string]string{"X-Amz-Checksum-Crc32": crc32Of([]byte("other"))},
			http.StatusBadRequest, "BadDigest", ""},
		{"SHA512", map[string]string{"X-Amz-Checksum-Sha512": "AAAA"}, http.StatusBadRequest, "InvalidRequest", ""},
		{"SHA512 with a right Content-MD5", map[string]string{"X-Amz-Checksum-Sha512": "AAAA",
			"Content-MD5": contentMD5(body)}, http.StatusBadRequest, "InvalidRequest", ""},
		{"CRC32 declared but not sent", map[string]string{"X-Amz-Sdk-Checksum-Algorithm": "CRC32",
			"Content-MD5": contentMD5(body)}, http.StatusBadRequest, "InvalidRequest",
			"x-amz-sdk-checksum-algorithm specified, but no corresponding x-amz-checksum-* or x-amz-trailer headers were found."},
		{"CRC32 declared and sent", map[string]string{"X-Amz-Sdk-Checksum-Algorithm": "CRC32",
			"X-Amz-Checksum-Crc32": crc32Of(body)}, http.StatusOK, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := corsServer(t, nil)
			rr := send(t, server, http.MethodPut, "/owner-bucket?cors", keyOwner, body, tc.headers)

			require.Equal(t, tc.status, rr.Code, "body: %s", rr.Body.String())
			if tc.code != "" {
				assert.Contains(t, rr.Body.String(), "<Code>"+tc.code+"</Code>")
				assert.Contains(t, rr.Body.String(), tc.message)
			}
			got := send(t, server, http.MethodGet, "/owner-bucket?cors", keyOwner, nil, nil)
			assert.Equal(t, tc.status == http.StatusOK, got.Code == http.StatusOK, "a refused write must store nothing")
		})
	}
}

func TestPutBucketCORSOverTheSizeLimit(t *testing.T) {
	server := corsServer(t, nil)
	body := []byte(`<CORSConfiguration>` + strings.Repeat(" ", 64*1024) + `</CORSConfiguration>`)

	rr := send(t, server, http.MethodPut, "/owner-bucket?cors", keyOwner, body, md5Header(body))

	require.Equal(t, http.StatusBadRequest, rr.Code, "body: %s", rr.Body.String())
	assert.Contains(t, rr.Body.String(), "<Code>MaxMessageLengthExceeded</Code><Message>Your request was too big.</Message>")
	assert.Contains(t, rr.Body.String(), "<MaxMessageLengthBytes>65536</MaxMessageLengthBytes>")
}

func TestPutBucketCORSRefusesAnInvalidConfiguration(t *testing.T) {
	server := corsServer(t, nil)
	body := []byte(`<CORSConfiguration><CORSRule><AllowedMethod>get</AllowedMethod><AllowedOrigin>*</AllowedOrigin></CORSRule></CORSConfiguration>`)

	rr := send(t, server, http.MethodPut, "/owner-bucket?cors", keyOwner, body, md5Header(body))

	require.Equal(t, http.StatusBadRequest, rr.Code, "body: %s", rr.Body.String())
	assert.Contains(t, rr.Body.String(), "Found unsupported HTTP method in CORS config. Unsupported method is get")
}

func TestBucketCORSIAMActions(t *testing.T) {
	server := corsServer(t, nil)

	// s3:GetBucketCORS alone reads and does nothing else.
	rr := send(t, server, http.MethodGet, "/owner-bucket?cors", keyCORSReadOnly, nil, nil)
	assert.Equal(t, http.StatusNotFound, rr.Code, "body: %s", rr.Body.String())
	rr = putCORS(t, server, "owner-bucket", keyCORSReadOnly)
	assert.Equal(t, http.StatusForbidden, rr.Code, "body: %s", rr.Body.String())
	rr = send(t, server, http.MethodDelete, "/owner-bucket?cors", keyCORSReadOnly, nil, nil)
	assert.Equal(t, http.StatusForbidden, rr.Code, "body: %s", rr.Body.String())

	// DeleteBucketCors authorizes as s3:PutBucketCORS, as on AWS.
	require.Equal(t, http.StatusOK, putCORS(t, server, "owner-bucket", keyOwner).Code)
	rr = send(t, server, http.MethodDelete, "/owner-bucket?cors", keyDenyCORS, nil, nil)
	assert.Equal(t, http.StatusForbidden, rr.Code, "body: %s", rr.Body.String())
	assert.Equal(t, http.StatusOK, send(t, server, http.MethodGet, "/owner-bucket?cors", keyOwner, nil, nil).Code)
}

// A request naming two sub-resources is routed to one operation and must be
// authorized as that same operation, so a deny on the other cannot be escaped
// and an allow on one cannot reach the other.
func TestBucketCORSMixedQueryAuthorizesAsTheRoutedOperation(t *testing.T) {
	server := corsServer(t, nil)
	require.Equal(t, http.StatusOK, putCORS(t, server, "owner-bucket", keyOwner).Code)

	rr := send(t, server, http.MethodDelete, "/owner-bucket?tagging&cors", keyDenyCORS, nil, nil)
	assert.Equal(t, http.StatusNoContent, rr.Code, "routed and authorized as DeleteBucketTagging: %s", rr.Body.String())

	tags := []byte(`<Tagging><TagSet><Tag><Key>k</Key><Value>v</Value></Tag></TagSet></Tagging>`)
	rr = send(t, server, http.MethodPut, "/owner-bucket?tagging&cors", keyDenyCORS, tags, md5Header(tags))
	assert.Equal(t, http.StatusNoContent, rr.Code, "routed and authorized as PutBucketTagging: %s", rr.Body.String())

	rr = send(t, server, http.MethodGet, "/owner-bucket?cors", keyOwner, nil, nil)
	require.Equal(t, http.StatusOK, rr.Code, "the CORS rules must be untouched: %s", rr.Body.String())
	assert.Equal(t, corsDocAsReturned, strings.TrimSpace(rr.Body.String()))
}

func TestBucketCORSCrossAccountIsDenied(t *testing.T) {
	server := corsServer(t, nil)
	require.Equal(t, http.StatusOK, putCORS(t, server, "owner-bucket", keyOwner).Code)

	for _, rr := range []*httptest.ResponseRecorder{
		putCORS(t, server, "owner-bucket", keyOther),
		send(t, server, http.MethodGet, "/owner-bucket?cors", keyOther, nil, nil),
		send(t, server, http.MethodDelete, "/owner-bucket?cors", keyOther, nil, nil),
	} {
		assert.Equal(t, http.StatusForbidden, rr.Code, "body: %s", rr.Body.String())
		assert.Contains(t, rr.Body.String(), "AccessDenied")
	}
}

// The public flag opens reads of a bucket's objects, not of its CORS rules:
// AWS shows those only to a caller granted s3:GetBucketCORS.
func TestPublicBucketDoesNotPublishItsCORSRules(t *testing.T) {
	server := corsServer(t, nil)
	require.Equal(t, http.StatusOK, putCORS(t, server, "public-bucket", keyOwner).Code)

	rr := send(t, server, http.MethodGet, "/public-bucket?cors", keyOther, nil, nil)
	assert.Equal(t, http.StatusForbidden, rr.Code, "signed cross-account: %s", rr.Body.String())

	declared := newTestGate(t, newAuthTestConfig())
	rr = send(t, declared, http.MethodGet, "/test-bucket01?cors", "", nil, nil)
	assert.Equal(t, http.StatusForbidden, rr.Code, "unsigned: %s", rr.Body.String())
	rr = send(t, declared, http.MethodGet, "/test-bucket01", "", nil, nil)
	assert.Equal(t, http.StatusOK, rr.Code, "the public listing still works: %s", rr.Body.String())
}

func TestBucketCORSHonoursExpectedBucketOwner(t *testing.T) {
	server := corsServer(t, nil)
	wrong := map[string]string{handlers.ExpectedBucketOwnerHeader: acctOther}
	for _, rr := range []*httptest.ResponseRecorder{
		send(t, server, http.MethodPut, "/owner-bucket?cors", keyOwner, []byte(corsDoc),
			map[string]string{handlers.ExpectedBucketOwnerHeader: acctOther, "Content-MD5": contentMD5([]byte(corsDoc))}),
		send(t, server, http.MethodGet, "/owner-bucket?cors", keyOwner, nil, wrong),
		send(t, server, http.MethodDelete, "/owner-bucket?cors", keyOwner, nil, wrong),
	} {
		assert.Equal(t, http.StatusForbidden, rr.Code, "body: %s", rr.Body.String())
	}
}

// pausingMeta holds the first CORS write at the transaction until released,
// standing in for a request that stalls between authorization and commit.
type pausingMeta struct {
	*fakeMeta

	once    sync.Once
	paused  chan struct{}
	release chan struct{}
}

func (p *pausingMeta) Txn(ctx context.Context, checks []meta.TxnCheck, writes []meta.TxnWrite) (meta.TxnOutcome, []meta.TxnValue, error) {
	if strings.HasPrefix(string(writes[0].Key), model.TableBucketCORS+"/") {
		first := false
		p.once.Do(func() { first = true })
		if first {
			close(p.paused)
			<-p.release
		}
	}
	return p.fakeMeta.Txn(ctx, checks, writes)
}

// A write held past a delete and a re-create of the bucket name must not land
// on the new bucket: the new owner's rules stay as the new owner wrote them.
func TestBucketCORSWriteHeldPastRecreateIsRefused(t *testing.T) {
	for _, tc := range []struct {
		name string
		old  func(*testing.T, *Server) *httptest.ResponseRecorder
	}{
		{"put", func(t *testing.T, s *Server) *httptest.ResponseRecorder { return putCORS(t, s, "reused", keyOwner) }},
		{"delete", func(t *testing.T, s *Server) *httptest.ResponseRecorder {
			return send(t, s, http.MethodDelete, "/reused?cors", keyOwner, nil, nil)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mc := &pausingMeta{fakeMeta: newFakeMeta(t), paused: make(chan struct{}), release: make(chan struct{})}
			server := corsServer(t, mc)
			require.Equal(t, http.StatusOK, send(t, server, http.MethodPut, "/reused", keyOwner, nil, nil).Code)

			done := make(chan *httptest.ResponseRecorder)
			go func() { done <- tc.old(t, server) }()
			<-mc.paused

			require.Equal(t, http.StatusNoContent, send(t, server, http.MethodDelete, "/reused", keyOwner, nil, nil).Code)
			require.Equal(t, http.StatusOK, send(t, server, http.MethodPut, "/reused", keyOther, nil, nil).Code)
			require.Equal(t, http.StatusOK, putCORS(t, server, "reused", keyOther).Code)

			close(mc.release)
			old := <-done
			assert.Equal(t, http.StatusNotFound, old.Code, "body: %s", old.Body.String())
			assert.Contains(t, old.Body.String(), "NoSuchBucket")

			rr := send(t, server, http.MethodGet, "/reused?cors", keyOther, nil, nil)
			require.Equal(t, http.StatusOK, rr.Code, "body: %s", rr.Body.String())
			assert.Equal(t, corsDocAsReturned, strings.TrimSpace(rr.Body.String()))
		})
	}
}

// A row left behind by a gate that deleted the bucket without it belongs to
// the old bucket, and a new bucket of the same name does not inherit it.
func TestBucketCORSRowOfAnEarlierBucketIsNotInherited(t *testing.T) {
	mc := newFakeMeta(t)
	server := corsServer(t, mc)
	require.Equal(t, http.StatusOK, send(t, server, http.MethodPut, "/reused", keyOwner, nil, nil).Code)
	require.Equal(t, http.StatusOK, putCORS(t, server, "reused", keyOwner).Code)

	// An older gate's DeleteBucket removes only the bucket record, and another
	// gate serves the new owner.
	delete(mc.rows, handlers.TableKey(model.TableBuckets, "reused"))
	other := corsServer(t, mc)
	require.Equal(t, http.StatusOK, send(t, other, http.MethodPut, "/reused", keyOther, nil, nil).Code)
	require.Contains(t, mc.rows, handlers.TableKey(model.TableBucketCORS, "reused"))

	rr := send(t, other, http.MethodGet, "/reused?cors", keyOther, nil, nil)
	assert.Equal(t, http.StatusNotFound, rr.Code, "body: %s", rr.Body.String())
	assert.Contains(t, rr.Body.String(), "NoSuchCORSConfiguration")

	rr = send(t, other, http.MethodGet, "/reused?list-type=2", keyOther, nil, map[string]string{"Origin": "https://a.example.com"})
	require.Equal(t, http.StatusOK, rr.Code, "body: %s", rr.Body.String())
	assert.Empty(t, responseCORSHeaders(rr))
}

func TestDeleteBucketRemovesTheCORSRow(t *testing.T) {
	mc := newFakeMeta(t)
	server := corsServer(t, mc)
	require.Equal(t, http.StatusOK, send(t, server, http.MethodPut, "/gone", keyOwner, nil, nil).Code)
	require.Equal(t, http.StatusOK, putCORS(t, server, "gone", keyOwner).Code)

	require.Equal(t, http.StatusNoContent, send(t, server, http.MethodDelete, "/gone", keyOwner, nil, nil).Code)

	assert.NotContains(t, mc.rows, handlers.TableKey(model.TableBucketCORS, "gone"))
}

// recreatingMeta runs onBucketDelete once, right after the bucket record named
// by key is deleted, standing in for a new owner who takes the name while the
// old owner's DeleteBucket is still cleaning up.
type recreatingMeta struct {
	*fakeMeta

	key            string
	onBucketDelete func()
}

func (m *recreatingMeta) Delete(ctx context.Context, key string) error {
	err := m.fakeMeta.Delete(ctx, key)
	if key == m.key && m.onBucketDelete != nil {
		hook := m.onBucketDelete
		m.onBucketDelete = nil
		hook()
	}
	return err
}

// The new owner was told its rules are stored, so the old owner's cleanup of
// the same name must leave them.
func TestDeleteBucketCleanupKeepsTheNextOwnersCORSRules(t *testing.T) {
	mc := &recreatingMeta{fakeMeta: newFakeMeta(t), key: handlers.TableKey(model.TableBuckets, "reused")}
	server := corsServer(t, mc)
	require.Equal(t, http.StatusOK, send(t, server, http.MethodPut, "/reused", keyOwner, nil, nil).Code)
	require.Equal(t, http.StatusOK, putCORS(t, server, "reused", keyOwner).Code)

	other := corsServer(t, mc)
	mc.onBucketDelete = func() {
		require.Equal(t, http.StatusOK, send(t, other, http.MethodPut, "/reused", keyOther, nil, nil).Code)
		require.Equal(t, http.StatusOK, putCORS(t, other, "reused", keyOther).Code)
	}
	require.Equal(t, http.StatusNoContent, send(t, server, http.MethodDelete, "/reused", keyOwner, nil, nil).Code)

	rr := send(t, other, http.MethodGet, "/reused?cors", keyOther, nil, nil)
	require.Equal(t, http.StatusOK, rr.Code, "body: %s", rr.Body.String())
	assert.Equal(t, corsDocAsReturned, strings.TrimSpace(rr.Body.String()))
}

// lateOwnerMeta runs onRead once, right after the CORS row named by key is
// read from the leader: a new owner who writes between the old owner's
// cleanup reading the row and deleting it.
type lateOwnerMeta struct {
	*fakeMeta

	key    string
	onRead func()
}

func (m *lateOwnerMeta) LeaderGet(ctx context.Context, key string) ([]byte, error) {
	row, err := m.fakeMeta.LeaderGet(ctx, key)
	if key == m.key && m.onRead != nil {
		hook := m.onRead
		m.onRead = nil
		hook()
	}
	return row, err
}

// The cleanup deletes only the row it read, so rules written after that read
// are kept even though the row it read belonged to the deleted bucket.
func TestDeleteBucketCleanupKeepsRulesWrittenAfterItsRead(t *testing.T) {
	mc := &lateOwnerMeta{fakeMeta: newFakeMeta(t), key: handlers.TableKey(model.TableBucketCORS, "reused")}
	server := corsServer(t, mc)
	require.Equal(t, http.StatusOK, send(t, server, http.MethodPut, "/reused", keyOwner, nil, nil).Code)
	require.Equal(t, http.StatusOK, putCORS(t, server, "reused", keyOwner).Code)

	other := corsServer(t, mc)
	mc.onRead = func() {
		require.Equal(t, http.StatusOK, send(t, other, http.MethodPut, "/reused", keyOther, nil, nil).Code)
		require.Equal(t, http.StatusOK, putCORS(t, other, "reused", keyOther).Code)
	}
	require.Equal(t, http.StatusNoContent, send(t, server, http.MethodDelete, "/reused", keyOwner, nil, nil).Code)
	require.Nil(t, mc.onRead, "the cleanup read the row")

	rr := send(t, other, http.MethodGet, "/reused?cors", keyOther, nil, nil)
	require.Equal(t, http.StatusOK, rr.Code, "body: %s", rr.Body.String())
	assert.Equal(t, corsDocAsReturned, strings.TrimSpace(rr.Body.String()))
}
