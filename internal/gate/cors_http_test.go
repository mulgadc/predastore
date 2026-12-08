package gate

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/mulgadc/predastore/internal/gate/model"
	"github.com/mulgadc/predastore/s3api"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const origin = "https://a.example.com"

// captureRulesDoc is the configuration the AWS capture put before its
// preflight and actual-request cases.
const captureRulesDoc = `<CORSConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` +
	`<CORSRule><ID>r1</ID><AllowedHeader>*</AllowedHeader><AllowedMethod>GET</AllowedMethod><AllowedMethod>PUT</AllowedMethod>` +
	`<AllowedMethod>HEAD</AllowedMethod><AllowedOrigin>https://a.example.com</AllowedOrigin><ExposeHeader>ETag</ExposeHeader>` +
	`<ExposeHeader>x-amz-request-id</ExposeHeader><MaxAgeSeconds>300</MaxAgeSeconds></CORSRule>` +
	`<CORSRule><AllowedMethod>GET</AllowedMethod><AllowedOrigin>*</AllowedOrigin></CORSRule>` +
	`<CORSRule><AllowedHeader>x-amz-*</AllowedHeader><AllowedMethod>DELETE</AllowedMethod><AllowedOrigin>https://*.wild.example</AllowedOrigin></CORSRule>` +
	`</CORSConfiguration>`

type captureRow struct {
	Case            string            `json:"case"`
	RequestHeaders  map[string]string `json:"request_headers"`
	Status          int               `json:"status"`
	ResponseHeaders map[string]string `json:"response_headers"`
	Body            string            `json:"body"`
}

func awsCapture(t *testing.T, name string) captureRow {
	t.Helper()
	raw, err := os.ReadFile("testdata/aws-cors-capture.json")
	require.NoError(t, err)
	var doc struct {
		Results []captureRow `json:"results"`
	}
	require.NoError(t, json.Unmarshal(raw, &doc))
	for _, row := range doc.Results {
		if row.Case == name {
			return row
		}
	}
	t.Fatalf("no capture row %q", name)
	return captureRow{}
}

func corsHeadersOf(h map[string]string) map[string]string {
	out := map[string]string{}
	for k, v := range h {
		if k = strings.ToLower(k); strings.HasPrefix(k, "access-control-") || k == "vary" {
			out[k] = v
		}
	}
	return out
}

func responseCORSHeaders(rr *httptest.ResponseRecorder) map[string]string {
	flat := map[string]string{}
	for k := range rr.Header() {
		flat[k] = rr.Header().Get(k)
	}
	return corsHeadersOf(flat)
}

// ruleOneHeaders are the headers AWS sent on an actual request that rule r1
// allowed, the same on success and on every refusal.
func ruleOneHeaders(t *testing.T) map[string]string {
	t.Helper()
	return corsHeadersOf(awsCapture(t, "actual get signed, origin rule 1").ResponseHeaders)
}

func configuredCORSServer(t *testing.T, mc MetaClient) *Server {
	t.Helper()
	server := corsServer(t, mc)
	body := []byte(captureRulesDoc)
	rr := send(t, server, http.MethodPut, "/owner-bucket?cors", keyOwner, body, md5Header(body))
	require.Equal(t, http.StatusOK, rr.Code, "body: %s", rr.Body.String())
	return server
}

func preflight(t *testing.T, server *Server, target string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	return send(t, server, http.MethodOptions, target, "", nil, headers)
}

// Each preflight the capture sent, against the same rules, gets the status,
// headers and error AWS answered.
func TestPreflightMatchesAWS(t *testing.T) {
	server := configuredCORSServer(t, nil)
	for _, tc := range []struct{ capture, target string }{
		{"preflight, rule 1 match", "/owner-bucket/obj.txt"},
		{"preflight, star rule", "/owner-bucket/obj.txt"},
		{"preflight, no match method", "/owner-bucket/obj.txt"},
		{"preflight, unsupported method PATCH", "/owner-bucket/obj.txt"},
		{"preflight, lowercase request method", "/owner-bucket/obj.txt"},
		{"preflight, wildcard origin, allowed header", "/owner-bucket/obj.txt"},
		{"preflight, wildcard origin, disallowed header", "/owner-bucket/obj.txt"},
		{"preflight, origin uppercase", "/owner-bucket/obj.txt"},
		{"preflight, no origin", "/owner-bucket/obj.txt"},
		{"preflight, no request method", "/owner-bucket/obj.txt"},
		{"preflight, bucket root", "/owner-bucket"},
		{"preflight, absent key", "/owner-bucket/nope.txt"},
	} {
		t.Run(tc.capture, func(t *testing.T) {
			row := awsCapture(t, tc.capture)

			rr := preflight(t, server, tc.target, row.RequestHeaders)

			require.Equal(t, row.Status, rr.Code, "body: %s", rr.Body.String())
			assert.Equal(t, corsHeadersOf(row.ResponseHeaders), responseCORSHeaders(rr))
			assertSameError(t, row.Body, rr.Body.String())
		})
	}
}

// assertSameError compares the elements of two S3 error bodies that do not
// vary between requests.
func assertSameError(t *testing.T, want, got string) {
	t.Helper()
	for _, element := range []string{"Code", "Message", "Method", "ResourceType"} {
		assert.Equal(t, xmlElement(want, element), xmlElement(got, element), element)
	}
}

func xmlElement(body, name string) string {
	_, rest, ok := strings.Cut(body, "<"+name+">")
	if !ok {
		return ""
	}
	value, _, _ := strings.Cut(rest, "</"+name+">")
	return strings.NewReplacer("&#39;", "'", "&#34;", `"`).Replace(value)
}

func TestPreflightWithNoRules(t *testing.T) {
	server := corsServer(t, nil)
	row := awsCapture(t, "preflight, no config")
	for _, target := range []string{"/owner-bucket/obj.txt", "/absent-bucket/obj.txt"} {
		rr := preflight(t, server, target, row.RequestHeaders)

		require.Equal(t, http.StatusForbidden, rr.Code, "%s: %s", target, rr.Body.String())
		assertSameError(t, row.Body, rr.Body.String())
		assert.Empty(t, responseCORSHeaders(rr))
	}
}

// A signed preflight is answered as an unsigned one: S3 does not authenticate
// OPTIONS, and neither does the gate.
func TestSignedPreflightIsAnsweredTheSame(t *testing.T) {
	server := configuredCORSServer(t, nil)
	row := awsCapture(t, "preflight, signed")

	rr := send(t, server, http.MethodOptions, "/owner-bucket/obj.txt", keyOther, nil, row.RequestHeaders)

	require.Equal(t, http.StatusOK, rr.Code, "body: %s", rr.Body.String())
	assert.Equal(t, corsHeadersOf(row.ResponseHeaders), responseCORSHeaders(rr))
}

// countingMeta counts reads of the bucket table.
type countingMeta struct {
	*fakeMeta

	bucketReads int
	err         error
}

func (c *countingMeta) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.HasPrefix(key, model.TableBuckets+"/") {
		c.bucketReads++
	}
	if c.err != nil {
		return nil, c.err
	}
	return c.fakeMeta.Get(ctx, key)
}

func (c *countingMeta) LeaderGet(ctx context.Context, key string) ([]byte, error) {
	return c.Get(ctx, key)
}

// A preflight reads the CORS rules and nothing else, so an unsigned caller
// cannot make the gate read bucket records.
func TestPreflightReadsNoBucketRecord(t *testing.T) {
	mc := &countingMeta{fakeMeta: newFakeMeta(t, model.BucketMetadata{Name: "owner-bucket", AccountID: acctOwner})}
	server := configuredCORSServer(t, mc)
	mc.bucketReads = 0

	for _, target := range []string{"/owner-bucket/obj.txt", "/absent-bucket/obj.txt", "/owner-bucket"} {
		preflight(t, server, target, map[string]string{"Origin": origin, "Access-Control-Request-Method": "GET"})
	}

	assert.Zero(t, mc.bucketReads)
}

func TestPreflightWhenTheRulesCannotBeRead(t *testing.T) {
	mc := &countingMeta{fakeMeta: newFakeMeta(t), err: errors.New("replica unreachable")}
	server := corsServer(t, mc)

	rr := preflight(t, server, "/owner-bucket/obj.txt", map[string]string{"Origin": origin, "Access-Control-Request-Method": "GET"})

	assert.Equal(t, http.StatusServiceUnavailable, rr.Code, "body: %s", rr.Body.String())
}

func TestPreflightIsNotAnS3Operation(t *testing.T) {
	for _, route := range s3api.Routes() {
		assert.NotEqual(t, http.MethodOptions, route.Method, route.ID)
	}

	rr := send(t, corsServer(t, nil), http.MethodOptions, "/", "", nil, map[string]string{"Origin": origin})
	assert.Equal(t, http.StatusMethodNotAllowed, rr.Code)
}

// presigned builds a query-signed request, as a browser sends one.
func presigned(t *testing.T, method, target, accessKey string, signedAt time.Time, expires time.Duration, headers map[string]string) *http.Request {
	t.Helper()
	req := httptest.NewRequest(method, target, nil)
	q := req.URL.Query()
	q.Set("X-Amz-Expires", strconv.Itoa(int(expires.Seconds())))
	req.URL.RawQuery = q.Encode()
	signer := v4.NewSigner(func(o *v4.SignerOptions) { o.DisableURIPathEscaping = true })
	signedURL, _, err := signer.PresignHTTP(context.Background(),
		aws.Credentials{AccessKeyID: accessKey, SecretAccessKey: secret},
		req, "UNSIGNED-PAYLOAD", "s3", "ap-southeast-2", signedAt)
	require.NoError(t, err)

	out := httptest.NewRequest(method, signedURL, nil)
	for k, v := range headers {
		out.Header.Set(k, v)
	}
	return out
}

func serve(server *Server, req *http.Request) *httptest.ResponseRecorder {
	rr := httptest.NewRecorder()
	server.ServeHTTP(rr, req)
	return rr
}

// Every answer to a request whose Origin a rule allows carries the headers,
// whoever sent it and however it ended, as the capture shows AWS does.
func TestActualResponsesCarryCORSHeaders(t *testing.T) {
	server := configuredCORSServer(t, nil)
	withOrigin := map[string]string{"Origin": origin}
	want := ruleOneHeaders(t)

	for _, tc := range []struct {
		name   string
		req    func(t *testing.T) *http.Request
		status int
		code   string
	}{
		{"signed listing", func(t *testing.T) *http.Request {
			return signedWith(t, http.MethodGet, "/owner-bucket?list-type=2", keyOwner, withOrigin)
		}, http.StatusOK, ""},
		{"signed GET of an absent key", func(t *testing.T) *http.Request {
			return signedWith(t, http.MethodGet, "/owner-bucket/nope.txt", keyOwner, withOrigin)
		}, http.StatusNotFound, "NoSuchKey"},
		{"presigned GET of an absent key", func(t *testing.T) *http.Request {
			return presigned(t, http.MethodGet, "/owner-bucket/nope.txt", keyOwner, time.Now().UTC(), time.Hour, withOrigin)
		}, http.StatusNotFound, "NoSuchKey"},
		{"signed HEAD of an absent key", func(t *testing.T) *http.Request {
			return signedWith(t, http.MethodHead, "/owner-bucket/nope.txt", keyOwner, withOrigin)
		}, http.StatusNotFound, ""},
		{"IAM refusal", func(t *testing.T) *http.Request {
			return signedWith(t, http.MethodGet, "/owner-bucket/nope.txt", keyCORSReadOnly, withOrigin)
		}, http.StatusForbidden, "AccessDenied"},
		{"cross-account refusal", func(t *testing.T) *http.Request {
			return signedWith(t, http.MethodGet, "/owner-bucket/nope.txt", keyOther, withOrigin)
		}, http.StatusForbidden, "AccessDenied"},
		{"unsigned", func(t *testing.T) *http.Request {
			req := httptest.NewRequest(http.MethodGet, "/owner-bucket/obj.txt", nil)
			req.Header.Set("Origin", origin)
			return req
		}, http.StatusForbidden, "AccessDenied"},
		{"bad signature", func(t *testing.T) *http.Request {
			req := signedWith(t, http.MethodGet, "/owner-bucket/obj.txt", keyOwner, withOrigin)
			req.Header.Set("Authorization", req.Header.Get("Authorization")[:len(req.Header.Get("Authorization"))-4]+"0000")
			return req
		}, http.StatusForbidden, "SignatureDoesNotMatch"},
		{"expired presigned URL", func(t *testing.T) *http.Request {
			return presigned(t, http.MethodGet, "/owner-bucket/obj.txt", keyOwner, time.Now().UTC().Add(-2*time.Hour), time.Hour, withOrigin)
		}, http.StatusForbidden, "AccessDenied"},
		{"skewed clock", func(t *testing.T) *http.Request {
			req := httptest.NewRequest(http.MethodGet, "/owner-bucket/obj.txt", nil)
			req.Header.Set("Origin", origin)
			signTestReq(t, req, nil, keyOwner, secret, "ap-southeast-2", "s3", withSignTime(time.Now().UTC().Add(-30*time.Minute)))
			return req
		}, http.StatusForbidden, "RequestTimeTooSkewed"},
		{"unknown access key", func(t *testing.T) *http.Request {
			return signedWith(t, http.MethodGet, "/owner-bucket/obj.txt", "AKIAUNKNOWN", withOrigin)
		}, http.StatusForbidden, "InvalidAccessKeyId"},
		// This gate has no blob nodes to store an object on, so the presigned
		// PUT is one IAM refuses; e2e covers one that stores.
		{"presigned PUT refused by IAM", func(t *testing.T) *http.Request {
			return presigned(t, http.MethodPut, "/owner-bucket/p.txt", keyCORSReadOnly, time.Now().UTC(), time.Hour, withOrigin)
		}, http.StatusForbidden, "AccessDenied"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rr := serve(server, tc.req(t))

			require.Equal(t, tc.status, rr.Code, "body: %s", rr.Body.String())
			if tc.code != "" {
				assert.Contains(t, rr.Body.String(), "<Code>"+tc.code+"</Code>")
			}
			assert.Equal(t, want, responseCORSHeaders(rr))
		})
	}
}

func signedWith(t *testing.T, method, target, accessKey string, headers map[string]string) *http.Request {
	t.Helper()
	req := httptest.NewRequest(method, target, nil)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	signTestReq(t, req, nil, accessKey, secret, "ap-southeast-2", "s3")
	return req
}

// The capture's other actual requests: the "*" rule, an origin no rule allows
// for the method, and no Origin at all.
func TestActualResponseHeadersMatchAWS(t *testing.T) {
	server := configuredCORSServer(t, nil)
	for _, tc := range []struct {
		capture, method, target string
	}{
		{"actual get signed, origin star rule", http.MethodGet, "/owner-bucket/nope.txt"},
		{"actual get signed, origin wildcard rule (DELETE only)", http.MethodGet, "/owner-bucket/nope.txt"},
		{"actual delete signed, origin wildcard rule", http.MethodDelete, "/owner-bucket/w.txt"},
		{"actual put signed, origin no rule", http.MethodPut, "/owner-bucket?tagging"},
		{"actual get signed, no origin", http.MethodGet, "/owner-bucket/nope.txt"},
		{"actual get cors signed, origin rule 1", http.MethodGet, "/owner-bucket?cors"},
	} {
		t.Run(tc.capture, func(t *testing.T) {
			row := awsCapture(t, tc.capture)
			headers := map[string]string{}
			if o, ok := row.RequestHeaders["Origin"]; ok {
				headers["Origin"] = o
			}

			rr := serve(server, signedWith(t, tc.method, tc.target, keyOwner, headers))

			assert.Equal(t, corsHeadersOf(row.ResponseHeaders), responseCORSHeaders(rr), "body: %s", rr.Body.String())
		})
	}
}

// Rules cached for a bucket that has since been deleted and re-created by
// another account are not applied to the new bucket, inside the TTL too.
func TestCachedRulesOfARecreatedBucketAreNotApplied(t *testing.T) {
	mc := newFakeMeta(t)
	gateA := corsServer(t, mc)
	gateB := corsServer(t, mc)
	require.Equal(t, http.StatusOK, send(t, gateA, http.MethodPut, "/reused", keyOwner, nil, nil).Code)
	body := []byte(captureRulesDoc)
	require.Equal(t, http.StatusOK, send(t, gateB, http.MethodPut, "/reused?cors", keyOwner, body, md5Header(body)).Code)

	require.Equal(t, http.StatusNoContent, send(t, gateA, http.MethodDelete, "/reused", keyOwner, nil, nil).Code)
	require.Equal(t, http.StatusOK, send(t, gateA, http.MethodPut, "/reused", keyOther, nil, nil).Code)
	// Gate B still holds the old owner's rules in its cache.
	rr := send(t, gateB, http.MethodGet, "/reused?list-type=2", keyOther, nil, map[string]string{"Origin": origin})
	require.Equal(t, http.StatusOK, rr.Code, "body: %s", rr.Body.String())
	assert.Empty(t, responseCORSHeaders(rr))

	rr = send(t, gateB, http.MethodGet, "/reused?cors", keyOther, nil, nil)
	assert.Equal(t, http.StatusNotFound, rr.Code, "body: %s", rr.Body.String())
}

// A request that names a bucket with no rule for its origin is untouched:
// no headers and no Vary, which is what the console's same-origin proxy sees.
func TestUnmatchedOriginGetsNoHeaders(t *testing.T) {
	server := configuredCORSServer(t, nil)

	rr := serve(server, signedWith(t, http.MethodDelete, "/owner-bucket/nope.txt", keyOwner, map[string]string{"Origin": "https://console.example"}))

	assert.Empty(t, responseCORSHeaders(rr))
	assert.Empty(t, rr.Header().Values("Vary"))
}

// A browser reads a successful transfer only when its response carries the
// headers, so a GET and PUT that store and return bytes get them too.
func TestSuccessfulTransfersCarryCORSHeaders(t *testing.T) {
	g := newBlobGate(t)
	doc := []byte(captureRulesDoc)
	require.Equal(t, http.StatusOK, g.do(keyOwner, http.MethodPut, "/owner-bucket?cors", doc,
		http.Header{"Content-Md5": {contentMD5(doc)}}).Code)
	body := []byte("hello from a browser")
	want := ruleOneHeaders(t)

	signedPut := func(t *testing.T, key, from string) *http.Request {
		req := httptest.NewRequest(http.MethodPut, "/owner-bucket/"+key, bytes.NewReader(body))
		req.Header.Set("Origin", from)
		signTestReq(t, req, body, keyOwner, secret, "ap-southeast-2", "s3")
		return req
	}
	presignedPut := func(t *testing.T, key, from string) *http.Request {
		req := presigned(t, http.MethodPut, "/owner-bucket/"+key, keyOwner, time.Now().UTC(), time.Hour, map[string]string{"Origin": from})
		req.Body, req.ContentLength = io.NopCloser(bytes.NewReader(body)), int64(len(body))
		return req
	}
	signedGet := func(t *testing.T, key, from string) *http.Request {
		return signedWith(t, http.MethodGet, "/owner-bucket/"+key, keyOwner, map[string]string{"Origin": from})
	}
	presignedGet := func(t *testing.T, key, from string) *http.Request {
		return presigned(t, http.MethodGet, "/owner-bucket/"+key, keyOwner, time.Now().UTC(), time.Hour, map[string]string{"Origin": from})
	}

	for _, tc := range []struct {
		name string
		put  func(*testing.T, string, string) *http.Request
		get  func(*testing.T, string, string) *http.Request
	}{
		{"signed", signedPut, signedGet},
		{"presigned", presignedPut, presignedGet},
	} {
		for _, from := range []string{origin, "https://other.example"} {
			t.Run(tc.name+" from "+from, func(t *testing.T) {
				key := tc.name + "-" + strconv.Itoa(len(from))

				rr := serve(g.server, tc.put(t, key, from))
				require.Equal(t, http.StatusOK, rr.Code, "body: %s", rr.Body.String())
				if from == origin {
					assert.Equal(t, want, responseCORSHeaders(rr), "PUT")
				} else {
					// Only the "*" rule allows this origin, and only for GET.
					assert.Empty(t, responseCORSHeaders(rr), "PUT")
				}

				rr = serve(g.server, tc.get(t, key, from))
				require.Equal(t, http.StatusOK, rr.Code, "body: %s", rr.Body.String())
				assert.Equal(t, body, rr.Body.Bytes())
				if from == origin {
					assert.Equal(t, want, responseCORSHeaders(rr), "GET")
				} else {
					assert.Equal(t, "*", rr.Header().Get("Access-Control-Allow-Origin"), "GET")
				}
			})
		}
	}
}
