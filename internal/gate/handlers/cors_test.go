package handlers

import (
	"encoding/json"
	"encoding/xml"
	"net/http"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// awsCaptureRow is one request and answer recorded against AWS S3.
type awsCaptureRow struct {
	Case            string            `json:"case"`
	Method          string            `json:"method"`
	Path            string            `json:"path"`
	RequestHeaders  map[string]string `json:"request_headers"`
	Status          int               `json:"status"`
	ResponseHeaders map[string]string `json:"response_headers"`
	Body            string            `json:"body"`
}

func loadAWSCORSCapture(t *testing.T) map[string]awsCaptureRow {
	t.Helper()
	raw, err := os.ReadFile("../testdata/aws-cors-capture.json")
	require.NoError(t, err)
	var doc struct {
		Results []awsCaptureRow `json:"results"`
	}
	require.NoError(t, json.Unmarshal(raw, &doc))
	rows := make(map[string]awsCaptureRow, len(doc.Results))
	for _, row := range doc.Results {
		rows[row.Case] = row
	}
	return rows
}

var captureElement = regexp.MustCompile(`<(Code|Message)>([^<]*)</`)

// captureError returns the Code and Message of a recorded error body.
func captureError(t *testing.T, row awsCaptureRow) (code, message string) {
	t.Helper()
	for _, m := range captureElement.FindAllStringSubmatch(row.Body, -1) {
		switch m[1] {
		case "Code":
			code = m[2]
		case "Message":
			message = m[2]
		}
	}
	require.NotEmpty(t, code, "capture row %q has no error code", row.Case)
	return code, message
}

// captureCORSHeaders returns the CORS headers of a recorded answer.
func captureCORSHeaders(row awsCaptureRow) map[string]string {
	out := map[string]string{}
	for k, v := range row.ResponseHeaders {
		if strings.HasPrefix(k, "access-control-") || k == "vary" {
			out[k] = v
		}
	}
	return out
}

func lowerCORSHeaders(h http.Header) map[string]string {
	out := map[string]string{}
	for k := range h {
		out[strings.ToLower(k)] = h.Get(k)
	}
	return out
}

const originA = "https://a.example.com"

func intPtr(n int) *int { return &n }

func corsBody(t *testing.T, rules ...corsRule) []byte {
	t.Helper()
	body, err := xml.Marshal(corsConfiguration{Xmlns: s3Namespace, Rules: rules})
	require.NoError(t, err)
	return body
}

// captureRules is the configuration the capture put before its preflight and
// actual-request cases.
var captureRules = []corsRule{
	{ID: "r1", AllowedOrigins: []string{originA}, AllowedMethods: []string{"GET", "PUT", "HEAD"},
		AllowedHeaders: []string{"*"}, ExposeHeaders: []string{"ETag", "x-amz-request-id"}, MaxAgeSeconds: intPtr(300)},
	{AllowedOrigins: []string{"*"}, AllowedMethods: []string{"GET"}},
	{AllowedOrigins: []string{"https://*.wild.example"}, AllowedMethods: []string{"DELETE"}, AllowedHeaders: []string{"x-amz-*"}},
}

// Every refusal answers the code and message AWS answered for the same body.
func TestParseCORSConfigurationMatchesAWS(t *testing.T) {
	capture := loadAWSCORSCapture(t)
	one := func(r corsRule) []corsRule { return []corsRule{r} }
	many := make([]corsRule, 101)
	for i := range many {
		many[i] = corsRule{AllowedOrigins: []string{originA}, AllowedMethods: []string{"GET"}}
	}

	for _, tc := range []struct {
		capture string
		body    []byte
	}{
		{"put cors, lowercase method", corsBody(t, one(corsRule{AllowedOrigins: []string{originA}, AllowedMethods: []string{"get"}})...)},
		{"put cors, PATCH method", corsBody(t, one(corsRule{AllowedOrigins: []string{originA}, AllowedMethods: []string{"PATCH"}})...)},
		{"put cors, two wildcards in origin", corsBody(t, one(corsRule{AllowedOrigins: []string{"https://*.x.*"}, AllowedMethods: []string{"GET"}})...)},
		{"put cors, two wildcards in header", corsBody(t, one(corsRule{AllowedOrigins: []string{originA}, AllowedMethods: []string{"GET"}, AllowedHeaders: []string{"x-*-*"}})...)},
		{"put cors, no rules", corsBody(t)},
		{"put cors, no method", corsBody(t, one(corsRule{AllowedOrigins: []string{originA}})...)},
		{"put cors, no origin", corsBody(t, one(corsRule{AllowedMethods: []string{"GET"}})...)},
		{"put cors, 101 rules", corsBody(t, many...)},
		{"put cors, ID 256 chars", corsBody(t, one(corsRule{ID: strings.Repeat("i", 256), AllowedOrigins: []string{originA}, AllowedMethods: []string{"GET"}})...)},
		{"put cors, not xml", []byte("not xml")},
	} {
		t.Run(tc.capture, func(t *testing.T) {
			wantCode, wantMessage := captureError(t, capture[tc.capture])

			_, err := parseCORSConfiguration(tc.body)

			require.NotNil(t, err)
			assert.Equal(t, wantCode, err.code)
			assert.Equal(t, wantMessage, err.message)
		})
	}
}

func TestParseCORSConfigurationKeepsRulesAsSent(t *testing.T) {
	rules, err := parseCORSConfiguration(corsBody(t, captureRules...))
	require.Nil(t, err)
	assert.Equal(t, captureRules, rules)

	// AWS accepts a negative MaxAgeSeconds and a rule ID of exactly 255.
	rules, err = parseCORSConfiguration(corsBody(t, corsRule{ID: strings.Repeat("i", 255),
		AllowedOrigins: []string{originA}, AllowedMethods: []string{"GET"}, MaxAgeSeconds: intPtr(-1)}))
	require.Nil(t, err)
	assert.Equal(t, -1, *rules[0].MaxAgeSeconds)
}

// A document without the S3 namespace is the same document: clients differ in
// whether they send it.
func TestParseCORSConfigurationAcceptsNoNamespace(t *testing.T) {
	rules, err := parseCORSConfiguration([]byte(
		`<CORSConfiguration><CORSRule><AllowedMethod>GET</AllowedMethod><AllowedOrigin>*</AllowedOrigin></CORSRule></CORSConfiguration>`))
	require.Nil(t, err)
	assert.Equal(t, []string{"*"}, rules[0].AllowedOrigins)
}

// The capture's preflight and actual requests, replayed against the rules it
// put: a match must produce exactly the headers AWS sent, and a refusal none.
func TestCORSHeadersMatchAWS(t *testing.T) {
	capture := loadAWSCORSCapture(t)
	for _, name := range []string{
		"preflight, rule 1 match",
		"preflight, star rule",
		"preflight, no match method",
		"preflight, unsupported method PATCH",
		"preflight, wildcard origin, allowed header",
		"preflight, wildcard origin, disallowed header",
		"preflight, origin uppercase",
		"preflight, no request method",
		"preflight, bucket root",
		"preflight, absent key",
		"preflight, signed",
		"actual get signed, origin rule 1",
		"actual get signed, origin star rule",
		"actual head signed, origin rule 1",
		"actual put signed, origin no rule",
		"actual put presigned, origin rule 1",
		"actual get presigned, origin rule 1",
		"actual get absent key signed, origin rule 1",
		"actual get unsigned private, origin rule 1",
		"actual get bad presign, origin rule 1",
		"actual get signed, origin wildcard rule (DELETE only)",
		"actual delete signed, origin wildcard rule",
		"actual list signed, origin rule 1",
		"actual get cors signed, origin rule 1",
	} {
		t.Run(name, func(t *testing.T) {
			row, ok := capture[name]
			require.True(t, ok)
			origin := row.RequestHeaders["Origin"]
			require.NotEmpty(t, origin)

			preflight := row.Method == http.MethodOptions
			method, requested := row.Method, []string(nil)
			if preflight {
				method = row.RequestHeaders["Access-Control-Request-Method"]
				req := http.Header{}
				if v, ok := row.RequestHeaders["Access-Control-Request-Headers"]; ok {
					req.Set("Access-Control-Request-Headers", v)
				}
				requested = corsRequestHeaders(req)
			}

			got := http.Header{}
			if m, ok := matchRule(captureRules, origin, method, requested); ok {
				setCORSHeaders(got, m, origin, requested, preflight)
			}

			assert.Equal(t, captureCORSHeaders(row), lowerCORSHeaders(got))
		})
	}
}

// The origin patterns the ceph s3-tests configure, and the cases that tell a
// one-wildcard match from a prefix or suffix test alone.
func TestWildcardMatch(t *testing.T) {
	for _, tc := range []struct {
		pattern, s string
		want       bool
	}{
		{"*", "", true},
		{"*", "https://anything", true},
		{"*suffix", "foo.suffix", true},
		{"*suffix", "suffix", true},
		{"*suffix", "suffix.foo", false},
		{"start*end", "start-mid-end", true},
		{"start*end", "startend", true},
		{"start*end", "startend-x", false},
		{"ab*ba", "aba", false},
		{"prefix*", "prefix.x", true},
		{"prefix*", "pre", false},
		{"https://a.example.com", "https://a.example.com", true},
		{"https://a.example.com", "HTTPS://A.EXAMPLE.COM", false},
	} {
		assert.Equal(t, tc.want, wildcardMatch(tc.pattern, tc.s), "%q against %q", tc.s, tc.pattern)
	}
}

// The first rule that allows the request wins, even when a later one would
// allow more.
func TestMatchRuleTakesTheFirstMatch(t *testing.T) {
	rules := []corsRule{
		{ID: "first", AllowedOrigins: []string{"*"}, AllowedMethods: []string{"GET"}},
		{ID: "second", AllowedOrigins: []string{originA}, AllowedMethods: []string{"GET"}},
	}
	m, ok := matchRule(rules, originA, "GET", nil)
	require.True(t, ok)
	assert.Equal(t, "first", m.rule.ID)
	assert.True(t, m.anyOrigin)
}

func TestCORSRequestHeadersSplitsAndLowers(t *testing.T) {
	h := http.Header{}
	h.Add("Access-Control-Request-Headers", "Content-Type, X-Amz-Date,authorization")
	h.Add("Access-Control-Request-Headers", " ,X-Amz-Meta-A")
	assert.Equal(t, []string{"content-type", "x-amz-date", "authorization", "x-amz-meta-a"}, corsRequestHeaders(h))
}
