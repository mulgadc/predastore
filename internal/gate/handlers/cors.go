package handlers

import (
	"encoding/xml"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
)

// s3Namespace is the namespace S3 declares on the documents it returns.
const s3Namespace = "http://s3.amazonaws.com/doc/2006-03-01/"

// S3 limits on a CORS configuration, with the messages S3 answers when one is
// exceeded.
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutBucketCors.html
const (
	maxCORSRules  = 100
	maxCORSRuleID = 255
)

// corsVary is the Vary S3 sends with every response that carries CORS headers:
// the answer depends on all three request headers, so a cache must key on them.
const corsVary = "Origin, Access-Control-Request-Headers, Access-Control-Request-Method"

// corsMethods are the only methods a rule may allow. S3 compares them exactly,
// so "get" is refused rather than read as GET.
var corsMethods = map[string]bool{
	http.MethodGet: true, http.MethodPut: true, http.MethodPost: true,
	http.MethodDelete: true, http.MethodHead: true,
}

// corsConfiguration is the PutBucketCors and GetBucketCors document.
type corsConfiguration struct {
	XMLName xml.Name   `xml:"CORSConfiguration"`
	Xmlns   string     `xml:"xmlns,attr,omitempty"`
	Rules   []corsRule `xml:"CORSRule"`
}

// corsRule is one rule, in the element order S3 returns. The same type is
// stored, so the stored and returned forms cannot drift.
type corsRule struct {
	ID             string   `json:"id,omitempty"             xml:"ID,omitempty"`
	AllowedOrigins []string `json:"allowedOrigins"           xml:"AllowedOrigin"`
	AllowedMethods []string `json:"allowedMethods"           xml:"AllowedMethod"`
	MaxAgeSeconds  *int     `json:"maxAgeSeconds,omitempty"  xml:"MaxAgeSeconds,omitempty"`
	ExposeHeaders  []string `json:"exposeHeaders,omitempty"  xml:"ExposeHeader"`
	AllowedHeaders []string `json:"allowedHeaders,omitempty" xml:"AllowedHeader"`
}

// corsConfigError is a refused configuration: the S3 code and message.
type corsConfigError struct {
	code    string
	message string
}

func (e *corsConfigError) Error() string { return e.code + ": " + e.message }

var errCORSMalformedXML = &corsConfigError{"MalformedXML",
	"The XML you provided was not well-formed or did not validate against our published schema"}

func corsInvalid(message string) *corsConfigError {
	return &corsConfigError{"InvalidRequest", message}
}

// parseCORSConfiguration decodes and validates a PutBucketCors body, with the
// codes and messages S3 answers. The rules keep the client's order, because
// the first rule that matches a request is the one applied.
func parseCORSConfiguration(body []byte) ([]corsRule, *corsConfigError) {
	var doc corsConfiguration
	if err := xml.Unmarshal(body, &doc); err != nil {
		return nil, errCORSMalformedXML
	}
	if len(doc.Rules) == 0 {
		return nil, errCORSMalformedXML
	}
	if len(doc.Rules) > maxCORSRules {
		return nil, corsInvalid(fmt.Sprintf(
			"The number of CORS rules should not exceed allowed limit of %d rules.", maxCORSRules))
	}
	for _, rule := range doc.Rules {
		if len(rule.AllowedMethods) == 0 || len(rule.AllowedOrigins) == 0 {
			return nil, errCORSMalformedXML
		}
		if len(rule.ID) > maxCORSRuleID {
			return nil, corsInvalid(fmt.Sprintf(
				"CORS rule ID exceeds the maximum length of %d characters.", maxCORSRuleID))
		}
		for _, method := range rule.AllowedMethods {
			if !corsMethods[method] {
				return nil, corsInvalid("Found unsupported HTTP method in CORS config. Unsupported method is " + method)
			}
		}
		for _, origin := range rule.AllowedOrigins {
			if strings.Count(origin, "*") > 1 {
				return nil, corsInvalid(`AllowedOrigin "` + origin + `" can not have more than one wildcard.`)
			}
		}
		for _, header := range rule.AllowedHeaders {
			if strings.Count(header, "*") > 1 {
				return nil, corsInvalid(`AllowedHeader "` + header + `" can not have more than one wildcard.`)
			}
		}
	}
	return doc.Rules, nil
}

// corsMatch is the rule a request matched, and whether it matched through an
// AllowedOrigin of "*", which S3 answers with "*" and no credentials.
type corsMatch struct {
	rule      *corsRule
	anyOrigin bool
}

// matchRule returns the first rule that allows the origin, the method and
// every requested header. Origins compare case-sensitively and headers
// case-insensitively, as S3 does.
func matchRule(rules []corsRule, origin, method string, requestHeaders []string) (corsMatch, bool) {
	for i := range rules {
		rule := &rules[i]
		pattern, ok := matchingOrigin(rule.AllowedOrigins, origin)
		if !ok || !slices.Contains(rule.AllowedMethods, method) || !headersAllowed(rule.AllowedHeaders, requestHeaders) {
			continue
		}
		return corsMatch{rule: rule, anyOrigin: pattern == "*"}, true
	}
	return corsMatch{}, false
}

func matchingOrigin(patterns []string, origin string) (string, bool) {
	for _, pattern := range patterns {
		if wildcardMatch(pattern, origin) {
			return pattern, true
		}
	}
	return "", false
}

func headersAllowed(patterns, requested []string) bool {
	for _, header := range requested {
		allowed := false
		for _, pattern := range patterns {
			if wildcardMatch(strings.ToLower(pattern), header) {
				allowed = true
				break
			}
		}
		if !allowed {
			return false
		}
	}
	return true
}

// wildcardMatch matches s against a pattern holding at most one "*", which
// stands for any run of characters, including none.
func wildcardMatch(pattern, s string) bool {
	prefix, suffix, wild := strings.Cut(pattern, "*")
	if !wild {
		return pattern == s
	}
	return len(s) >= len(prefix)+len(suffix) && strings.HasPrefix(s, prefix) && strings.HasSuffix(s, suffix)
}

// corsRequestHeaders splits Access-Control-Request-Headers into the lower-case
// names a rule is matched against and S3 echoes back.
func corsRequestHeaders(h http.Header) []string {
	var names []string
	for _, line := range h.Values("Access-Control-Request-Headers") {
		for name := range strings.SplitSeq(line, ",") {
			if name = strings.ToLower(strings.TrimSpace(name)); name != "" {
				names = append(names, name)
			}
		}
	}
	return names
}

// setCORSHeaders writes the headers S3 sends for a matched rule. A preflight
// also lists the headers it asked for; an actual request does not.
func setCORSHeaders(h http.Header, m corsMatch, origin string, requestHeaders []string, preflight bool) {
	if m.anyOrigin {
		h.Set("Access-Control-Allow-Origin", "*")
	} else {
		h.Set("Access-Control-Allow-Origin", origin)
		h.Set("Access-Control-Allow-Credentials", "true")
	}
	h.Set("Access-Control-Allow-Methods", strings.Join(m.rule.AllowedMethods, ", "))
	if preflight && len(requestHeaders) > 0 {
		h.Set("Access-Control-Allow-Headers", strings.Join(requestHeaders, ", "))
	}
	if len(m.rule.ExposeHeaders) > 0 {
		h.Set("Access-Control-Expose-Headers", strings.Join(m.rule.ExposeHeaders, ", "))
	}
	if m.rule.MaxAgeSeconds != nil {
		h.Set("Access-Control-Max-Age", strconv.Itoa(*m.rule.MaxAgeSeconds))
	}
	h.Set("Vary", corsVary)
}
