package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The scenario traces every body read back to the write that sent it, so the
// first line must survive the padding.
func TestMakeBodyParsesBack(t *testing.T) {
	body := makeBody(7, "w2/3/1", "abc", 4096)
	assert.GreaterOrEqual(t, len(body), 4096)

	doc, err := parseBody(body)
	require.NoError(t, err)
	assert.Equal(t, document{counter: 7, id: "w2/3/1"}, doc)

	_, err = parseBody([]byte("not a counter document\n"))
	require.Error(t, err)
}

// fakeGate serves one object and answers every conditional PUT with status.
type fakeGate struct {
	mu     sync.Mutex
	status int
	puts   []string
}

func (g *fakeGate) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	defer g.mu.Unlock()
	switch r.Method {
	case http.MethodGet:
		w.Header().Set("ETag", `"e1"`)
		_, _ = w.Write(makeBody(4, "seed", "-", 64))
	case http.MethodPut:
		body, _ := io.ReadAll(r.Body)
		g.puts = append(g.puts, r.Header.Get("If-Match")+" "+strings.SplitN(string(body), "\n", 2)[0])
		w.WriteHeader(g.status)
	}
}

func newWriter(endpoint string) *writer {
	return &writer{
		name: "w1", endpoint: endpoint, client: http.DefaultClient,
		t: target{bucket: "b", key: "k", region: "r"}, out: &out{}, size: 64, retries: 3,
	}
}

// A 409 reads again and retries, at most three times, and then the attempt
// stops on the conflict rather than looping.
func TestAttemptRetriesAConflictAtMostThreeTimes(t *testing.T) {
	g := &fakeGate{status: http.StatusConflict}
	srv := httptest.NewServer(g)
	defer srv.Close()

	result, tries := newWriter(srv.URL).attempt(t.Context(), 1)
	assert.Equal(t, "conflict", result)
	assert.Equal(t, 4, tries)
	require.Len(t, g.puts, 4)
	assert.Equal(t, `"e1" counter=5 body=w1/1/0 prev=e1`, g.puts[0])
	assert.Equal(t, `"e1" counter=5 body=w1/1/3 prev=e1`, g.puts[3])
}

// A 412 ends the attempt at once: the next attempt reads again.
func TestAttemptStopsOnAPreconditionFailure(t *testing.T) {
	g := &fakeGate{status: http.StatusPreconditionFailed}
	srv := httptest.NewServer(g)
	defer srv.Close()

	result, tries := newWriter(srv.URL).attempt(t.Context(), 2)
	assert.Equal(t, "precondition", result)
	assert.Equal(t, 1, tries)
	assert.Len(t, g.puts, 1)
}
