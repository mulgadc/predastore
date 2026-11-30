// Command racedput writes one key from several clients at once and reports
// what each was told, so a caller can then read the key back and hold the
// cluster to the answer it gave.
//
// The AWS CLI cannot express this. Each invocation spends the better part of a
// second starting Python, and that jitter is orders of magnitude wider than the
// window being tested, so "concurrent" CLI writers arrive at the gate one after
// another and race nothing. Here the requests are built and signed up front and
// released together on a barrier, which is what puts them inside the gate at
// the same time.
//
//	go run ./scripts/bench/racedput -endpoints https://10.11.12.1:18443,... \
//	    -bucket b -key k -bodies g1.json,g2.json,g3.json \
//	    -access-key id -secret-key secret
//
// -header adds a request header to every writer, such as "If-None-Match: *",
// and may be repeated. -pace spreads each body evenly over that duration, so
// a fault can land while the writes are still sending. A paced writer prints a
// "sent" line as soon as its last byte is handed to the request.
//
// It prints one key=value line per writer naming the body it sent, the status
// and unquoted ETag it got, and when its request started and ended in Unix
// milliseconds, then a summary line. Exit 0 whenever every writer reached a
// verdict: which verdicts are correct is the caller's assertion, not this
// tool's. Exit 2 is being unable to run the probe at all.
package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
)

const unsignedPayload = "UNSIGNED-PAYLOAD"

// writer is one client in the race: which body it sends, where it sends it,
// and what it was told.
type writer struct {
	name     string
	endpoint string
	body     []byte

	status int
	etag   string
	err    error
	start  time.Time
	end    time.Time
}

// headerFlags collects repeated -header values.
type headerFlags []string

func (h *headerFlags) String() string { return strings.Join(*h, ", ") }

func (h *headerFlags) Set(v string) error {
	name, value, ok := strings.Cut(v, ":")
	if !ok || strings.TrimSpace(name) == "" {
		return fmt.Errorf("header %q is not Name: value", v)
	}
	*h = append(*h, strings.TrimSpace(name)+":"+strings.TrimSpace(value))
	return nil
}

// pacedChunks is how many pieces a paced body is sent in.
const pacedChunks = 32

// pacedReader hands its body out in equal chunks, one each interval.
type pacedReader struct {
	body     []byte
	chunk    int
	interval time.Duration
	next     time.Time
	// sent runs once, when the last byte is handed out.
	sent func()
}

func newPacedReader(body []byte, pace time.Duration, sent func()) *pacedReader {
	return &pacedReader{
		body:     body,
		chunk:    max(1, (len(body)+pacedChunks-1)/pacedChunks),
		interval: pace / pacedChunks,
		sent:     sent,
	}
}

func (r *pacedReader) Read(p []byte) (int, error) {
	if len(r.body) == 0 {
		return 0, io.EOF
	}
	if r.next.IsZero() {
		r.next = time.Now()
	}
	if wait := time.Until(r.next); wait > 0 {
		time.Sleep(wait)
	}
	n := copy(p[:min(len(p), r.chunk)], r.body)
	r.body = r.body[n:]
	r.next = r.next.Add(r.interval)
	if len(r.body) == 0 && r.sent != nil {
		r.sent()
		r.sent = nil
	}
	return n, nil
}

func main() {
	endpoints := flag.String("endpoints", "", "comma-separated gate endpoints; writers are spread across them")
	bucket := flag.String("bucket", "", "bucket name")
	key := flag.String("key", "", "object key every writer writes")
	bodies := flag.String("bodies", "", "comma-separated files, one per writer")
	region := flag.String("region", "ap-southeast-2", "signing region")
	accessKey := flag.String("access-key", "", "access key id")
	secretKey := flag.String("secret-key", "", "secret access key")
	timeout := flag.Duration("timeout", 120*time.Second, "per-writer request timeout")
	pace := flag.Duration("pace", 0, "spread each body over this duration (0 sends it at once)")
	var headers headerFlags
	flag.Var(&headers, "header", "request header for every writer, as \"Name: value\" (repeatable)")
	flag.Parse()

	if *endpoints == "" || *bucket == "" || *key == "" || *bodies == "" || *accessKey == "" || *secretKey == "" {
		fmt.Fprintln(os.Stderr, "usage: racedput -endpoints <url,...> -bucket <b> -key <k> -bodies <f,...> -access-key <id> -secret-key <secret>")
		os.Exit(2)
	}

	hosts := strings.Split(*endpoints, ",")
	files := strings.Split(*bodies, ",")
	writers := make([]*writer, 0, len(files))
	for i, f := range files {
		content, err := os.ReadFile(f)
		if err != nil {
			fmt.Fprintf(os.Stderr, "read body %s: %v\n", f, err)
			os.Exit(2)
		}
		writers = append(writers, &writer{
			name:     strings.TrimSuffix(filepath.Base(f), filepath.Ext(f)),
			endpoint: hosts[i%len(hosts)],
			body:     content,
		})
	}

	// One transport per writer. A shared one would pool connections and could
	// serialise two writers onto one, which is the opposite of the point.
	newClient := func() *http.Client {
		return &http.Client{
			Timeout: *timeout,
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{
					InsecureSkipVerify: true, //nolint:gosec // G402: local harness against a development CA.
					NextProtos:         []string{"http/1.1"},
				},
			},
		}
	}

	creds := aws.Credentials{AccessKeyID: *accessKey, SecretAccessKey: *secretKey}

	// Signed before the barrier, because signing is milliseconds of work and
	// doing it after the release would stagger exactly what is being aligned.
	reqs := make([]*http.Request, len(writers))
	for i, w := range writers {
		url := fmt.Sprintf("%s/%s/%s", w.endpoint, *bucket, *key)
		var body io.Reader = bytes.NewReader(w.body)
		if *pace > 0 {
			name := w.name
			body = newPacedReader(w.body, *pace, func() {
				fmt.Printf("sent writer=%s sent_ms=%d\n", name, time.Now().UnixMilli())
			})
		}
		req, err := http.NewRequestWithContext(context.Background(), http.MethodPut, url, body)
		if err != nil {
			fmt.Fprintf(os.Stderr, "build request: %v\n", err)
			os.Exit(2)
		}
		req.ContentLength = int64(len(w.body))
		req.Header.Set("X-Amz-Content-Sha256", unsignedPayload)
		for _, h := range headers {
			name, value, _ := strings.Cut(h, ":")
			req.Header.Set(name, value)
		}
		if err := v4.NewSigner().SignHTTP(req.Context(), creds, req, unsignedPayload, "s3", *region, time.Now()); err != nil {
			fmt.Fprintf(os.Stderr, "sign request: %v\n", err)
			os.Exit(2)
		}
		reqs[i] = req
	}

	// Every goroutine is running and parked on the same closed-channel release,
	// so what separates the writers is scheduling alone.
	release := make(chan struct{})
	var ready, done sync.WaitGroup
	for i, w := range writers {
		ready.Add(1)
		done.Go(func() {
			client := newClient()
			ready.Done()
			<-release

			w.start = time.Now()
			resp, err := client.Do(reqs[i])
			w.end = time.Now()
			if err != nil {
				w.err = err

				return
			}
			defer resp.Body.Close()
			_, _ = io.Copy(io.Discard, resp.Body)
			w.status = resp.StatusCode
			w.etag = resp.Header.Get("ETag")
		})
	}
	ready.Wait()
	close(release)
	done.Wait()

	acked := 0
	for _, w := range writers {
		timing := fmt.Sprintf("took_ms=%d start_ms=%d end_ms=%d",
			w.end.Sub(w.start).Milliseconds(), w.start.UnixMilli(), w.end.UnixMilli())
		switch {
		case w.err != nil:
			fmt.Printf("writer=%s endpoint=%s outcome=client_error %s err=%q\n",
				w.name, w.endpoint, timing, w.err.Error())
		default:
			if w.status >= 200 && w.status < 300 {
				acked++
			}
			etag := strings.Trim(w.etag, `"`)
			if etag == "" {
				etag = "-"
			}
			fmt.Printf("writer=%s endpoint=%s outcome=responded status=%d etag=%s %s\n",
				w.name, w.endpoint, w.status, etag, timing)
		}
	}
	fmt.Printf("summary writers=%d acknowledged=%d\n", len(writers), acked)
}
