// Command casloop runs compare-and-swap writers against one key and records
// every read and write each one made, so a caller can check that the counter
// the object carries equals the writes the cluster acknowledged.
//
//	go run ./scripts/bench/casloop -endpoints https://10.11.12.1:18443,... \
//	    -bucket b -key k -access-key id -secret-key secret
//
// The key is seeded first with If-None-Match: *, at counter 0. Each writer then
// makes its attempts: it reads the object, and writes the counter plus one with
// If-Match on the ETag it read. A 412 ends the attempt, and the next one reads
// again. A 409 reads again and retries the same attempt, at most -retries
// times. Every body names its writer, attempt and try, and the ETag it was
// based on, so a body read back can be traced to the write that sent it.
//
// It prints one key=value line per request and per attempt, then a summary.
// Exit 0 whenever every writer finished, 1 when the seed was not answered 200,
// and 2 when the probe could not run. Which answers are correct is the
// caller's assertion, not this tool's.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
)

const unsignedPayload = "UNSIGNED-PAYLOAD"

// seedID names the body the key is seeded with.
const seedID = "seed"

// target is where and as whom the requests go.
type target struct {
	bucket, key, region string
	creds               aws.Credentials
}

// out serialises the record lines of every writer.
type out struct {
	mu sync.Mutex
}

func (o *out) linef(format string, args ...any) {
	o.mu.Lock()
	defer o.mu.Unlock()
	fmt.Printf(format+"\n", args...)
}

// document is the parsed first line of a body.
type document struct {
	counter int
	id      string
}

// makeBody renders a body whose first line names its counter, its writer and
// the ETag it was based on, padded to size.
func makeBody(counter int, id, prev string, size int) []byte {
	head := fmt.Sprintf("counter=%d body=%s prev=%s\n", counter, id, prev)
	var b bytes.Buffer
	b.WriteString(head)
	for b.Len() < size {
		b.WriteString(id)
		b.WriteByte('\n')
	}
	return b.Bytes()
}

func parseBody(body []byte) (document, error) {
	line, _, _ := bufio.NewReader(bytes.NewReader(body)).ReadLine()
	var d document
	found := 0
	for field := range strings.FieldsSeq(string(line)) {
		name, value, _ := strings.Cut(field, "=")
		switch name {
		case "counter":
			n, err := strconv.Atoi(value)
			if err != nil {
				return d, fmt.Errorf("counter %q: %w", value, err)
			}
			d.counter = n
			found++
		case "body":
			d.id = value
			found++
		}
	}
	if found != 2 {
		return d, fmt.Errorf("first line %q names no counter and body", line)
	}
	return d, nil
}

// do signs and sends one request and returns its status, ETag and body.
func do(ctx context.Context, client *http.Client, t target, method, endpoint string, body []byte, headers map[string]string) (int, string, []byte, error) {
	url := fmt.Sprintf("%s/%s/%s", endpoint, t.bucket, t.key)
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
	if err != nil {
		return 0, "", nil, err
	}
	req.ContentLength = int64(len(body))
	req.Header.Set("X-Amz-Content-Sha256", unsignedPayload)
	for name, value := range headers {
		req.Header.Set(name, value)
	}
	if err := v4.NewSigner().SignHTTP(ctx, t.creds, req, unsignedPayload, "s3", t.region, time.Now()); err != nil {
		return 0, "", nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, "", nil, err
	}
	defer resp.Body.Close()
	got, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, "", nil, err
	}
	return resp.StatusCode, strings.Trim(resp.Header.Get("ETag"), `"`), got, nil
}

func dash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// writer runs one writer's attempts.
type writer struct {
	name     string
	endpoint string
	client   *http.Client
	t        target
	out      *out
	size     int
	retries  int
}

// read fetches the current object and reports its ETag and counter.
func (w *writer) read(ctx context.Context, attempt, try int) (string, int, bool) {
	status, etag, body, err := do(ctx, w.client, w.t, http.MethodGet, w.endpoint, nil, nil)
	if err != nil {
		w.out.linef("read writer=%s attempt=%d try=%d outcome=client_error err=%q", w.name, attempt, try, err.Error())
		return "", 0, false
	}
	if status != http.StatusOK {
		w.out.linef("read writer=%s attempt=%d try=%d status=%d", w.name, attempt, try, status)
		return "", 0, false
	}
	doc, err := parseBody(body)
	if err != nil {
		w.out.linef("read writer=%s attempt=%d try=%d status=200 etag=%s outcome=unparsable err=%q",
			w.name, attempt, try, dash(etag), err.Error())
		return "", 0, false
	}
	w.out.linef("read writer=%s attempt=%d try=%d status=200 etag=%s counter=%d body=%s",
		w.name, attempt, try, dash(etag), doc.counter, doc.id)
	return etag, doc.counter, true
}

// attempt makes one compare-and-swap attempt and names how it ended.
func (w *writer) attempt(ctx context.Context, n int) (string, int) {
	for try := 0; ; try++ {
		etag, counter, ok := w.read(ctx, n, try)
		if !ok {
			return "error", try + 1
		}
		id := fmt.Sprintf("%s/%d/%d", w.name, n, try)
		body := makeBody(counter+1, id, etag, w.size)
		status, got, _, err := do(ctx, w.client, w.t, http.MethodPut, w.endpoint, body,
			map[string]string{"If-Match": `"` + etag + `"`})
		if err != nil {
			w.out.linef("put writer=%s attempt=%d try=%d outcome=client_error if_match=%s counter=%d body=%s err=%q",
				w.name, n, try, etag, counter+1, id, err.Error())
			return "error", try + 1
		}
		w.out.linef("put writer=%s attempt=%d try=%d status=%d if_match=%s counter=%d body=%s etag=%s",
			w.name, n, try, status, etag, counter+1, id, dash(got))
		switch {
		case status == http.StatusOK:
			return "ok", try + 1
		case status == http.StatusPreconditionFailed:
			return "precondition", try + 1
		case status == http.StatusConflict && try < w.retries:
			continue
		case status == http.StatusConflict:
			return "conflict", try + 1
		default:
			return "error", try + 1
		}
	}
}

func main() {
	endpoints := flag.String("endpoints", "", "comma-separated gate endpoints; writers are spread across them")
	bucket := flag.String("bucket", "", "bucket name")
	key := flag.String("key", "", "object key every writer writes")
	writers := flag.Int("writers", 4, "concurrent compare-and-swap writers")
	attempts := flag.Int("attempts", 6, "attempts each writer makes")
	retries := flag.Int("retries", 3, "times one attempt reads again and retries after a 409")
	size := flag.Int("size", 16384, "body size in bytes")
	region := flag.String("region", "ap-southeast-2", "signing region")
	accessKey := flag.String("access-key", "", "access key id")
	secretKey := flag.String("secret-key", "", "secret access key")
	timeout := flag.Duration("timeout", 120*time.Second, "per-request timeout")
	flag.Parse()

	if *endpoints == "" || *bucket == "" || *key == "" || *accessKey == "" || *secretKey == "" || *writers < 1 || *attempts < 1 {
		fmt.Fprintln(os.Stderr, "usage: casloop -endpoints <url,...> -bucket <b> -key <k> -access-key <id> -secret-key <secret>")
		os.Exit(2)
	}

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
	t := target{bucket: *bucket, key: *key, region: *region,
		creds: aws.Credentials{AccessKeyID: *accessKey, SecretAccessKey: *secretKey}}
	hosts := strings.Split(*endpoints, ",")
	o := &out{}
	ctx := context.Background()

	status, etag, _, err := do(ctx, newClient(), t, http.MethodPut, hosts[0],
		makeBody(0, seedID, "-", *size), map[string]string{"If-None-Match": "*"})
	if err != nil {
		o.linef("seed outcome=client_error err=%q", err.Error())
		os.Exit(1)
	}
	o.linef("seed status=%d etag=%s counter=0 body=%s", status, dash(etag), seedID)
	if status != http.StatusOK {
		os.Exit(1)
	}

	results := make([]map[string]int, *writers)
	release := make(chan struct{})
	var ready, done sync.WaitGroup
	for i := range *writers {
		w := &writer{
			name:     fmt.Sprintf("w%d", i+1),
			endpoint: hosts[i%len(hosts)],
			client:   newClient(),
			t:        t,
			out:      o,
			size:     *size,
			retries:  *retries,
		}
		results[i] = map[string]int{}
		ready.Add(1)
		done.Go(func() {
			ready.Done()
			<-release
			for n := 1; n <= *attempts; n++ {
				result, tries := w.attempt(ctx, n)
				results[i][result]++
				o.linef("attempt writer=%s attempt=%d result=%s tries=%d", w.name, n, result, tries)
			}
		})
	}
	ready.Wait()
	close(release)
	done.Wait()

	total := map[string]int{}
	for _, r := range results {
		for k, v := range r {
			total[k] += v
		}
	}
	o.linef("summary writers=%d attempts=%d ok=%d precondition=%d conflict=%d error=%d",
		*writers, *writers**attempts, total["ok"], total["precondition"], total["conflict"], total["error"])
}
