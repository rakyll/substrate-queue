package gateway

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

// blockWorker occupies main's only worker until the returned func is called.
func blockWorker(t *testing.T, w *world, e *env) (unblock func()) {
	t.Helper()
	hold := make(chan struct{})
	w.setHold(hold)
	go e.send("GET", "/", "ns/blocker", "")
	<-w.arrived
	return sync.OnceFunc(func() { w.setHold(nil); close(hold) })
}

// post sends body to the gateway; length -1 sends it chunked.
func post(ctx context.Context, e *env, actor string, body io.Reader, length int64, hdr ...string) (*http.Response, error) {
	rc, ok := body.(io.ReadCloser) // closing a pipe unblocks the client
	if !ok {
		rc = io.NopCloser(body)
	}
	req, err := http.NewRequestWithContext(ctx, "POST", e.front.URL+"/", rc)
	if err != nil {
		return nil, err
	}
	req.ContentLength = length
	req.Header.Set(TargetActorHeader, actor)
	for i := 0; i < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	return http.DefaultClient.Do(req)
}

func payload(n int) []byte {
	b := make([]byte, n)
	r := rand.NewChaCha8([32]byte{1})
	r.Read(b)
	return b
}

// A client that hangs up leaves the queue at once, whatever its body.
func TestAbandonedUploadLeavesQueue(t *testing.T) {
	const size = 3 << 20 // well beyond DefaultMaxBufferedBody
	big := string(payload(size))
	declared := fmt.Sprintf("Content-Length: %d", size)
	const chunked = "Transfer-Encoding: chunked"
	const inMemory = DefaultMaxBufferedBody + 32<<10
	for name, tc := range map[string]struct {
		header, body string
		// kept is how much is on disk once all that was sent has arrived.
		kept int64
	}{
		"large, fully sent":     {declared, big, size - inMemory},
		"large, part sent":      {declared, big[:size/2], size/2 - inMemory},
		"large, nothing sent":   {declared, "", 0},
		"chunked, small":        {chunked, "5\r\nsmall\r\n0\r\n\r\n", 0},
		"chunked, not complete": {chunked, "5\r\nsmall\r\n", 0},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			e := start(t, w)
			unblock := blockWorker(t, w, e)
			defer unblock()
			conn, err := net.Dial("tcp", strings.TrimPrefix(e.front.URL, "http://"))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			fmt.Fprintf(conn, "POST / HTTP/1.1\r\nHost: x\r\n%s: ns/quitter\r\n%s\r\n\r\n%s", TargetActorHeader, tc.header, tc.body)
			eventually(t, "queued", func() bool { return depth(e) == 1 })
			eventually(t, "body read", func() bool { return e.gw.disk.used.Load() >= tc.kept })
			time.Sleep(20 * time.Millisecond)
			if depth(e) != 1 {
				t.Fatal("left the queue before the client hung up")
			}
			conn.Close()
			eventually(t, "dequeued", func() bool { return depth(e) == 0 })
			eventually(t, "disk space freed", func() bool { return e.gw.disk.used.Load() == 0 })
		})
	}
}

// Bodies arrive intact, however they are split between memory, disk, what
// found no room on disk, and the connection.
func TestSpooledBodyIntact(t *testing.T) {
	const size = 5<<20 + 123
	want := payload(size)
	for name, tc := range map[string]struct {
		mem, disk int64
		wait      bool
	}{
		"memory and disk": {64 << 10, 1 << 30, true},
		"disk full":       {64 << 10, 1 << 20, true},
		"no disk":         {64 << 10, -1, true},
		"all in memory":   {8 << 20, -1, true},
		"no memory":       {0, 1 << 30, true},
		"not queued":      {64 << 10, 1 << 30, false},
		"not read ahead":  {-1, 1 << 30, true},
	} {
		for _, length := range []int64{size, -1} {
			t.Run(fmt.Sprintf("%s, length %d", name, length), func(t *testing.T) {
				w := newWorld(t)
				e := start(t, w)
				e.gw.maxBody, e.gw.disk.max = tc.mem, tc.disk
				e.gw.disk.grace = time.Hour // refuse nothing
				unblock := func() {}
				if tc.wait {
					unblock = blockWorker(t, w, e)
				}
				type reply struct {
					sum [32]byte
					n   int
					err error
				}
				got := make(chan reply, 1)
				go func() {
					resp, err := post(context.Background(), e, "ns/a", bytes.NewReader(want), length)
					if err != nil {
						got <- reply{err: err}
						return
					}
					defer resp.Body.Close()
					b, err := io.ReadAll(resp.Body)
					b = bytes.TrimPrefix(b, []byte("POST / "))
					got <- reply{sha256.Sum256(b), len(b), err}
				}()
				if tc.wait {
					eventually(t, "queued", func() bool { return depth(e) == 1 })
					time.Sleep(20 * time.Millisecond) // let some of it be read
				}
				unblock()
				r := <-got
				if r.err != nil || r.n != size || r.sum != sha256.Sum256(want) {
					t.Errorf("actor got %d bytes, err %v; want %d intact", r.n, r.err, size)
				}
				eventually(t, "disk space freed", func() bool { return e.gw.disk.used.Load() == 0 })
			})
		}
	}
}

// A request that waits is refused when there is no room for its body, even if
// the client has stalled.
func TestNoRoomForBody(t *testing.T) {
	big := string(payload(1 << 20))
	for name, head := range map[string]string{
		"declared": "Content-Length: 5000000\r\n\r\n" + big,
		"chunked":  "Transfer-Encoding: chunked\r\n\r\n100000\r\n" + big + "\r\n",
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			e := start(t, w)
			e.gw.disk.max = 0
			defer blockWorker(t, w, e)()
			c, err := net.Dial("tcp", strings.TrimPrefix(e.front.URL, "http://"))
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			go fmt.Fprintf(c, "POST / HTTP/1.1\r\nHost: x\r\n%s: ns/a\r\n%s", TargetActorHeader, head)
			c.SetReadDeadline(time.Now().Add(3 * time.Second))
			resp, err := http.ReadResponse(bufio.NewReader(c), nil)
			if err != nil {
				t.Fatal(err)
			}
			if resp.StatusCode != http.StatusTooManyRequests || resp.Header.Get("Retry-After") == "" || !resp.Close {
				t.Errorf("status %d, headers %v", resp.StatusCode, resp.Header)
			}
			if d := depth(e); d != 0 {
				t.Errorf("depth %d, want 0", d)
			}
		})
	}
}

// A slow resume is not a wait in the queue: the body needs no room.
func TestNoRoomWhileResuming(t *testing.T) {
	w := newWorld(t)
	w.resumeDelay = 500 * time.Millisecond
	e := start(t, w)
	e.gw.disk.max, e.gw.disk.grace = 0, 20*time.Millisecond
	resp, err := post(context.Background(), e, "ns/a", bytes.NewReader(payload(2<<20)), -1)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Errorf("status %d, want 201", resp.StatusCode)
	}
}

// An upload that is still going on when its turn comes is streamed on.
func TestUploadStreamsAfterDelivery(t *testing.T) {
	w := newWorld(t)
	got := make(chan string)
	w.router.Config.Handler = http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if r.Header.Get(TargetActorHeader) == "ns/blocker" {
			w.serveActor(rw, r)
			return
		}
		buf := make([]byte, 100)
		for {
			n, err := r.Body.Read(buf)
			if n > 0 {
				got <- string(buf[:n])
			}
			if err != nil {
				return
			}
		}
	})
	e := start(t, w)
	unblock := blockWorker(t, w, e)
	pr, pw := io.Pipe()
	done := make(chan error, 1)
	go func() {
		_, err := post(context.Background(), e, "ns/a", pr, -1)
		done <- err
	}()
	io.WriteString(pw, "while queued")
	eventually(t, "queued", func() bool { return depth(e) == 1 })
	unblock()
	if s := <-got; s != "while queued" {
		t.Fatalf("first = %q", s)
	}
	for _, m := range []string{"one", "two"} {
		io.WriteString(pw, m)
		if s := <-got; s != m {
			t.Fatalf("got %q, want %q", s, m)
		}
	}
	pw.Close()
	if err := <-done; err != nil {
		t.Error(err)
	}
}

// The answer to a request that times out does not wait for its upload.
func TestTimeoutDuringStalledUpload(t *testing.T) {
	w := newWorld(t)
	e := start(t, w)
	defer blockWorker(t, w, e)()
	pr, pw := io.Pipe()
	defer pw.Close()
	go io.WriteString(pw, "some")
	begin := time.Now()
	resp, err := post(context.Background(), e, "ns/a", pr, -1, TimeoutHeader, "0.05")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusGatewayTimeout {
		t.Errorf("status %d, want 504", resp.StatusCode)
	}
	if d := time.Since(begin); d > 2*time.Second {
		t.Errorf("answered after %v", d)
	}
}

// An actor may answer without reading the body; the handler then ends even
// though the client is still sending.
func TestEarlyAnswerDuringStalledUpload(t *testing.T) {
	for name, streams := range map[string]bool{"short": false, "still streaming": true} {
		t.Run(name, func(t *testing.T) { testEarlyAnswer(t, streams) })
	}
}

func testEarlyAnswer(t *testing.T, streams bool) {
	w := newWorld(t)
	hold := make(chan struct{})
	release := sync.OnceFunc(func() { close(hold) })
	defer release()
	w.router.Config.Handler = http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		http.NewResponseController(rw).EnableFullDuplex()
		rw.WriteHeader(http.StatusForbidden)
		if streams {
			io.WriteString(rw, "no")
			rw.(http.Flusher).Flush()
			<-hold
		}
	})
	e := start(t, w)
	// A raw connection: Go's client does not return while its body is stalled.
	c, err := net.Dial("tcp", strings.TrimPrefix(e.front.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	fmt.Fprintf(c, "POST / HTTP/1.1\r\nHost: x\r\n%s: ns/a\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nsome\r\n", TargetActorHeader)
	c.SetReadDeadline(time.Now().Add(3 * time.Second))
	resp, err := http.ReadResponse(bufio.NewReader(c), nil)
	if err != nil {
		t.Fatal(err)
	}
	release()
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("status %d, want 403", resp.StatusCode)
	}
	eventually(t, "actor suspended", func() bool { return len(e.log()) == 2 })
}
