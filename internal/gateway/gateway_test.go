package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/rakyll/substrate-queue/internal/config"
	"github.com/rakyll/substrate-queue/internal/sched"
	"github.com/rakyll/substrate-queue/internal/store"
)

// world is a fake Substrate: a lifecycle and the router in front of actors.
type world struct {
	mu      sync.Mutex
	running map[string]bool
	events  []string
	// hold, when non-nil, blocks actors from answering until closed.
	hold chan struct{}
	// arrived receives the actor name as each request reaches an actor.
	arrived chan string
	router  *httptest.Server
	// url is where the gateway delivers; the HTTP router unless a test
	// points it elsewhere.
	url string
}

func newWorld(t *testing.T) *world {
	w := &world{running: map[string]bool{}, arrived: make(chan string, 64)}
	w.router = httptest.NewServer(http.HandlerFunc(w.serveActor))
	t.Cleanup(w.router.Close)
	w.url = w.router.URL
	return w
}

func (w *world) Resume(_ context.Context, a sched.ActorRef, _ string, _ sched.ReleaseMode) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if a.Name == "missing" {
		return status.Error(codes.NotFound, "actor not found")
	}
	w.running[a.String()] = true
	w.events = append(w.events, "resume "+a.Name)
	return nil
}

func (w *world) Release(_ context.Context, a sched.ActorRef, mode sched.ReleaseMode) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.running, a.String())
	w.events = append(w.events, string(mode)+" "+a.Name)
	return nil
}

func (w *world) serveActor(rw http.ResponseWriter, r *http.Request) {
	actor := r.Header.Get(TargetActorHeader)
	w.mu.Lock()
	running, hold := w.running[actor], w.hold
	w.mu.Unlock()
	if !running {
		http.Error(rw, "actor not running", http.StatusServiceUnavailable)
		return
	}
	w.arrived <- actor
	if hold != nil {
		select {
		case <-hold:
		case <-r.Context().Done():
			return
		}
	}
	body, _ := io.ReadAll(r.Body)
	rw.Header().Set("X-Actor", actor)
	rw.Header().Set("X-Saw-Priority", r.Header.Get(PriorityHeader))
	rw.WriteHeader(http.StatusCreated)
	fmt.Fprintf(rw, "%s %s %s", r.Method, r.URL.RequestURI(), body)
}

func (w *world) log() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.events...)
}

func (w *world) setHold(ch chan struct{}) {
	w.mu.Lock()
	w.hold = ch
	w.mu.Unlock()
}

const testConfig = `
queues:
  - name: main
    workerpool:
      namespace: ns
      name: main
    policy: priority
    maxDepth: 2
    maxWait: 10s
  - name: side
    workerpool:
      namespace: ns
      name: side
`

type env struct {
	*world
	sched *sched.Scheduler
	gw    *Server
	front *httptest.Server
}

// start brings up a gateway over w. st may be nil for the in-memory store.
func start(t *testing.T, w *world, st store.Store, mutate func(*config.File)) *env {
	t.Helper()
	file, err := config.Parse([]byte(testConfig))
	if err != nil {
		t.Fatal(err)
	}
	if mutate != nil {
		mutate(file)
	}
	cfg, err := file.Build()
	if err != nil {
		t.Fatal(err)
	}
	cfg.PoolSizes = map[string]int{"ns/main": 1, "ns/side": 1}
	log := slog.New(slog.DiscardHandler)
	s, err := sched.New(cfg, w, log)
	if err != nil {
		t.Fatal(err)
	}
	u, _ := url.Parse(w.url)
	gw, err := New(Options{
		Scheduler: s, Queues: []string{"main", "side"}, RouterURL: u, Log: log, Store: st,
		Durable: DurableOptions{MaxBodyBytes: 64, MaxResultBytes: 4096},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Serve as the binary does: HTTP/1.1 and cleartext HTTP/2 on one port.
	front := httptest.NewUnstartedServer(gw)
	front.Config.Protocols = ServerProtocols()
	front.Start()
	e := &env{world: w, sched: s, gw: gw, front: front}
	t.Cleanup(e.stop)
	return e
}

// stop shuts the gateway down the way main does.
func (e *env) stop() {
	if e.front == nil {
		return
	}
	e.sched.Drain()
	e.front.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	e.gw.Close(ctx)
	e.sched.Close(ctx)
	e.front = nil
}

func (e *env) do(t *testing.T, method, path, actor, body string, hdr ...string) (*http.Response, string) {
	t.Helper()
	resp, b, err := e.send(method, path, actor, body, hdr...)
	if err != nil {
		t.Fatal(err)
	}
	return resp, b
}

// send is do for goroutines other than the test's: it reports failure as a
// zero status instead of failing the test.
func (e *env) send(method, path, actor, body string, hdr ...string) (*http.Response, string, error) {
	req, err := http.NewRequest(method, e.front.URL+path, strings.NewReader(body))
	if err != nil {
		return &http.Response{}, "", err
	}
	if actor != "" {
		req.Header.Set(TargetActorHeader, actor)
	}
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return &http.Response{}, "", err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp, string(b), nil
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func depth(e *env) int { return e.sched.Stats()[0].Depth }

func TestProxyResumesDeliversSuspends(t *testing.T) {
	e := start(t, newWorld(t), nil, nil)
	resp, body := e.do(t, "POST", "/v1/run?x=1", "ns/a", "hello", PriorityHeader, "3")
	if resp.StatusCode != http.StatusCreated || body != "POST /v1/run?x=1 hello" {
		t.Fatalf("got %d %q", resp.StatusCode, body)
	}
	if resp.Header.Get("X-Actor") != "ns/a" || resp.Header.Get(QueueHeader) != "main" || resp.Header.Get(WaitHeader) == "" {
		t.Errorf("headers = %v", resp.Header)
	}
	if got := resp.Header.Get("X-Saw-Priority"); got != "" {
		t.Errorf("queue control header reached the actor: %q", got)
	}
	eventually(t, "suspend", func() bool {
		l := e.log()
		return len(l) == 2 && l[0] == "resume a" && l[1] == "suspend a"
	})
}

// A request names its queue; without a name it joins the first one.
func TestQueueSelection(t *testing.T) {
	w := newWorld(t)
	e := start(t, w, nil, nil)
	if resp, _ := e.do(t, "GET", "/", "ns/a", ""); resp.Header.Get(QueueHeader) != "main" {
		t.Errorf("default queue = %q, want main", resp.Header.Get(QueueHeader))
	}
	if resp, _ := e.do(t, "GET", "/", "ns/a", "", QueueHeader, "side"); resp.StatusCode != http.StatusCreated || resp.Header.Get(QueueHeader) != "side" {
		t.Errorf("explicit queue: %d, queue %q", resp.StatusCode, resp.Header.Get(QueueHeader))
	}

	// While an actor has requests in one queue, another queue cannot take it.
	hold := make(chan struct{})
	w.setHold(hold)
	go e.send("GET", "/", "ns/b", "")
	<-w.arrived
	go e.send("GET", "/", "ns/b", "")
	eventually(t, "second request queued", func() bool { return depth(e) == 1 })
	if resp, _ := e.do(t, "GET", "/", "ns/b", "", QueueHeader, "side"); resp.StatusCode != http.StatusConflict {
		t.Errorf("same actor via another queue: %d, want 409", resp.StatusCode)
	}
	close(hold)
}

func TestRequestValidation(t *testing.T) {
	e := start(t, newWorld(t), nil, nil)
	for _, tc := range []struct {
		name, actor string
		hdr         []string
		want        int
	}{
		{"no actor", "", nil, http.StatusNotFound},
		{"malformed actor", "ns/a/b", nil, http.StatusNotFound},
		{"uppercase actor", "ns/A", nil, http.StatusNotFound},
		{"unknown queue", "ns/a", []string{QueueHeader, "nope"}, http.StatusNotFound},
		{"bad priority", "ns/a", []string{PriorityHeader, "high"}, http.StatusBadRequest},
		{"bad timeout", "ns/a", []string{TimeoutHeader, "soon"}, http.StatusBadRequest},
		{"bad mode", "ns/a", []string{ModeHeader, "later"}, http.StatusBadRequest},
		{"bad request id", "ns/a", []string{RequestIDHeader, "has space"}, http.StatusBadRequest},
		{"resume fails", "ns/missing", nil, http.StatusNotFound},
	} {
		if resp, body := e.do(t, "GET", "/", tc.actor, "", tc.hdr...); resp.StatusCode != tc.want {
			t.Errorf("%s: status %d (%q), want %d", tc.name, resp.StatusCode, strings.TrimSpace(body), tc.want)
		}
	}
	if l := e.log(); len(l) != 0 {
		t.Errorf("invalid requests reached Substrate: %v", l)
	}
}

// With the worker held, queued requests leave in priority order, a client's
// requested priority is clamped to the queue's range, and overflow is a 429.
func TestQueueingPriorityAndOverflow(t *testing.T) {
	w := newWorld(t)
	hold := make(chan struct{})
	w.setHold(hold)
	e := start(t, w, nil, nil)

	type reply struct {
		name string
		code int
	}
	replies := make(chan reply, 4)
	send := func(name, actor, priority string) {
		go func() {
			resp, _, _ := e.send("GET", "/", actor, "", PriorityHeader, priority)
			replies <- reply{name, resp.StatusCode}
		}()
	}
	send("blocker", "ns/blocker", "0")
	if got := <-w.arrived; got != "ns/blocker" {
		t.Fatalf("first arrival = %s", got)
	}
	send("low", "ns/low", "2")
	eventually(t, "low queued", func() bool { return depth(e) == 1 })
	// 99 is clamped to the maximum of 9, which still beats 2.
	send("high", "ns/high", "99")
	eventually(t, "high queued", func() bool { return depth(e) == 2 })

	resp, _ := e.do(t, "GET", "/", "ns/extra", "")
	if resp.StatusCode != http.StatusTooManyRequests || resp.Header.Get("Retry-After") == "" {
		t.Errorf("overflow: status %d, Retry-After %q", resp.StatusCode, resp.Header.Get("Retry-After"))
	}

	close(hold)
	if got := []string{<-w.arrived, <-w.arrived}; got[0] != "ns/high" || got[1] != "ns/low" {
		t.Errorf("delivery order = %v, want high then low", got)
	}
	for range 3 {
		if r := <-replies; r.code != http.StatusCreated {
			t.Errorf("%s: status %d", r.name, r.code)
		}
	}
}

func TestQueueTimeout(t *testing.T) {
	w := newWorld(t)
	hold := make(chan struct{})
	w.setHold(hold)
	e := start(t, w, nil, nil)
	go e.send("GET", "/", "ns/blocker", "")
	<-w.arrived
	resp, _ := e.do(t, "GET", "/", "ns/a", "", TimeoutHeader, "0.05")
	if resp.StatusCode != http.StatusGatewayTimeout {
		t.Errorf("status %d, want 504", resp.StatusCode)
	}
	close(hold)
}

// A client that hangs up while queued gives up its place: its actor is never
// resumed.
func TestAbandonedRequestLeavesQueue(t *testing.T) {
	w := newWorld(t)
	hold := make(chan struct{})
	w.setHold(hold)
	e := start(t, w, nil, nil)
	go e.send("GET", "/", "ns/blocker", "")
	<-w.arrived

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, "POST", e.front.URL+"/", strings.NewReader("small body"))
	req.Header.Set(TargetActorHeader, "ns/quitter")
	done := make(chan struct{})
	go func() {
		http.DefaultClient.Do(req)
		close(done)
	}()
	eventually(t, "quitter queued", func() bool { return depth(e) == 1 })
	cancel()
	<-done
	eventually(t, "quitter dequeued", func() bool { return depth(e) == 0 })
	close(hold)
	eventually(t, "blocker suspended", func() bool { return len(e.log()) == 2 })
	if l := e.log(); l[0] != "resume blocker" || l[1] != "suspend blocker" {
		t.Errorf("events = %v", l)
	}
}

func TestStreamingResponse(t *testing.T) {
	w := newWorld(t)
	w.router.Config.Handler = http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		rw.Header().Set("Content-Type", "text/event-stream")
		rw.(http.Flusher).Flush()
		fmt.Fprint(rw, "first\n")
		rw.(http.Flusher).Flush()
		<-r.Context().Done() // never finishes on its own
	})
	e := start(t, w, nil, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", e.front.URL+"/", nil)
	req.Header.Set(TargetActorHeader, "ns/a")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	buf := make([]byte, 6)
	if _, err := io.ReadFull(resp.Body, buf); err != nil || string(buf) != "first\n" {
		t.Fatalf("first chunk = %q, %v; the response is not streamed", buf, err)
	}
	// The actor stays resumed for as long as the response is open.
	if l := e.log(); len(l) != 1 {
		t.Errorf("events mid-stream = %v", l)
	}
	cancel()
	eventually(t, "suspend after stream closes", func() bool { return len(e.log()) == 2 })
}

func TestAsyncRequest(t *testing.T) {
	w := newWorld(t)
	hold := make(chan struct{})
	w.setHold(hold)
	e := start(t, w, nil, nil)

	resp, body := e.do(t, "POST", "/job?n=1", "ns/a", "payload", ModeHeader, "async", "X-Custom", "v")
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status %d %q, want 202", resp.StatusCode, body)
	}
	var st requestStatus
	if err := json.Unmarshal([]byte(body), &st); err != nil || st.ID == "" || st.ID != resp.Header.Get(RequestIDHeader) {
		t.Fatalf("body %q, header id %q", body, resp.Header.Get(RequestIDHeader))
	}
	loc := resp.Header.Get("Location")
	<-w.arrived

	// Still running: the status says so, and a long-poll waits.
	resp, body = e.do(t, "GET", loc, "", "")
	if resp.StatusCode != http.StatusAccepted || !strings.Contains(body, `"running"`) {
		t.Errorf("mid-flight status %d %q", resp.StatusCode, body)
	}
	if resp, _ := e.do(t, "DELETE", loc, "", ""); resp.StatusCode != http.StatusConflict {
		t.Errorf("cancel of a running request: %d, want 409", resp.StatusCode)
	}
	go func() {
		time.Sleep(20 * time.Millisecond)
		close(hold)
	}()
	resp, body = e.do(t, "GET", loc+"?wait=5s", "", "")
	if resp.StatusCode != http.StatusCreated || body != "POST /job?n=1 payload" {
		t.Fatalf("result = %d %q", resp.StatusCode, body)
	}
	if resp.Header.Get(OutcomeHeader) != "delivered" || resp.Header.Get("X-Actor") != "ns/a" {
		t.Errorf("result headers = %v", resp.Header)
	}
	// The result can be fetched again.
	if resp, body := e.do(t, "GET", loc, "", ""); resp.StatusCode != http.StatusCreated || body != "POST /job?n=1 payload" {
		t.Errorf("second fetch = %d %q", resp.StatusCode, body)
	}
	if resp, _ := e.do(t, "GET", RequestsPath+"nope", "", ""); resp.StatusCode != http.StatusNotFound {
		t.Errorf("unknown id: %d", resp.StatusCode)
	}
}

// A request ID makes a request idempotent: repeats attach to the original or
// replay its result, and the actor sees the request once.
func TestRequestIDDeduplicates(t *testing.T) {
	w := newWorld(t)
	hold := make(chan struct{})
	w.setHold(hold)
	e := start(t, w, nil, nil)

	results := make(chan string, 2)
	for range 2 {
		go func() {
			resp, body, _ := e.send("POST", "/", "ns/a", "x", RequestIDHeader, "req-1")
			results <- fmt.Sprint(resp.StatusCode, " ", body)
		}()
	}
	<-w.arrived
	close(hold)
	a, b := <-results, <-results
	if a != b || a != "201 POST / x" {
		t.Errorf("results %q and %q", a, b)
	}
	resp, body := e.do(t, "POST", "/", "ns/a", "x", RequestIDHeader, "req-1")
	if resp.StatusCode != http.StatusCreated || body != "POST / x" {
		t.Errorf("replay = %d %q", resp.StatusCode, body)
	}
	select {
	case extra := <-w.arrived:
		t.Errorf("actor %s received the request again", extra)
	case <-time.After(30 * time.Millisecond):
	}
}

func TestDurableLimitsAndCancel(t *testing.T) {
	w := newWorld(t)
	hold := make(chan struct{})
	w.setHold(hold)
	e := start(t, w, nil, nil)

	if resp, _ := e.do(t, "POST", "/", "ns/a", strings.Repeat("x", 65), ModeHeader, "async"); resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Errorf("oversized durable body: %d, want 413", resp.StatusCode)
	}

	go e.send("GET", "/", "ns/blocker", "")
	<-w.arrived
	resp, _ := e.do(t, "POST", "/", "ns/a", "x", ModeHeader, "async")
	loc := resp.Header.Get("Location")
	if resp, _ := e.do(t, "DELETE", loc, "", ""); resp.StatusCode != http.StatusNoContent {
		t.Fatalf("cancel: %d, want 204", resp.StatusCode)
	}
	resp, _ = e.do(t, "GET", loc, "", "")
	if resp.Header.Get(OutcomeHeader) != "canceled" {
		t.Errorf("outcome after cancel = %q (status %d)", resp.Header.Get(OutcomeHeader), resp.StatusCode)
	}
	if resp, _ := e.do(t, "DELETE", loc, "", ""); resp.StatusCode != http.StatusConflict {
		t.Errorf("second cancel: %d, want 409", resp.StatusCode)
	}
	close(hold)
	eventually(t, "idle", func() bool { return e.sched.Stats()[0].Running == 0 })
	for _, ev := range e.log() {
		if strings.HasSuffix(ev, " a") {
			t.Errorf("canceled request's actor was touched: %v", e.log())
		}
	}

	// A response larger than the store keeps is reported, not truncated.
	w.router.Config.Handler = http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
		rw.Write([]byte(strings.Repeat("y", 5000)))
	})
	resp, _ = e.do(t, "POST", "/", "ns/big", "x", RequestIDHeader, "big-1")
	if resp.StatusCode != http.StatusBadGateway || resp.Header.Get(OutcomeHeader) != "response_too_large" {
		t.Errorf("oversized response: %d %q", resp.StatusCode, resp.Header.Get(OutcomeHeader))
	}
}

func newRedisStore(t *testing.T, mr *miniredis.Miniredis) *store.Redis {
	t.Helper()
	r, err := store.NewRedis(context.Background(), store.RedisOptions{URL: "redis://" + mr.Addr(), TTL: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	return r
}

// Queued durable requests survive a restart and are delivered, in their
// original order, by the next process.
func TestRecoveryAfterRestart(t *testing.T) {
	mr := miniredis.RunT(t)
	w := newWorld(t)
	hold := make(chan struct{})
	w.setHold(hold)
	unlimited := func(f *config.File) { f.Queues[0].MaxDepth = 0 }
	e1 := start(t, w, newRedisStore(t, mr), unlimited)

	post := func(e *env, actor, priority, id string) {
		t.Helper()
		resp, body := e.do(t, "POST", "/work", actor, "from "+id, ModeHeader, "async", RequestIDHeader, id, PriorityHeader, priority)
		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("%s: %d %q", id, resp.StatusCode, body)
		}
	}
	post(e1, "ns/first", "0", "first")
	<-w.arrived // "first" is with its actor
	post(e1, "ns/low", "1", "low")
	post(e1, "ns/high", "5", "high")
	post(e1, "ns/mid", "3", "mid")

	// Shut down with one request in flight and three queued. The in-flight
	// one completes; the queued ones stay in Redis.
	stopped := make(chan struct{})
	go func() {
		e1.stop()
		close(stopped)
	}()
	eventually(t, "drain", func() bool { return depth(e1) == 0 })
	close(hold)
	<-stopped

	w.setHold(nil)
	e2 := start(t, w, newRedisStore(t, mr), unlimited)
	requeued, settled, err := e2.gw.Recover(context.Background())
	if err != nil || requeued != 3 || settled != 0 {
		t.Fatalf("Recover = %d requeued, %d settled, %v; want 3, 0", requeued, settled, err)
	}
	if got := []string{<-w.arrived, <-w.arrived, <-w.arrived}; got[0] != "ns/high" || got[1] != "ns/mid" || got[2] != "ns/low" {
		t.Errorf("recovered delivery order = %v, want high, mid, low", got)
	}
	for _, id := range []string{"first", "low", "high", "mid"} {
		resp, body := e2.do(t, "GET", RequestsPath+id+"?wait=5s", "", "")
		if resp.StatusCode != http.StatusCreated || body != "POST /work from "+id {
			t.Errorf("%s after restart: %d %q", id, resp.StatusCode, body)
		}
	}
}

// A request that was with its actor when the process died is not delivered
// a second time: the actor may already have acted on it.
func TestRecoveryOfInterruptedRequest(t *testing.T) {
	mr := miniredis.RunT(t)
	st := newRedisStore(t, mr)
	ctx := context.Background()
	st.Put(ctx, &store.Record{
		ID: "r", Queue: "main", Actor: sched.ActorRef{Atespace: "ns", Name: "a"}, Enqueued: time.Now(),
		Method: "POST", URI: "/", Body: []byte("x"),
	})
	st.SetRunning(ctx, "r")

	w := newWorld(t)
	e := start(t, w, st, nil)
	requeued, settled, err := e.gw.Recover(ctx)
	if err != nil || requeued != 0 || settled != 1 {
		t.Fatalf("Recover = %d requeued, %d settled, %v; want 0, 1", requeued, settled, err)
	}
	resp, _ := e.do(t, "GET", RequestsPath+"r", "", "")
	if resp.Header.Get(OutcomeHeader) != "interrupted" || resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("outcome %q status %d, want interrupted 503", resp.Header.Get(OutcomeHeader), resp.StatusCode)
	}
	if len(w.log()) != 0 {
		t.Errorf("interrupted request was redelivered: %v", w.log())
	}
}

// A stored request whose queue has since been removed is settled, not lost.
func TestRecoveryOfRequestForRemovedQueue(t *testing.T) {
	mr := miniredis.RunT(t)
	st := newRedisStore(t, mr)
	ctx := context.Background()
	st.Put(ctx, &store.Record{ID: "r", Queue: "gone", Actor: sched.ActorRef{Atespace: "ns", Name: "a"}, Enqueued: time.Now(), Method: "GET", URI: "/"})
	e := start(t, newWorld(t), st, nil)
	if _, settled, err := e.gw.Recover(ctx); err != nil || settled != 1 {
		t.Fatalf("settled = %d, %v", settled, err)
	}
	if resp, _ := e.do(t, "GET", RequestsPath+"r", "", ""); resp.Header.Get(OutcomeHeader) != "unrouted" {
		t.Errorf("outcome = %q, want unrouted", resp.Header.Get(OutcomeHeader))
	}
}

func TestAdminEndpoints(t *testing.T) {
	e := start(t, newWorld(t), nil, nil)
	e.do(t, "GET", "/", "ns/a", "")
	admin := httptest.NewServer(e.gw.AdminHandler())
	defer admin.Close()
	get := func(path string) (int, string) {
		resp, err := http.Get(admin.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	if code, _ := get("/healthz"); code != 200 {
		t.Errorf("/healthz = %d", code)
	}
	if code, body := get("/metrics"); code != 200 ||
		!strings.Contains(body, `atequeue_requests_total{outcome="dispatched",queue="main"} 1`) ||
		!strings.Contains(body, `atequeue_resumes_total{queue="main"} 1`) ||
		!strings.Contains(body, `atequeue_workers{pool="ns/main",state="idle"}`) {
		t.Errorf("/metrics = %d\n%s", code, body)
	}
	if code, body := get("/statusz"); code != 200 || !strings.Contains(body, `"Name": "main"`) || !strings.Contains(body, `"Name": "ns/main"`) {
		t.Errorf("/statusz = %d %s", code, body)
	}
	e.gw.SetReady(false)
	if code, _ := get("/readyz"); code != http.StatusServiceUnavailable {
		t.Errorf("/readyz while draining = %d", code)
	}
}
