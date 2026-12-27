// Package e2e runs the real atequeue binary against cmd/fakesubstrate and a
// Redis server, the way it runs in production: separate processes talking
// over the network. Skipped with -short.
package e2e

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

var binDir string

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	dir, err := os.MkdirTemp("", "atequeue-e2e-bin")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer os.RemoveAll(dir)
	binDir = dir
	build := exec.Command("go", "build", "-o", dir+string(filepath.Separator), "../cmd/atequeue", "../cmd/fakesubstrate")
	if out, err := build.CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "building binaries: %v\n%s", err, out)
		return 1
	}
	return m.Run()
}

const config = `
queues:
  - name: main
    workerpool:
      namespace: default
      name: workers
    policy: priority
    maxDepth: 3
    maxWait: 30s
  - name: guest
    workerpool:
      namespace: default
      name: workers
`

// syncBuffer collects a process's output for the failure report.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

// stack is one fake Substrate plus the means to start atequeue against it.
type stack struct {
	t         *testing.T
	apiAddr   string
	routerURL string
	cfgPath   string
	redisURL  string

	queueURL string
	adminURL string
	queue    *exec.Cmd
	logs     *syncBuffer
}

func newStack(t *testing.T, workers int, redisURL string) *stack {
	t.Helper()
	if testing.Short() {
		t.Skip("end-to-end test")
	}
	s := &stack{t: t, apiAddr: freeAddr(t), redisURL: redisURL, logs: &syncBuffer{}}
	routerAddr := freeAddr(t)
	s.routerURL = "http://" + routerAddr
	s.cfgPath = filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(s.cfgPath, []byte(config), 0o600); err != nil {
		t.Fatal(err)
	}
	fake := exec.Command(filepath.Join(binDir, "fakesubstrate"),
		"-api-listen", s.apiAddr, "-router-listen", routerAddr, "-workers", fmt.Sprint(workers),
		"-resume-latency", "20ms", "-release-latency", "20ms", "-work-latency", "20ms")
	fake.Stderr = s.logs
	if err := fake.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		fake.Process.Kill()
		fake.Wait()
		if t.Failed() {
			t.Logf("process output:\n%s", s.logs)
		}
	})
	s.waitHTTP(s.routerURL + "/_fake/events")
	return s
}

// startQueue starts atequeue and waits until it serves.
func (s *stack) startQueue() {
	s.t.Helper()
	listen, admin := freeAddr(s.t), freeAddr(s.t)
	s.queueURL, s.adminURL = "http://"+listen, "http://"+admin
	s.queue = exec.Command(filepath.Join(binDir, "atequeue"),
		"--config", s.cfgPath, "--listen", listen, "--admin-listen", admin,
		"--router-url", s.routerURL, "--ateapi-address", s.apiAddr, "--ateapi-insecure",
		"--shutdown-timeout", "10s")
	s.queue.Env = append(os.Environ(), "ATEQUEUE_REDIS_URL="+s.redisURL)
	s.queue.Stderr = s.logs
	if err := s.queue.Start(); err != nil {
		s.t.Fatal(err)
	}
	cmd := s.queue
	s.t.Cleanup(func() {
		cmd.Process.Kill()
		cmd.Wait()
	})
	s.waitHTTP(s.adminURL + "/readyz")
}

func (s *stack) waitHTTP(url string) {
	s.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		resp, err := http.Get(url)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		if time.Now().After(deadline) {
			s.t.Fatalf("%s not ready: %v", url, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (s *stack) get(url string) string {
	s.t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		s.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return string(b)
}

// events returns the fake's lifecycle events so far.
func (s *stack) events() []string {
	s.t.Helper()
	return strings.Fields(strings.ReplaceAll(strings.TrimSpace(s.get(s.routerURL+"/_fake/events")), " ", ":"))
}

func (s *stack) eventually(what string, cond func() bool) {
	s.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			s.t.Fatalf("timed out waiting for %s; events: %v", what, s.events())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// request sends an actor request through atequeue.
func (s *stack) request(ctx context.Context, actor, body string, hdr ...string) (*http.Response, string, error) {
	req, err := http.NewRequestWithContext(ctx, "POST", s.queueURL+"/work", strings.NewReader(body))
	if err != nil {
		return nil, "", err
	}
	req.Header.Set("ate-target-actor", actor)
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp, string(b), nil
}

// depth reads the main queue's depth from the metrics endpoint.
func (s *stack) depth() string {
	for _, line := range strings.Split(s.get(s.adminURL+"/metrics"), "\n") {
		if strings.HasPrefix(line, `atequeue_queue_depth{queue="main"}`) {
			return strings.TrimSpace(strings.TrimPrefix(line, `atequeue_queue_depth{queue="main"}`))
		}
	}
	return ""
}

func index(events []string, e string) int {
	for i, x := range events {
		if x == e {
			return i
		}
	}
	return -1
}

func TestRequestLifecycle(t *testing.T) {
	s := newStack(t, 2, "")
	s.startQueue()

	resp, body, err := s.request(context.Background(), "demo/a", "hello")
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != 200 || !strings.Contains(body, "actor demo/a handled POST /work") {
		t.Fatalf("got %d %q", resp.StatusCode, body)
	}
	if resp.Header.Get("ate-queue") != "main" || resp.Header.Get("ate-queue-wait-ms") == "" {
		t.Errorf("headers = %v", resp.Header)
	}
	s.eventually("suspend", func() bool { return len(s.events()) == 2 })
	if ev := s.events(); ev[0] != "resumed:demo/a" || ev[1] != "suspended:demo/a" {
		t.Errorf("events = %v", ev)
	}

	// guest shares main's worker pool.
	resp, _, err = s.request(context.Background(), "demo/g", "", "ate-queue", "guest")
	if err != nil || resp.StatusCode != 200 || resp.Header.Get("ate-queue") != "guest" {
		t.Errorf("guest queue: %v %v", resp, err)
	}
	if resp, _, _ := s.request(context.Background(), "demo/a", "", "ate-queue", "nope"); resp.StatusCode != 404 {
		t.Errorf("unknown queue: %d, want 404", resp.StatusCode)
	}
}

// One worker: requests waiting behind a busy actor are served highest priority
// first, and the queue turns requests away once it is full.
func TestPriorityOrderAndOverflow(t *testing.T) {
	s := newStack(t, 1, "")
	s.startQueue()

	var wg sync.WaitGroup
	send := func(actor string, hdr ...string) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if resp, body, err := s.request(context.Background(), actor, "", hdr...); err != nil || resp.StatusCode != 200 {
				t.Errorf("%s: %v %v %q", actor, resp, err, body)
			}
		}()
	}
	send("demo/blocker", "fake-work", "500ms")
	s.eventually("blocker resumed", func() bool { return index(s.events(), "resumed:demo/blocker") >= 0 })
	for i, p := range []string{"2", "8", "5"} {
		send("demo/p"+p, "ate-queue-priority", p)
		s.eventually("request queued", func() bool { return s.depth() == fmt.Sprint(i+1) })
	}
	resp, _, err := s.request(context.Background(), "demo/extra", "")
	if err != nil || resp.StatusCode != http.StatusTooManyRequests {
		t.Errorf("overflow: %v %v, want 429", resp, err)
	}
	wg.Wait()

	ev := s.events()
	p8, p5, p2 := index(ev, "resumed:demo/p8"), index(ev, "resumed:demo/p5"), index(ev, "resumed:demo/p2")
	if !(p8 >= 0 && p8 < p5 && p5 < p2) {
		t.Errorf("resume order wrong, want p8, p5, p2: %v", ev)
	}
	// With one worker pod, each actor is suspended before the next is resumed.
	if index(ev, "suspended:demo/p8") > p5 || index(ev, "suspended:demo/blocker") > p8 {
		t.Errorf("an actor was resumed before the previous one was suspended: %v", ev)
	}
	if index(ev, "resumed:demo/extra") >= 0 {
		t.Errorf("rejected request reached Substrate: %v", ev)
	}
}

func TestGRPC(t *testing.T) {
	s := newStack(t, 1, "")
	s.startQueue()
	conn, err := grpc.NewClient(strings.TrimPrefix(s.queueURL, "http://"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := healthpb.NewHealthClient(conn)
	forActor := func(kv ...string) context.Context {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		t.Cleanup(cancel)
		return metadata.AppendToOutgoingContext(ctx, kv...)
	}

	resp, err := client.Check(forActor("ate-target-actor", "demo/a"), &healthpb.HealthCheckRequest{Service: "actor"})
	if err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("Check = %v, %v", resp, err)
	}
	s.eventually("suspend", func() bool { return index(s.events(), "suspended:demo/a") >= 0 })

	// The actor's own error and the queue's own error both arrive as gRPC statuses.
	if _, err := client.Check(forActor("ate-target-actor", "demo/a"), &healthpb.HealthCheckRequest{Service: "nope"}); status.Code(err) != codes.NotFound {
		t.Errorf("actor error = %v, want NotFound", err)
	}
	if _, err := client.Check(forActor("ate-target-actor", "demo/a", "ate-queue", "nope"), &healthpb.HealthCheckRequest{}); status.Code(err) != codes.NotFound ||
		!strings.Contains(status.Convert(err).Message(), "unknown queue") {
		t.Errorf("queue error = %v, want NotFound: unknown queue", err)
	}
}

// Requests stored in Redis survive the process being killed outright: the
// next process suspends the actor left running and serves what was queued, in
// order.
func TestCrashRecovery(t *testing.T) {
	mr := miniredis.RunT(t)
	s := newStack(t, 1, "redis://"+mr.Addr())
	s.startQueue()

	// An actor mid-request when the process dies...
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.request(ctx, "demo/blocker", "", "fake-work", "30s")
	s.eventually("blocker resumed", func() bool { return index(s.events(), "resumed:demo/blocker") >= 0 })
	// ...and three durable requests waiting behind it.
	for i := 1; i <= 3; i++ {
		resp, body, err := s.request(context.Background(), fmt.Sprintf("demo/job%d", i), fmt.Sprintf("payload %d", i),
			"ate-queue-mode", "async", "ate-queue-request-id", fmt.Sprintf("job-%d", i), "ate-queue-priority", fmt.Sprint(i))
		if err != nil || resp.StatusCode != http.StatusAccepted {
			t.Fatalf("job %d: %v %v %q", i, resp, err, body)
		}
	}

	if err := s.queue.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	s.queue.Wait()
	cancel()
	// The dead process's leader lock runs out.
	mr.FastForward(20 * time.Second)

	s.startQueue()
	for i := 3; i >= 1; i-- {
		resp, err := http.Get(fmt.Sprintf("%s/_atequeue/requests/job-%d?wait=20s", s.queueURL, i))
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 200 || resp.Header.Get("ate-queue-outcome") != "delivered" ||
			!strings.Contains(string(body), fmt.Sprintf("actor demo/job%d handled POST /work", i)) {
			t.Errorf("job %d after restart: %d %q %q", i, resp.StatusCode, resp.Header.Get("ate-queue-outcome"), body)
		}
	}
	ev := s.events()
	j3, j2, j1 := index(ev, "resumed:demo/job3"), index(ev, "resumed:demo/job2"), index(ev, "resumed:demo/job1")
	if !(j3 >= 0 && j3 < j2 && j2 < j1) {
		t.Errorf("recovered order wrong, want job3, job2, job1: %v", ev)
	}
	if sb := index(ev, "suspended:demo/blocker"); sb < 0 || sb > j3 {
		t.Errorf("the actor left running was not suspended before recovery: %v", ev)
	}
}

// SIGTERM lets the request in flight finish, suspends its actor, and exits 0.
func TestGracefulShutdown(t *testing.T) {
	s := newStack(t, 1, "")
	s.startQueue()

	type result struct {
		code int
		err  error
	}
	done := make(chan result, 1)
	go func() {
		resp, _, err := s.request(context.Background(), "demo/a", "", "fake-work", "400ms")
		if err != nil {
			done <- result{0, err}
			return
		}
		done <- result{resp.StatusCode, nil}
	}()
	s.eventually("actor resumed", func() bool { return index(s.events(), "resumed:demo/a") >= 0 })
	time.Sleep(50 * time.Millisecond) // the request is now with the actor

	if err := s.queue.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if r := <-done; r.err != nil || r.code != 200 {
		t.Errorf("in-flight request during shutdown: %d %v", r.code, r.err)
	}
	if err := s.queue.Wait(); err != nil {
		t.Errorf("atequeue exit: %v", err)
	}
	if ev := s.events(); index(ev, "suspended:demo/a") < 0 {
		t.Errorf("actor not suspended at shutdown: %v", ev)
	}
}
