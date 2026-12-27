package substrate

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/agent-substrate/substrate/pkg/proto/ateapipb"

	"github.com/rakyll/substrate-queue/internal/sched"
)

type fakeAPI struct {
	ateapipb.UnimplementedControlServer
	mu    sync.Mutex
	calls []string
	err   error
	// pages are the pages ListWorkers returns.
	pages [][]*ateapipb.Worker
}

func (f *fakeAPI) record(call string, ref *ateapipb.ObjectRef) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, call+" "+ref.GetAtespace()+"/"+ref.GetName())
	return f.err
}

func (f *fakeAPI) ResumeActor(_ context.Context, in *ateapipb.ResumeActorRequest) (*ateapipb.ResumeActorResponse, error) {
	if err := f.record("resume", in.GetActor()); err != nil {
		return nil, err
	}
	return &ateapipb.ResumeActorResponse{Resumed: true}, nil
}

func (f *fakeAPI) SuspendActor(_ context.Context, in *ateapipb.SuspendActorRequest) (*ateapipb.SuspendActorResponse, error) {
	if err := f.record("suspend", in.GetActor()); err != nil {
		return nil, err
	}
	return &ateapipb.SuspendActorResponse{}, nil
}

func (f *fakeAPI) PauseActor(_ context.Context, in *ateapipb.PauseActorRequest) (*ateapipb.PauseActorResponse, error) {
	if err := f.record("pause", in.GetActor()); err != nil {
		return nil, err
	}
	return &ateapipb.PauseActorResponse{}, nil
}

func (f *fakeAPI) ListWorkers(_ context.Context, in *ateapipb.ListWorkersRequest) (*ateapipb.ListWorkersResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	n := 0
	if in.GetPageToken() != "" {
		n, _ = strconv.Atoi(in.GetPageToken())
	}
	resp := &ateapipb.ListWorkersResponse{}
	if n < len(f.pages) {
		resp.Workers = f.pages[n]
	}
	if n+1 < len(f.pages) {
		resp.NextPageToken = strconv.Itoa(n + 1)
	}
	return resp, nil
}

func (f *fakeAPI) set(err error, pages ...[]*ateapipb.Worker) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err, f.pages = err, pages
}

func testWorker(namespace, pool string, state ateapipb.WorkerState, actors int32) *ateapipb.Worker {
	return &ateapipb.Worker{
		WorkerNamespace: namespace, WorkerPool: pool,
		Status: &ateapipb.WorkerStatus{State: state, Capacity: &ateapipb.WorkerResources{Actors: actors}},
	}
}

func serve(t *testing.T) (*fakeAPI, *Client) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	api := &fakeAPI{}
	srv := grpc.NewServer()
	ateapipb.RegisterControlServer(srv, api)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	c, err := Dial(Options{Addr: lis.Addr().String(), Insecure: true, ResumeTimeout: 5 * time.Second, ReleaseTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return api, c
}

func TestLifecycleCalls(t *testing.T) {
	api, c := serve(t)
	ctx := context.Background()
	a := sched.ActorRef{Atespace: "ns", Name: "a"}
	if err := c.Resume(ctx, a, "ns/pool", sched.ReleaseSuspend); err != nil {
		t.Fatal(err)
	}
	if err := c.Release(ctx, a, sched.ReleaseSuspend); err != nil {
		t.Fatal(err)
	}
	if err := c.Release(ctx, a, sched.ReleasePause); err != nil {
		t.Fatal(err)
	}
	want := []string{"resume ns/a", "suspend ns/a", "pause ns/a"}
	if len(api.calls) != 3 || api.calls[0] != want[0] || api.calls[1] != want[1] || api.calls[2] != want[2] {
		t.Errorf("calls = %v, want %v", api.calls, want)
	}
}

func TestResumeErrorClasses(t *testing.T) {
	api, c := serve(t)
	a := sched.ActorRef{Atespace: "ns", Name: "a"}
	for _, tc := range []struct {
		code     codes.Code
		capacity bool
		retry    bool
	}{
		{codes.ResourceExhausted, true, false},
		{codes.Unavailable, true, false},
		{codes.Aborted, false, true},
		{codes.FailedPrecondition, false, true},
		{codes.NotFound, false, false},
		{codes.PermissionDenied, false, false},
	} {
		api.err = status.Error(tc.code, "boom")
		err := c.Resume(context.Background(), a, "ns/pool", sched.ReleaseSuspend)
		if errors.Is(err, sched.ErrCapacity) != tc.capacity || errors.Is(err, sched.ErrRetry) != tc.retry {
			t.Errorf("%s: classified as %v", tc.code, err)
		}
		// The gRPC status must survive wrapping; the gateway maps it to HTTP.
		if status.Code(err) != tc.code {
			t.Errorf("%s: status code lost, got %s", tc.code, status.Code(err))
		}
	}
}

func TestReleaseErrorClasses(t *testing.T) {
	api, c := serve(t)
	a := sched.ActorRef{Atespace: "ns", Name: "a"}

	api.err = status.Error(codes.NotFound, "gone")
	if err := c.Release(context.Background(), a, sched.ReleaseSuspend); err != nil {
		t.Errorf("releasing a deleted actor: %v, want nil", err)
	}
	api.err = status.Error(codes.Aborted, "conflict")
	if err := c.Release(context.Background(), a, sched.ReleaseSuspend); !errors.Is(err, sched.ErrRetry) {
		t.Errorf("Aborted: %v, want ErrRetry", err)
	}
	api.err = status.Error(codes.FailedPrecondition, "not running")
	if err := c.Release(context.Background(), a, sched.ReleaseSuspend); err == nil || errors.Is(err, sched.ErrRetry) {
		t.Errorf("FailedPrecondition: %v, want a permanent error", err)
	}
}

func TestDialRefusesCredentialsInTheClear(t *testing.T) {
	tok := filepath.Join(t.TempDir(), "token")
	os.WriteFile(tok, []byte("secret"), 0o600)
	if _, err := Dial(Options{Addr: "localhost:1", Insecure: true, TokenFile: tok}); err == nil {
		t.Error("Dial accepted a token over an insecure connection")
	}
	if _, err := Dial(Options{Addr: "localhost:1", TokenFile: filepath.Join(t.TempDir(), "missing")}); err == nil {
		t.Error("Dial accepted a missing token file")
	}
}

func TestPoolSizes(t *testing.T) {
	api, c := serve(t)
	const active, draining = ateapipb.WorkerState_WORKER_STATE_ACTIVE, ateapipb.WorkerState_WORKER_STATE_DRAINING
	api.set(nil,
		[]*ateapipb.Worker{testWorker("ns", "a", active, 1), testWorker("ns", "a", draining, 1), testWorker("other", "a", active, 1)},
		[]*ateapipb.Worker{testWorker("ns", "a", active, 1), testWorker("ns", "big", active, 4)},
	)
	got, err := c.PoolSizes(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if want := map[string]int{"ns/a": 2, "other/a": 1, "ns/big": 4}; !maps.Equal(got, want) {
		t.Errorf("sizes = %v, want %v", got, want)
	}
}

// Changes are reported as they happen, and an unreachable control plane does
// not shrink a pool.
func TestWatchPools(t *testing.T) {
	api, c := serve(t)
	w := testWorker("ns", "a", ateapipb.WorkerState_WORKER_STATE_ACTIVE, 1)
	api.set(nil, []*ateapipb.Worker{w, w})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sizes := make(chan int, 10)
	c.WatchPools(ctx, 5*time.Millisecond, []string{"ns/a"}, func(_ string, n int) { sizes <- n }, slog.New(slog.DiscardHandler))
	select {
	case n := <-sizes:
		if n != 2 {
			t.Fatalf("first size = %d, want 2", n)
		}
	default:
		t.Fatal("WatchPools returned before reporting the pool")
	}

	api.set(status.Error(codes.Unavailable, "down"))
	select {
	case n := <-sizes:
		t.Fatalf("size %d reported while ate-api is down", n)
	case <-time.After(50 * time.Millisecond):
	}
	api.set(nil, []*ateapipb.Worker{w, w, w})
	select {
	case n := <-sizes:
		if n != 3 {
			t.Errorf("size after recovery = %d, want 3", n)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no size reported after recovery")
	}
}
