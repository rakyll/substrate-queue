// Command fakesubstrate stands in for Agent Substrate when trying atequeue on
// a laptop. It serves the two pieces atequeue talks to: the ate-api lifecycle
// RPCs (resume, suspend, pause, list workers) over a worker pool of fixed size, and a router
// that answers requests for actors that are currently resumed, over HTTP/1.1,
// HTTP/2 and gRPC (the standard health service).
//
// GET /_fake/events on the router lists the lifecycle events so far, one per
// line. A request header "fake-work: <duration>" overrides -work-latency for
// that request.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/agent-substrate/substrate/pkg/proto/ateapipb"
)

type fake struct {
	ateapipb.UnimplementedControlServer

	workers       int
	pool          string
	resumeLatency time.Duration
	releaseDelay  time.Duration
	workLatency   time.Duration

	mu      sync.Mutex
	running map[string]bool
	served  map[string]int
	events  []string

	grpc *grpc.Server
}

func (f *fake) event(verb, actor string) {
	f.mu.Lock()
	f.events = append(f.events, verb+" "+actor)
	f.mu.Unlock()
	log.Printf("%-9s %s", verb, actor)
}

func key(ref *ateapipb.ObjectRef) string { return ref.GetAtespace() + "/" + ref.GetName() }

func (f *fake) ResumeActor(_ context.Context, in *ateapipb.ResumeActorRequest) (*ateapipb.ResumeActorResponse, error) {
	k := key(in.GetActor())
	f.mu.Lock()
	if f.running[k] {
		f.mu.Unlock()
		return &ateapipb.ResumeActorResponse{}, nil
	}
	if len(f.running) >= f.workers {
		f.mu.Unlock()
		return nil, status.Error(codes.ResourceExhausted, "no free workers available")
	}
	f.running[k] = true
	f.mu.Unlock()
	time.Sleep(f.resumeLatency)
	f.event("resumed", k)
	return &ateapipb.ResumeActorResponse{Resumed: true}, nil
}

// ListWorkers reports a pool of f.workers workers that hold one actor each.
func (f *fake) ListWorkers(context.Context, *ateapipb.ListWorkersRequest) (*ateapipb.ListWorkersResponse, error) {
	namespace, name, _ := strings.Cut(f.pool, "/")
	resp := &ateapipb.ListWorkersResponse{}
	for range f.workers {
		resp.Workers = append(resp.Workers, &ateapipb.Worker{
			WorkerNamespace: namespace,
			WorkerPool:      name,
			Status: &ateapipb.WorkerStatus{
				State:    ateapipb.WorkerState_WORKER_STATE_ACTIVE,
				Capacity: &ateapipb.WorkerResources{Actors: 1},
			},
		})
	}
	return resp, nil
}

func (f *fake) release(verb string, ref *ateapipb.ObjectRef) {
	time.Sleep(f.releaseDelay)
	f.mu.Lock()
	delete(f.running, key(ref))
	f.mu.Unlock()
	f.event(verb, key(ref))
}

func (f *fake) SuspendActor(_ context.Context, in *ateapipb.SuspendActorRequest) (*ateapipb.SuspendActorResponse, error) {
	f.release("suspended", in.GetActor())
	return &ateapipb.SuspendActorResponse{}, nil
}

func (f *fake) PauseActor(_ context.Context, in *ateapipb.PauseActorRequest) (*ateapipb.PauseActorResponse, error) {
	f.release("paused", in.GetActor())
	return &ateapipb.PauseActorResponse{}, nil
}

// ServeHTTP plays the router and the actor behind it. Unlike the real router
// it does not resume actors itself, so a request that arrives for an actor
// atequeue has not resumed shows up as an error.
func (f *fake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/_fake/events" {
		f.mu.Lock()
		defer f.mu.Unlock()
		for _, e := range f.events {
			fmt.Fprintln(w, e)
		}
		return
	}
	if r.ProtoMajor == 2 && strings.HasPrefix(r.Header.Get("Content-Type"), "application/grpc") {
		f.grpc.ServeHTTP(w, r)
		return
	}
	k := r.Header.Get("ate-target-actor")
	f.mu.Lock()
	running := f.running[k]
	if running {
		f.served[k]++
	}
	n := f.served[k]
	f.mu.Unlock()
	if !running {
		http.Error(w, "actor "+k+" is not running", http.StatusServiceUnavailable)
		return
	}
	work := f.workLatency
	if d, err := time.ParseDuration(r.Header.Get("fake-work")); err == nil {
		work = d
	}
	select {
	case <-time.After(work):
	case <-r.Context().Done():
		return
	}
	fmt.Fprintf(w, "actor %s handled %s %s (request #%d for this actor)\n", k, r.Method, r.URL.RequestURI(), n)
}

func main() {
	apiAddr := flag.String("api-listen", "127.0.0.1:7443", "address of the fake ate-api (plaintext gRPC)")
	routerAddr := flag.String("router-listen", "127.0.0.1:7080", "address of the fake router")
	f := &fake{running: map[string]bool{}, served: map[string]int{}}
	flag.IntVar(&f.workers, "workers", 2, "size of the worker pool")
	flag.StringVar(&f.pool, "worker-pool", "default/workers", "<namespace>/<name> of the worker pool")
	flag.DurationVar(&f.resumeLatency, "resume-latency", 300*time.Millisecond, "time a resume takes")
	flag.DurationVar(&f.releaseDelay, "release-latency", 200*time.Millisecond, "time a suspend or pause takes")
	flag.DurationVar(&f.workLatency, "work-latency", 500*time.Millisecond, "time an actor takes to answer a request")
	flag.Parse()

	lis, err := net.Listen("tcp", *apiAddr)
	if err != nil {
		log.Fatal(err)
	}
	srv := grpc.NewServer()
	ateapipb.RegisterControlServer(srv, f)
	go func() { log.Fatal(srv.Serve(lis)) }()
	// gRPC calls reaching the router are answered by a health service, but
	// only for actors that are resumed.
	f.grpc = grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		k := strings.Join(md.Get("ate-target-actor"), "")
		f.mu.Lock()
		running := f.running[k]
		f.mu.Unlock()
		if !running {
			return nil, status.Errorf(codes.Unavailable, "actor %s is not running", k)
		}
		return h(ctx, req)
	}))
	hs := health.NewServer()
	hs.SetServingStatus("actor", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(f.grpc, hs)

	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	router := &http.Server{Addr: *routerAddr, Handler: f, Protocols: protocols}
	log.Printf("fake ate-api on %s, fake router on %s, %d workers", *apiAddr, *routerAddr, f.workers)
	log.Fatal(router.ListenAndServe())
}
