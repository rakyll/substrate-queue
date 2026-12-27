package gateway

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"

	"github.com/rakyll/substrate-queue/internal/sched"
)

// These benchmarks put the gateway between a real client and a real server on
// loopback, with actors that resume and suspend instantly. They measure what
// the gateway adds to a request, not what Substrate costs.

type nopLC struct{}

func (nopLC) Resume(context.Context, sched.ActorRef, string, sched.ReleaseMode) error { return nil }
func (nopLC) Release(context.Context, sched.ActorRef, sched.ReleaseMode) error        { return nil }

const benchActorCount = 256

// benchGateway serves a gateway with 64 workers in front of backendURL.
func benchGateway(b *testing.B, backendURL string) string {
	b.Helper()
	policy, err := sched.NewPolicy(sched.PolicyPriority)
	if err != nil {
		b.Fatal(err)
	}
	log := slog.New(slog.DiscardHandler)
	s, err := sched.New(sched.Config{PoolSizes: map[string]int{"p": 64}, Queues: []sched.QueueConfig{{Name: "main", Pool: "p", Policy: policy}}}, nopLC{}, log)
	if err != nil {
		b.Fatal(err)
	}
	u, _ := url.Parse(backendURL)
	gw, err := New(Options{Scheduler: s, Queues: []string{"main"}, RouterURL: u, Log: log})
	if err != nil {
		b.Fatal(err)
	}
	front := httptest.NewUnstartedServer(gw)
	front.Config.Protocols = ServerProtocols()
	front.Start()
	b.Cleanup(func() {
		s.Drain()
		front.Close()
		gw.Close(context.Background())
		s.Close(context.Background())
	})
	return front.URL
}

func benchBackend(b *testing.B) string {
	b.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		io.WriteString(w, "ok")
	}))
	b.Cleanup(srv.Close)
	return srv.URL
}

// benchHTTP posts small requests at target from parallel clients.
func benchHTTP(b *testing.B, target string, header func(n uint64, h http.Header)) {
	b.Helper()
	client := &http.Client{Transport: &http.Transport{MaxIdleConns: 1024, MaxIdleConnsPerHost: 1024}}
	b.Cleanup(client.CloseIdleConnections)
	var next atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			n := next.Add(1)
			req, _ := http.NewRequest("POST", target+"/work", strings.NewReader(`{"n":1}`))
			req.Header.Set(TargetActorHeader, fmt.Sprintf("bench/a%d", n%benchActorCount))
			if header != nil {
				header(n, req.Header)
			}
			resp, err := client.Do(req)
			if err != nil {
				b.Error(err)
				return
			}
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				b.Errorf("status %d", resp.StatusCode)
				return
			}
		}
	})
}

// The same request straight to the backend: the baseline the gateway
// benchmarks are read against.
func BenchmarkHTTPDirect(b *testing.B) {
	benchHTTP(b, benchBackend(b), nil)
}

// A request queued, dispatched and proxied.
func BenchmarkHTTPProxy(b *testing.B) {
	benchHTTP(b, benchGateway(b, benchBackend(b)), nil)
}

// A durable request: stored (in memory), delivered detached from the
// connection, its result stored and then returned.
func BenchmarkHTTPDurable(b *testing.B) {
	benchHTTP(b, benchGateway(b, benchBackend(b)), func(n uint64, h http.Header) {
		h.Set(RequestIDHeader, fmt.Sprintf("bench-%d-%d", b.N, n))
	})
}

func benchGRPCBackend(b *testing.B) string {
	b.Helper()
	srv := grpc.NewServer()
	hs := health.NewServer()
	healthpb.RegisterHealthServer(srv, hs)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	go srv.Serve(lis)
	b.Cleanup(srv.Stop)
	return lis.Addr().String()
}

func benchGRPC(b *testing.B, addr string) {
	b.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { conn.Close() })
	client := healthpb.NewHealthClient(conn)
	var next atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			ctx := metadata.AppendToOutgoingContext(context.Background(),
				TargetActorHeader, fmt.Sprintf("bench/a%d", next.Add(1)%benchActorCount))
			if _, err := client.Check(ctx, &healthpb.HealthCheckRequest{}); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

// A unary gRPC call straight to the backend.
func BenchmarkGRPCDirect(b *testing.B) {
	benchGRPC(b, benchGRPCBackend(b))
}

// A unary gRPC call queued, dispatched and proxied over HTTP/2.
func BenchmarkGRPCProxy(b *testing.B) {
	front := benchGateway(b, "http://"+benchGRPCBackend(b))
	benchGRPC(b, strings.TrimPrefix(front, "http://"))
}
