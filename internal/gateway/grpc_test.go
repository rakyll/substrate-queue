package gateway

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/reflection"
	reflectpb "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
)

// grpcWorld puts a real gRPC server where the router and actor would be. The
// health service gives a unary and a server-streaming method, the reflection
// service a bidirectional one. Calls for actors that are not resumed fail.
type grpcWorld struct {
	*world
	// deadlines receives how long each call had left when it reached the actor.
	deadlines chan time.Duration
}

func newGRPCWorld(t *testing.T) *grpcWorld {
	g := &grpcWorld{world: newWorld(t), deadlines: make(chan time.Duration, 16)}
	check := func(ctx context.Context) error {
		md, _ := metadata.FromIncomingContext(ctx)
		actor := strings.Join(md.Get(TargetActorHeader), "")
		g.mu.Lock()
		running := g.running[actor]
		g.mu.Unlock()
		if !running {
			return status.Errorf(codes.FailedPrecondition, "actor %q is not running", actor)
		}
		if len(md.Get(PriorityHeader))+len(md.Get(QueueHeader))+len(md.Get(TimeoutHeader)) > 0 {
			return status.Error(codes.Internal, "queue control metadata reached the actor")
		}
		if dl, ok := ctx.Deadline(); ok {
			g.deadlines <- time.Until(dl)
		}
		g.arrived <- actor
		return nil
	}
	srv := grpc.NewServer(
		grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
			if err := check(ctx); err != nil {
				return nil, err
			}
			g.mu.Lock()
			hold := g.hold
			g.mu.Unlock()
			if hold != nil {
				select {
				case <-hold:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return h(ctx, req)
		}),
		grpc.StreamInterceptor(func(s any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, h grpc.StreamHandler) error {
			if err := check(ss.Context()); err != nil {
				return err
			}
			return h(s, ss)
		}),
	)
	hs := health.NewServer()
	hs.SetServingStatus("svc", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(srv, hs)
	reflection.Register(srv)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	g.url = "http://" + lis.Addr().String()
	return g
}

func dial(t *testing.T, e *env) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(strings.TrimPrefix(e.front.URL, "http://"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

func forActor(actor string, kv ...string) context.Context {
	return metadata.AppendToOutgoingContext(context.Background(), append([]string{TargetActorHeader, actor}, kv...)...)
}

func TestGRPCUnary(t *testing.T) {
	g := newGRPCWorld(t)
	e := start(t, g.world, nil, nil)
	client := healthpb.NewHealthClient(dial(t, e))

	var hdr metadata.MD
	resp, err := client.Check(forActor("ns/a", PriorityHeader, "5"), &healthpb.HealthCheckRequest{Service: "svc"}, grpc.Header(&hdr))
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Errorf("status = %v", resp.GetStatus())
	}
	if got := hdr.Get(QueueHeader); len(got) != 1 || got[0] != "main" {
		t.Errorf("%s response metadata = %v", QueueHeader, got)
	}
	eventually(t, "suspend", func() bool {
		l := e.log()
		return len(l) == 2 && l[0] == "resume a" && l[1] == "suspend a"
	})

	// The actor's own error reaches the client as it was sent.
	_, err = client.Check(forActor("ns/a"), &healthpb.HealthCheckRequest{Service: "unknown"})
	if status.Code(err) != codes.NotFound {
		t.Errorf("actor error = %v, want NotFound from the health service", err)
	}
}

func TestGRPCServerStream(t *testing.T) {
	g := newGRPCWorld(t)
	e := start(t, g.world, nil, nil)
	ctx, cancel := context.WithCancel(forActor("ns/a"))
	defer cancel()
	stream, err := healthpb.NewHealthClient(dial(t, e)).Watch(ctx, &healthpb.HealthCheckRequest{Service: "svc"})
	if err != nil {
		t.Fatal(err)
	}
	msg, err := stream.Recv()
	if err != nil || msg.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("first message = %v, %v", msg, err)
	}
	// The stream is open, so the actor stays resumed.
	time.Sleep(30 * time.Millisecond)
	if l := e.log(); len(l) != 1 {
		t.Fatalf("events with the stream open = %v", l)
	}
	cancel()
	eventually(t, "suspend after the stream ends", func() bool { return len(e.log()) == 2 })
}

func TestGRPCBidiStream(t *testing.T) {
	g := newGRPCWorld(t)
	e := start(t, g.world, nil, nil)
	stream, err := reflectpb.NewServerReflectionClient(dial(t, e)).ServerReflectionInfo(forActor("ns/a"))
	if err != nil {
		t.Fatal(err)
	}
	// Two round trips on one stream: each reply arrives before the next
	// request is sent, which only works if both directions flow at once.
	for range 2 {
		if err := stream.Send(&reflectpb.ServerReflectionRequest{
			MessageRequest: &reflectpb.ServerReflectionRequest_ListServices{},
		}); err != nil {
			t.Fatal(err)
		}
		resp, err := stream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if n := len(resp.GetListServicesResponse().GetService()); n < 2 {
			t.Fatalf("listed %d services, want health and reflection", n)
		}
	}
	stream.CloseSend()
	if _, err := stream.Recv(); err != io.EOF {
		t.Fatalf("after CloseSend: %v, want EOF", err)
	}
	eventually(t, "suspend", func() bool { return len(e.log()) == 2 })
}

// What the queue itself has to say comes back as a gRPC status.
func TestGRPCQueueErrors(t *testing.T) {
	g := newGRPCWorld(t)
	hold := make(chan struct{})
	g.setHold(hold)
	e := start(t, g.world, nil, nil)
	client := healthpb.NewHealthClient(dial(t, e))
	req := &healthpb.HealthCheckRequest{Service: "svc"}

	for _, tc := range []struct {
		name string
		ctx  context.Context
		want codes.Code
	}{
		{"no actor", context.Background(), codes.NotFound},
		{"unknown queue", forActor("ns/a", QueueHeader, "nope"), codes.NotFound},
		{"bad priority", forActor("ns/a", PriorityHeader, "high"), codes.InvalidArgument},
		{"durable", forActor("ns/a", ModeHeader, "async"), codes.Unimplemented},
		{"resume fails", forActor("ns/missing"), codes.NotFound},
	} {
		if _, err := client.Check(tc.ctx, req); status.Code(err) != tc.want {
			t.Errorf("%s: %v, want %s", tc.name, err, tc.want)
		}
	}

	// Fill the worker and the queue (maxDepth 2), then overflow and time out.
	errs := make(chan error, 3)
	go func() { _, err := client.Check(forActor("ns/blocker"), req); errs <- err }()
	<-g.arrived
	for _, a := range []string{"ns/q1", "ns/q2"} {
		go func() { _, err := client.Check(forActor(a), req); errs <- err }()
	}
	eventually(t, "queue full", func() bool { return depth(e) == 2 })
	if _, err := client.Check(forActor("ns/extra"), req); status.Code(err) != codes.ResourceExhausted {
		t.Errorf("overflow: %v, want ResourceExhausted", err)
	}
	close(hold)
	for range 3 {
		if err := <-errs; err != nil {
			t.Errorf("queued call: %v", err)
		}
	}
	<-g.arrived // q1
	<-g.arrived // q2

	hold = make(chan struct{})
	g.setHold(hold)
	go func() { _, err := client.Check(forActor("ns/blocker"), req); errs <- err }()
	<-g.arrived
	_, err := client.Check(forActor("ns/late", TimeoutHeader, "50ms"), req)
	if status.Code(err) != codes.DeadlineExceeded || !strings.Contains(status.Convert(err).Message(), "queue") {
		t.Errorf("queue timeout: %v, want DeadlineExceeded from the queue", err)
	}
	close(hold)
	<-errs
}

// A call's deadline bounds its queue wait, and the actor is handed what is
// left of it.
func TestGRPCDeadline(t *testing.T) {
	g := newGRPCWorld(t)
	hold := make(chan struct{})
	g.setHold(hold)
	e := start(t, g.world, nil, nil)
	client := healthpb.NewHealthClient(dial(t, e))
	req := &healthpb.HealthCheckRequest{Service: "svc"}

	done := make(chan error, 1)
	go func() { _, err := client.Check(forActor("ns/blocker"), req); done <- err }()
	<-g.arrived

	// Queued behind the blocker for ~150ms of a 5s deadline.
	ctx, cancel := context.WithTimeout(forActor("ns/a"), 5*time.Second)
	defer cancel()
	go func() { _, err := client.Check(ctx, req); done <- err }()
	eventually(t, "queued", func() bool { return depth(e) == 1 })
	time.Sleep(150 * time.Millisecond)
	close(hold)
	for range 2 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	<-g.arrived // ns/a
	left := <-g.deadlines
	if left > 4900*time.Millisecond || left < 4*time.Second {
		t.Errorf("actor saw %v left of a 5s deadline after ~150ms queued", left)
	}

	// A deadline shorter than the wait ends the wait: the actor is not resumed.
	hold = make(chan struct{})
	g.setHold(hold)
	go func() { _, err := client.Check(forActor("ns/blocker"), req); done <- err }()
	<-g.arrived
	short, cancelShort := context.WithTimeout(forActor("ns/never"), 60*time.Millisecond)
	defer cancelShort()
	if _, err := client.Check(short, req); status.Code(err) != codes.DeadlineExceeded {
		t.Errorf("short deadline: %v", err)
	}
	eventually(t, "dequeued", func() bool { return depth(e) == 0 })
	close(hold)
	<-done
	for _, ev := range e.log() {
		if strings.HasSuffix(ev, " never") {
			t.Errorf("actor resumed for a call that had already timed out: %v", e.log())
		}
	}
}

// Plain HTTP works over HTTP/2 on the same port, and still reaches the
// router over HTTP/1.1.
func TestHTTP2WithoutGRPC(t *testing.T) {
	w := newWorld(t)
	e := start(t, w, nil, nil)
	tr := &http.Transport{Protocols: new(http.Protocols)}
	tr.Protocols.SetUnencryptedHTTP2(true)
	defer tr.CloseIdleConnections()

	req, _ := http.NewRequest("POST", e.front.URL+"/x", strings.NewReader("hi"))
	req.Header.Set(TargetActorHeader, "ns/a")
	resp, err := (&http.Client{Transport: tr}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.ProtoMajor != 2 || resp.StatusCode != http.StatusCreated || string(body) != "POST /x hi" {
		t.Errorf("proto %s, status %d, body %q", resp.Proto, resp.StatusCode, body)
	}
}

func TestGRPCTimeoutCodec(t *testing.T) {
	for in, want := range map[string]time.Duration{
		"5S": 5 * time.Second, "100m": 100 * time.Millisecond, "2H": 2 * time.Hour,
		"7M": 7 * time.Minute, "9u": 9 * time.Microsecond, "3n": 3,
	} {
		if got, ok := parseGRPCTimeout(in); !ok || got != want {
			t.Errorf("parse %q = %v, %v", in, got, ok)
		}
	}
	for _, bad := range []string{"", "5", "S", "5x", "-1S", "123456789S"} {
		if _, ok := parseGRPCTimeout(bad); ok {
			t.Errorf("parse %q succeeded", bad)
		}
	}
	for in, want := range map[time.Duration]string{
		1500 * time.Millisecond: "1500m", time.Microsecond: "1m", 0: "0n", -time.Second: "0n", 200000 * time.Second: "200000S",
	} {
		if got := formatGRPCTimeout(in); got != want {
			t.Errorf("format %v = %q, want %q", in, got, want)
		}
	}
	if got := encodeGRPCMessage("50% done\n"); got != "50%25 done%0A" {
		t.Errorf("encoded message = %q", got)
	}
}
