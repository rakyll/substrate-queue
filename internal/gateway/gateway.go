// Package gateway is the HTTP front door of atequeue. It queues each request
// addressed to an actor, and once the scheduler has resumed the actor and it
// is the request's turn, proxies it through the Substrate router and streams
// the response back.
package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/rakyll/substrate-queue/internal/sched"
)

const (
	// TargetActorHeader names the actor a request is for, as
	// "<atespace>/<actor>". It is the header the Substrate router routes on.
	TargetActorHeader = "ate-target-actor"
	// PriorityHeader asks for a priority from MinPriority to MaxPriority;
	// values outside are clamped. Queues with the priority policy serve the
	// highest first.
	PriorityHeader = "ate-queue-priority"
	// TimeoutHeader caps how long the request may be queued: a Go duration
	// ("1.5s") or a number of seconds. It can only shorten the queue's
	// maxWait. A gRPC call's own deadline (grpc-timeout) caps the wait too.
	TimeoutHeader = "ate-queue-timeout"

	// QueueHeader names the queue a request joins. A request without it
	// joins the default queue, the first one configured. The response
	// carries it too, naming the queue that held the request.
	QueueHeader = "ate-queue"
	// WaitHeader reports, on the response, the milliseconds spent queued.
	WaitHeader = "ate-queue-wait-ms"

	// DefaultMaxBufferedBody is the default for Options.MaxBufferedBody.
	DefaultMaxBufferedBody = 256 << 10
	// DefaultMaxSpool is the default for Options.MaxSpool.
	DefaultMaxSpool = 1 << 30

	// MinPriority and MaxPriority bound what a client may ask for. Clients
	// are not authenticated, so the range is fixed rather than trusted.
	MinPriority = 0
	MaxPriority = 9
)

// unsupported lists headers that ask for something atequeue used to do. They
// are refused rather than ignored: a client that sends one relies on an early
// answer, or on a repeated request not running twice.
var unsupported = []string{"ate-queue-mode", "ate-queue-request-id"}

// Options configures a Server.
type Options struct {
	Scheduler *sched.Scheduler
	// Queues names the scheduler's queues; the first is the default.
	Queues []string
	// RouterURL is the Substrate router (atenet-router) to deliver through.
	RouterURL *url.URL
	// MaxBufferedBody is how much of a request body is kept in memory while
	// the request is queued. net/http only notices an HTTP/1 client hanging
	// up if the request body is being read, or has been. Zero uses
	// DefaultMaxBufferedBody; negative leaves bodies unread until delivery.
	MaxBufferedBody int64
	// MaxSpool bounds the temporary files, for all requests together, that
	// hold the rest of larger bodies. A request that has to wait when there is
	// no room for its body is refused, as its client hanging up would go
	// unnoticed. Zero uses DefaultMaxSpool; negative uses no files.
	MaxSpool int64
	// Transport carries requests to the router; nil uses a default that
	// speaks HTTP/2 to the router for gRPC calls.
	Transport http.RoundTripper
	Log       *slog.Logger
	// Registry receives the gateway's metrics; nil uses a private registry.
	Registry *prometheus.Registry
}

// Server queues and proxies requests.
type Server struct {
	sched   *sched.Scheduler
	queues  map[string]bool
	deflt   string
	router  *url.URL
	proxy   *httputil.ReverseProxy
	maxBody int64
	disk    *diskBudget
	log     *slog.Logger
	reg     *prometheus.Registry
	ready   atomic.Bool

	requests *prometheus.CounterVec
	wait     *prometheus.HistogramVec
}

// New builds a Server.
func New(o Options) (*Server, error) {
	if o.Scheduler == nil || o.RouterURL == nil {
		return nil, errors.New("gateway: scheduler and router URL are required")
	}
	if len(o.Queues) == 0 {
		return nil, errors.New("gateway: no queues")
	}
	if o.RouterURL.Scheme != "http" && o.RouterURL.Scheme != "https" {
		return nil, fmt.Errorf("gateway: router URL %q must be http or https", o.RouterURL)
	}
	if o.Log == nil {
		o.Log = slog.Default()
	}
	if o.Registry == nil {
		o.Registry = prometheus.NewRegistry()
	}
	if o.MaxBufferedBody == 0 {
		o.MaxBufferedBody = DefaultMaxBufferedBody
	}
	if o.MaxSpool == 0 {
		o.MaxSpool = DefaultMaxSpool
	}
	if o.Transport == nil {
		o.Transport = newRouterTransport(o.RouterURL)
	}
	s := &Server{
		sched:   o.Scheduler,
		queues:  map[string]bool{},
		deflt:   o.Queues[0],
		maxBody: o.MaxBufferedBody,
		disk:    &diskBudget{max: o.MaxSpool, grace: refuseGrace, log: o.Log},
		log:     o.Log,
		reg:     o.Registry,
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "atequeue_requests_total",
			Help: "Requests handled, by queue and outcome.",
		}, []string{"queue", "outcome"}),
		wait: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "atequeue_queue_wait_seconds",
			Help:    "Time requests spent queued before being handed to their actor.",
			Buckets: prometheus.ExponentialBuckets(0.005, 2, 14),
		}, []string{"queue"}),
	}
	for _, q := range o.Queues {
		s.queues[q] = true
	}
	s.ready.Store(true)
	router := o.RouterURL
	s.router = router
	s.proxy = &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(router)
			pr.Out.Host = pr.In.Host
			pr.SetXForwarded()
			pr.Out.Header.Del(PriorityHeader)
			pr.Out.Header.Del(TimeoutHeader)
			pr.Out.Header.Del(QueueHeader)
		},
		Transport: o.Transport,
		// Actors stream (SSE, chunked tool output); never hold bytes back.
		FlushInterval:  -1,
		ModifyResponse: grpcStatusToTrailers,
		BufferPool:     copyBuffers{},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if r.Context().Err() != nil {
				return // the client left; nobody to tell
			}
			s.log.Warn("delivery failed", "actor", r.Header.Get(TargetActorHeader), "err", err)
			fail(w, r, http.StatusBadGateway, "actor unreachable through the router")
		},
	}
	if err := o.Registry.Register(s.requests); err != nil {
		return nil, err
	}
	if err := o.Registry.Register(s.wait); err != nil {
		return nil, err
	}
	if err := o.Registry.Register(statsCollector{o.Scheduler}); err != nil {
		return nil, err
	}
	return s, nil
}

// copyBuffers recycles the buffers the proxy copies response bodies through;
// without a pool it allocates a fresh 32 KiB one for every request.
type copyBuffers struct{}

var copyBufferPool = sync.Pool{New: func() any { return new([32 << 10]byte) }}

func (copyBuffers) Get() []byte { return copyBufferPool.Get().(*[32 << 10]byte)[:] }

func (copyBuffers) Put(b []byte) {
	if cap(b) >= 32<<10 {
		copyBufferPool.Put((*[32 << 10]byte)(b[:32<<10]))
	}
}

// SetReady controls what /readyz reports.
func (s *Server) SetReady(ready bool) { s.ready.Store(ready) }

var dnsLabel = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)

// ParseTargetActor parses a TargetActorHeader value.
func ParseTargetActor(v string) (sched.ActorRef, bool) {
	atespace, name, ok := strings.Cut(v, "/")
	if !ok || !dnsLabel.MatchString(atespace) || !dnsLabel.MatchString(name) {
		return sched.ActorRef{}, false
	}
	return sched.ActorRef{Atespace: atespace, Name: name}, true
}

// queue resolves the queue a request names, or the default queue for an
// empty name. It reports false for a queue that does not exist.
func (s *Server) queue(name string) (string, bool) {
	if name == "" {
		return s.deflt, true
	}
	return name, s.queues[name]
}

// spec builds the scheduler's view of a request.
func spec(r *http.Request, actor sched.ActorRef) (sched.Spec, error) {
	sp := sched.Spec{Actor: actor, Priority: MinPriority}
	if v := r.Header.Get(PriorityHeader); v != "" {
		p, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil {
			return sp, fmt.Errorf("%s must be an integer", PriorityHeader)
		}
		sp.Priority = min(max(p, MinPriority), MaxPriority)
	}
	if v := strings.TrimSpace(r.Header.Get(TimeoutHeader)); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			secs, ferr := strconv.ParseFloat(v, 64)
			if ferr != nil {
				return sp, fmt.Errorf("%s must be a duration or a number of seconds", TimeoutHeader)
			}
			d = time.Duration(secs * float64(time.Second))
		}
		if d <= 0 {
			return sp, fmt.Errorf("%s must be positive", TimeoutHeader)
		}
		sp.Timeout = d
	}
	if v := r.Header.Get("Grpc-Timeout"); v != "" && isGRPC(r) {
		// The call's deadline covers the queue wait as well.
		if d, ok := parseGRPCTimeout(v); ok && (sp.Timeout == 0 || d < sp.Timeout) {
			sp.Timeout = max(d, time.Nanosecond)
		}
	}
	return sp, nil
}

// readsAhead reports whether r's body has to be read while r is queued for a
// client that hangs up to be noticed. An HTTP/2 stream reports its own
// cancellation; only HTTP/1 needs this.
func (s *Server) readsAhead(r *http.Request) bool {
	return r.ProtoMajor == 1 && r.Body != nil && r.Body != http.NoBody && s.maxBody >= 0
}

// buffer reads a body known to be small into memory. Others are spooled.
func (s *Server) buffer(r *http.Request) error {
	if !s.readsAhead(r) || r.ContentLength <= 0 || r.ContentLength > s.maxBody {
		return nil
	}
	buf, err := io.ReadAll(r.Body)
	if err != nil {
		return err
	}
	r.Body = bufferedBody{bytes.NewReader(buf)}
	return nil
}

type bufferedBody struct{ *bytes.Reader }

func (bufferedBody) Close() error { return nil }

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	actor, ok := ParseTargetActor(r.Header.Get(TargetActorHeader))
	if !ok {
		s.requests.WithLabelValues("", "invalid").Inc()
		fail(w, r, http.StatusNotFound, "invalid actor reference: set "+TargetActorHeader+" to <atespace>/<actor>")
		return
	}
	queue, ok := s.queue(strings.TrimSpace(r.Header.Get(QueueHeader)))
	if !ok {
		// The client's queue name is not used as a metric label.
		s.requests.WithLabelValues("", "unrouted").Inc()
		fail(w, r, http.StatusNotFound, "unknown queue in "+QueueHeader)
		return
	}
	sp, err := spec(r, actor)
	if err != nil {
		s.requests.WithLabelValues(queue, "invalid").Inc()
		fail(w, r, http.StatusBadRequest, err.Error())
		return
	}
	for _, h := range unsupported {
		if r.Header.Get(h) != "" {
			s.requests.WithLabelValues(queue, "invalid").Inc()
			fail(w, r, http.StatusNotImplemented, h+" is not supported")
			return
		}
	}
	if err := s.buffer(r); err != nil {
		s.requests.WithLabelValues(queue, "canceled").Inc()
		fail(w, r, http.StatusBadRequest, "reading request body failed")
		return
	}

	lease, r, finish, err := s.awaitTurn(w, r, queue, sp)
	defer finish()
	if lease == nil {
		finish()
		code, outcome, msg := describe(actor, err)
		s.requests.WithLabelValues(queue, outcome).Inc()
		w.Header().Set(QueueHeader, queue)
		if errors.Is(err, errNoRoom) {
			// Answer without waiting for the rest of the body.
			http.NewResponseController(w).EnableFullDuplex()
			w.Header().Set("Connection", "close")
		}
		fail(w, r, code, msg)
		return
	}
	defer lease.Release()

	s.wait.WithLabelValues(queue).Observe(lease.Wait.Seconds())
	s.requests.WithLabelValues(queue, "dispatched").Inc()
	w.Header().Set(QueueHeader, lease.Queue)
	w.Header().Set(WaitHeader, strconv.FormatInt(lease.Wait.Milliseconds(), 10))
	// The canonical form, so the router sees exactly the actor that was queued.
	r.Header.Set(TargetActorHeader, actor.String())
	if isGRPC(r) {
		// Hand the actor what is left of the call's deadline.
		if d, ok := parseGRPCTimeout(r.Header.Get("Grpc-Timeout")); ok {
			r.Header.Set("Grpc-Timeout", formatGRPCTimeout(d-lease.Wait))
		}
		r = withHTTP2(r)
	}
	// An actor may answer before the upload ends. Without this, net/http holds
	// the answer back until it has read the rest. HTTP/2 needs no asking.
	http.NewResponseController(w).EnableFullDuplex()
	s.proxy.ServeHTTP(w, r)
}

// awaitTurn queues r until it may be delivered, reading its body ahead if need
// be. It returns the request to deliver. finish must be called once that is
// done, and may be called again.
func (s *Server) awaitTurn(w http.ResponseWriter, r *http.Request, queue string, sp sched.Spec) (*sched.Lease, *http.Request, func(), error) {
	ticket, err := s.sched.Submit(queue, sp)
	if err != nil {
		return nil, r, func() {}, err
	}
	// A body that buffer has read is not the connection's any more.
	if _, buffered := r.Body.(bufferedBody); buffered || !s.readsAhead(r) {
		lease, err := ticket.Wait(r.Context())
		return lease, r, func() {}, err
	}
	ctx, cancel := context.WithCancel(r.Context())
	refuse := func() bool { return ticket.Refuse(errNoRoom) }
	body := newSpool(w, r, s.maxBody, s.disk, cancel, refuse)
	finish := sync.OnceFunc(func() {
		body.finish()
		cancel()
	})
	lease, err := ticket.Wait(ctx)
	if lease == nil {
		return nil, r, finish, err
	}
	if ctx.Err() != nil {
		// The client left just as its turn came.
		lease.Release()
		return nil, r, finish, ctx.Err()
	}
	body.deliver()
	// A copy: the server goes on using the original.
	r = r.WithContext(ctx)
	r.Body = body
	return lease, r, finish, nil
}

// errNoRoom fails a request that has to wait but whose body cannot be kept.
var errNoRoom = errors.New("no room for the request body")

// refuseGrace is short, but enough for requests that hardly have to wait.
const refuseGrace = 100 * time.Millisecond

// statusClientClosedRequest is the de facto code for a client that hung up.
const statusClientClosedRequest = 499

// describe maps a scheduler error to a status, a metric outcome and a body.
// Bodies stay generic: control-plane error text is logged, not sent to clients.
func describe(actor sched.ActorRef, err error) (int, string, string) {
	var re *sched.ResumeError
	switch {
	case errors.Is(err, sched.ErrQueueFull):
		return http.StatusTooManyRequests, "rejected", "queue full"
	case errors.Is(err, errNoRoom):
		return http.StatusTooManyRequests, "rejected", "no room to hold the request body while it waits"
	case errors.Is(err, sched.ErrEvicted):
		return http.StatusServiceUnavailable, "evicted", "displaced from the queue by higher-ranked requests"
	case errors.Is(err, sched.ErrExpired):
		return http.StatusGatewayTimeout, "expired", "timed out waiting in the queue"
	case errors.Is(err, sched.ErrQueueConflict):
		return http.StatusConflict, "conflict", fmt.Sprintf("actor %s has requests waiting in another queue; an actor is served from one queue at a time", actor)
	case errors.Is(err, sched.ErrClosed):
		return http.StatusServiceUnavailable, "closed", "queue shutting down"
	case errors.As(err, &re):
		switch status.Code(re.Err) {
		case codes.NotFound:
			return http.StatusNotFound, "resume_failed", fmt.Sprintf("actor %s not found", actor)
		case codes.DeadlineExceeded:
			return http.StatusGatewayTimeout, "resume_failed", fmt.Sprintf("actor %s took too long to resume", actor)
		default:
			return http.StatusServiceUnavailable, "resume_failed", fmt.Sprintf("actor %s unavailable", actor)
		}
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return statusClientClosedRequest, "canceled", "client closed request"
	default:
		return http.StatusInternalServerError, "error", "internal error"
	}
}

// AdminHandler serves /healthz, /readyz, /metrics and /statusz.
func (s *Server) AdminHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok\n") })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !s.ready.Load() {
			http.Error(w, "draining", http.StatusServiceUnavailable)
			return
		}
		io.WriteString(w, "ok\n")
	})
	mux.Handle("/metrics", promhttp.HandlerFor(s.reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("/statusz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		enc.Encode(map[string]any{"queues": s.sched.Stats(), "pools": s.sched.PoolStats()})
	})
	return mux
}
