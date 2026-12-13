package gateway

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/agent-substrate/substrate-queue/internal/sched"
	"github.com/agent-substrate/substrate-queue/internal/store"
)

const (
	// RequestIDHeader names a request. A client that sets it makes the
	// request durable and can use the ID to reattach to it or fetch its
	// result. The gateway sets it on every response to a durable request.
	RequestIDHeader = "ate-queue-request-id"
	// ModeHeader set to "async" makes the gateway answer 202 as soon as the
	// request is queued instead of holding the connection for the response.
	ModeHeader = "ate-queue-mode"
	// OutcomeHeader reports how a durable request ended: "delivered" when
	// the response is the actor's, otherwise why the queue answered.
	OutcomeHeader = "ate-queue-outcome"

	// RequestsPath is where durable requests are looked up and canceled.
	RequestsPath = "/_atequeue/requests/"

	outcomeDelivered = "delivered"
)

var requestID = regexp.MustCompile(`^[A-Za-z0-9._~-]{1,128}$`)

// hopHeaders do not survive being stored and replayed.
var hopHeaders = []string{
	"Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "Proxy-Connection",
	"Te", "Trailer", "Transfer-Encoding", "Upgrade", "Content-Length",
}

// job is a durable request this process is responsible for.
type job struct {
	id    string
	rec   *store.Record
	queue string

	// ready is closed once admission is decided; admitErr says how.
	ready    chan struct{}
	admitErr error
	// prior is set, instead of the fields below, when the ID turned out to
	// belong to a request already stored.
	prior *store.Entry

	ticket  *sched.Ticket
	running atomic.Bool
	// done is closed once result is set. stored is false if the result is
	// only this process's word, as when shutdown left the request queued.
	done   chan struct{}
	result *store.Result
	stored bool
}

// durable runs requests that are detached from their client's connection.
type durable struct {
	srv   *Server
	store store.Store
	cfg   DurableOptions
	http  *http.Client

	// ctx ends when deliveries must be abandoned.
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu   sync.Mutex
	jobs map[string]*job
}

func newDurable(srv *Server, st store.Store, cfg DurableOptions, transport http.RoundTripper) *durable {
	ctx, cancel := context.WithCancel(context.Background())
	return &durable{
		srv:   srv,
		store: st,
		cfg:   cfg.withDefaults(),
		http: &http.Client{
			Transport: transport,
			// A redirect is the actor's answer, not something to follow.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		ctx:    ctx,
		cancel: cancel,
		jobs:   map[string]*job{},
	}
}

func newRequestID() string {
	b := make([]byte, 16)
	rand.Read(b)
	return hex.EncodeToString(b)
}

// serve handles a durable request arriving over HTTP.
func (d *durable) serve(w http.ResponseWriter, r *http.Request, queue string, sp sched.Spec, id string, async bool) {
	if id == "" {
		id = newRequestID()
	} else if !requestID.MatchString(id) {
		d.srv.requests.WithLabelValues(queue, "invalid").Inc()
		http.Error(w, RequestIDHeader+" must be 1-128 characters of A-Z a-z 0-9 . _ ~ -", http.StatusBadRequest)
		return
	}
	w.Header().Set(RequestIDHeader, id)
	w.Header().Set(QueueHeader, queue)

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, d.cfg.MaxBodyBytes))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			d.srv.requests.WithLabelValues(queue, "invalid").Inc()
			http.Error(w, fmt.Sprintf("a durable request body is limited to %d bytes", d.cfg.MaxBodyBytes), http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "reading request body failed", http.StatusBadRequest)
		return
	}
	header := r.Header.Clone()
	for _, h := range hopHeaders {
		header.Del(h)
	}
	for _, h := range []string{RequestIDHeader, ModeHeader, PriorityHeader, TimeoutHeader, QueueHeader} {
		header.Del(h)
	}
	rec := &store.Record{
		ID:       id,
		Queue:    queue,
		Actor:    sp.Actor,
		Priority: sp.Priority,
		Timeout:  sp.Timeout,
		Enqueued: time.Now(),
		Method:   r.Method,
		URI:      r.URL.RequestURI(),
		Host:     r.Host,
		Header:   header,
		Body:     body,
	}

	j := d.admit(r.Context(), rec, queue, sp)
	if j.admitErr != nil {
		code, outcome, msg := describeAdmission(sp.Actor, j.admitErr)
		d.srv.requests.WithLabelValues(queue, outcome).Inc()
		if code == http.StatusTooManyRequests || code == http.StatusServiceUnavailable {
			w.Header().Set("Retry-After", "1")
		}
		http.Error(w, msg, code)
		return
	}
	if j.prior != nil {
		d.writeEntry(w, j.prior)
		return
	}
	if async {
		d.writeState(w, id, stateOf(j), http.StatusAccepted)
		return
	}
	select {
	case <-j.done:
		writeResult(w, id, j.result)
	case <-r.Context().Done():
		// The request stays queued; the client can come back for it by ID.
	}
}

var errPersist = errors.New("persistence unavailable")

func describeAdmission(actor sched.ActorRef, err error) (int, string, string) {
	if errors.Is(err, errPersist) {
		return http.StatusServiceUnavailable, "error", "request could not be persisted"
	}
	return describe(actor, err)
}

// admit queues and stores a new durable request, or finds the request that
// already has its ID. Concurrent arrivals with one ID share one admission.
func (d *durable) admit(ctx context.Context, rec *store.Record, queue string, sp sched.Spec) *job {
	d.mu.Lock()
	if j, ok := d.jobs[rec.ID]; ok {
		d.mu.Unlock()
		<-j.ready
		return j
	}
	j := &job{id: rec.ID, rec: rec, queue: queue, ready: make(chan struct{}), done: make(chan struct{})}
	d.jobs[rec.ID] = j
	d.mu.Unlock()

	reject := func(err error) *job {
		j.admitErr = err
		d.forget(j)
		close(j.ready)
		return j
	}

	prior, err := d.store.Get(ctx, rec.ID)
	if err != nil {
		d.srv.log.Error("reading request from store failed", "id", rec.ID, "err", err)
		return reject(errPersist)
	}
	if prior != nil {
		// Finished earlier, or (not expected while holding the leader lock)
		// queued by another process.
		j.prior = prior
		d.forget(j)
		close(j.ready)
		return j
	}

	sp.Enqueued = rec.Enqueued
	ticket, err := d.srv.sched.Submit(queue, sp)
	if err != nil {
		return reject(err)
	}
	stored, err := d.store.Put(ctx, rec)
	if err != nil || !stored {
		ticket.Cancel()
		if err == nil {
			err = errors.New("request ID appeared concurrently")
		}
		d.srv.log.Error("storing request failed", "id", rec.ID, "err", err)
		return reject(errPersist)
	}
	j.ticket = ticket
	d.srv.requests.WithLabelValues(queue, "accepted").Inc()
	close(j.ready)
	d.wg.Add(1)
	go d.run(j)
	return j
}

func (d *durable) forget(j *job) {
	d.mu.Lock()
	if d.jobs[j.id] == j {
		delete(d.jobs, j.id)
	}
	d.mu.Unlock()
}

// run sees an admitted request through to its result.
func (d *durable) run(j *job) {
	defer d.wg.Done()
	lease, err := j.ticket.Wait(d.ctx)
	if lease == nil {
		if errors.Is(err, sched.ErrClosed) || d.ctx.Err() != nil {
			// Shutting down: the request stays in the store, to be queued
			// again by the next process.
			d.finish(j, queueResult(http.StatusServiceUnavailable, "closed", "queue restarting; the request remains queued"), false)
			return
		}
		code, outcome, msg := describe(j.rec.Actor, err)
		d.finish(j, queueResult(code, outcome, msg), true)
		return
	}
	j.running.Store(true)
	d.srv.wait.WithLabelValues(j.queue).Observe(lease.Wait.Seconds())
	d.srv.requests.WithLabelValues(j.queue, "dispatched").Inc()

	// Nothing is delivered that is not first recorded as running: otherwise
	// a crash would have the next process deliver it a second time.
	if err := d.retry(func(ctx context.Context) error { return d.store.SetRunning(ctx, j.id) }); err != nil {
		lease.Release()
		d.srv.log.Error("marking request running failed; not delivered", "id", j.id, "err", err)
		d.finish(j, queueResult(http.StatusServiceUnavailable, "error", "request could not be persisted; it remains queued"), false)
		return
	}
	res := d.deliver(j.rec)
	lease.Release()
	d.finish(j, res, true)
}

func (d *durable) retry(op func(context.Context) error) error {
	var err error
	for attempt, delay := 0, 100*time.Millisecond; attempt < 3; attempt, delay = attempt+1, delay*3 {
		if attempt > 0 {
			time.Sleep(delay)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err = op(ctx)
		cancel()
		if err == nil {
			return nil
		}
	}
	return err
}

func queueResult(status int, outcome, msg string) *store.Result {
	return &store.Result{
		Outcome:   outcome,
		Status:    status,
		Header:    http.Header{"Content-Type": {"text/plain; charset=utf-8"}},
		Body:      []byte(msg + "\n"),
		Completed: time.Now(),
	}
}

// deliver sends the stored request to its actor through the router.
func (d *durable) deliver(rec *store.Record) *store.Result {
	ctx, cancel := context.WithTimeout(d.ctx, d.cfg.DeliveryTimeout)
	defer cancel()
	target := strings.TrimSuffix(d.srv.router.String(), "/") + rec.URI
	req, err := http.NewRequestWithContext(ctx, rec.Method, target, bytes.NewReader(rec.Body))
	if err != nil {
		return queueResult(http.StatusBadGateway, "delivery_failed", "request could not be rebuilt for delivery")
	}
	req.Header = rec.Header.Clone()
	if req.Header == nil {
		req.Header = http.Header{}
	}
	req.Header.Set(TargetActorHeader, rec.Actor.String())
	req.Host = rec.Host

	resp, err := d.http.Do(req)
	if err != nil {
		d.srv.log.Warn("delivery failed", "id", rec.ID, "actor", rec.Actor.String(), "err", err)
		if errors.Is(err, context.DeadlineExceeded) {
			return queueResult(http.StatusGatewayTimeout, "delivery_failed", "actor did not respond in time")
		}
		return queueResult(http.StatusBadGateway, "delivery_failed", "actor unreachable through the router")
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, d.cfg.MaxResultBytes+1))
	if err != nil {
		d.srv.log.Warn("reading actor response failed", "id", rec.ID, "actor", rec.Actor.String(), "err", err)
		return queueResult(http.StatusBadGateway, "delivery_failed", "actor response was cut short")
	}
	if int64(len(body)) > d.cfg.MaxResultBytes {
		return queueResult(http.StatusBadGateway, "response_too_large",
			fmt.Sprintf("actor response exceeds the %d bytes kept for a durable request", d.cfg.MaxResultBytes))
	}
	header := resp.Header.Clone()
	for _, h := range hopHeaders {
		header.Del(h)
	}
	return &store.Result{Outcome: outcomeDelivered, Status: resp.StatusCode, Header: header, Body: body, Completed: time.Now()}
}

// finish publishes j's result, first to the store when persist is set.
func (d *durable) finish(j *job, res *store.Result, persist bool) {
	if persist {
		err := d.retry(func(ctx context.Context) error { return d.store.Complete(ctx, j.id, res) })
		if err != nil {
			// Waiting clients still get the result; anyone asking later
			// will not find it.
			d.srv.log.Error("storing result failed", "id", j.id, "outcome", res.Outcome, "err", err)
		}
		j.stored = err == nil
		d.srv.requests.WithLabelValues(j.queue, res.Outcome).Inc()
	}
	j.result = res
	d.forget(j)
	close(j.done)
}

// Recover queues again the requests a previous process left unfinished.
func (d *durable) Recover(ctx context.Context) (requeued, closed int, err error) {
	entries, err := d.store.Unfinished(ctx)
	if err != nil {
		return 0, 0, err
	}
	// Hold the workers until everything is back in line; otherwise the first
	// request loaded would be served ahead of better-ranked ones behind it.
	d.srv.sched.Freeze()
	defer d.srv.sched.Thaw()
	for _, e := range entries {
		settle := func(res *store.Result) error {
			closed++
			return d.store.Complete(ctx, e.ID, res)
		}
		var serr error
		switch rec := e.Record; {
		case rec == nil:
			serr = settle(queueResult(http.StatusInternalServerError, "error", "stored request was unreadable"))
		case e.State == store.StateRunning:
			// The actor may already have acted on it; delivering it again
			// is not ours to decide.
			serr = settle(queueResult(http.StatusServiceUnavailable, "interrupted",
				"the queue restarted while this request was with its actor; whether it took effect is unknown"))
		default:
			if !d.srv.queues[rec.Queue] {
				serr = settle(queueResult(http.StatusNotFound, "unrouted", fmt.Sprintf("queue %q no longer exists", rec.Queue)))
				break
			}
			sp := sched.Spec{
				Actor:    rec.Actor,
				Priority: rec.Priority,
				Timeout:  rec.Timeout,
				Enqueued: rec.Enqueued,
			}
			ticket, terr := d.srv.sched.Submit(rec.Queue, sp)
			if terr != nil {
				code, outcome, msg := describe(rec.Actor, terr)
				serr = settle(queueResult(code, outcome, msg))
				break
			}
			j := &job{id: e.ID, rec: rec, queue: rec.Queue, ready: make(chan struct{}), done: make(chan struct{}), ticket: ticket}
			close(j.ready)
			d.mu.Lock()
			d.jobs[e.ID] = j
			d.mu.Unlock()
			requeued++
			d.wg.Add(1)
			go d.run(j)
		}
		if serr != nil {
			return requeued, closed, serr
		}
	}
	return requeued, closed, nil
}

// Close waits for requests in delivery to finish. If ctx ends first their
// deliveries are abandoned.
func (d *durable) Close(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		d.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		d.cancel()
		return nil
	case <-ctx.Done():
		d.cancel()
		<-done
		return ctx.Err()
	}
}

func stateOf(j *job) store.State {
	select {
	case <-j.done:
		return store.StateDone
	default:
	}
	if j.running.Load() {
		return store.StateRunning
	}
	return store.StateQueued
}

// requestStatus is the JSON description of a request that has no result yet.
type requestStatus struct {
	ID       string      `json:"id"`
	State    store.State `json:"state"`
	Location string      `json:"location"`
}

func (d *durable) writeState(w http.ResponseWriter, id string, state store.State, code int) {
	loc := RequestsPath + id
	w.Header().Set(RequestIDHeader, id)
	w.Header().Set("Location", loc)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(requestStatus{ID: id, State: state, Location: loc})
}

func (d *durable) writeEntry(w http.ResponseWriter, e *store.Entry) {
	if e.State == store.StateDone && e.Result != nil {
		writeResult(w, e.ID, e.Result)
		return
	}
	d.writeState(w, e.ID, e.State, http.StatusAccepted)
}

// writeResult replays a stored response.
func writeResult(w http.ResponseWriter, id string, res *store.Result) {
	h := w.Header()
	for k, vs := range res.Header {
		h[k] = append([]string(nil), vs...)
	}
	h.Set(RequestIDHeader, id)
	h.Set(OutcomeHeader, res.Outcome)
	if res.Status == http.StatusTooManyRequests || res.Status == http.StatusServiceUnavailable {
		if res.Outcome != outcomeDelivered {
			h.Set("Retry-After", "1")
		}
	}
	w.WriteHeader(res.Status)
	w.Write(res.Body)
}

// maxStatusWait caps the long-poll on a request's status.
const maxStatusWait = time.Minute

// serveRequests answers GET and DELETE on RequestsPath/<id>.
func (d *durable) serveRequests(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, RequestsPath)
	if !requestID.MatchString(id) {
		http.Error(w, "unknown request", http.StatusNotFound)
		return
	}
	d.mu.Lock()
	j := d.jobs[id]
	d.mu.Unlock()
	if j != nil {
		<-j.ready
		if j.admitErr != nil || j.prior != nil {
			j = nil
		}
	}

	switch r.Method {
	case http.MethodGet, http.MethodHead:
		if j != nil {
			if v := r.URL.Query().Get("wait"); v != "" {
				wait, err := time.ParseDuration(v)
				if err != nil || wait < 0 {
					http.Error(w, "wait must be a duration such as 10s", http.StatusBadRequest)
					return
				}
				t := time.NewTimer(min(wait, maxStatusWait))
				defer t.Stop()
				select {
				case <-j.done:
				case <-t.C:
				case <-r.Context().Done():
					return
				}
			}
			if stateOf(j) != store.StateDone {
				d.writeState(w, id, stateOf(j), http.StatusAccepted)
				return
			}
			if !j.stored {
				writeResult(w, id, j.result)
				return
			}
			// Fall through to the store, which now has the result.
		}
		e, err := d.store.Get(r.Context(), id)
		switch {
		case err != nil:
			d.srv.log.Error("reading request from store failed", "id", id, "err", err)
			http.Error(w, "request store unavailable", http.StatusServiceUnavailable)
		case e == nil:
			http.Error(w, "unknown request", http.StatusNotFound)
		default:
			d.writeEntry(w, e)
		}
	case http.MethodDelete:
		if j == nil {
			e, err := d.store.Get(r.Context(), id)
			switch {
			case err != nil:
				http.Error(w, "request store unavailable", http.StatusServiceUnavailable)
			case e == nil:
				http.Error(w, "unknown request", http.StatusNotFound)
			default:
				http.Error(w, "request already "+string(e.State), http.StatusConflict)
			}
			return
		}
		if !j.ticket.Cancel() {
			http.Error(w, "request already "+string(stateOf(j)), http.StatusConflict)
			return
		}
		<-j.done
		w.Header().Set(RequestIDHeader, id)
		w.WriteHeader(http.StatusNoContent)
	default:
		w.Header().Set("Allow", "GET, HEAD, DELETE")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}
