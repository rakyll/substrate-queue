package sched

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"
)

const (
	defaultResumeRetryBudget  = 5 * time.Second
	defaultCapacityBackoffMin = 50 * time.Millisecond
	defaultCapacityBackoffMax = time.Second
	retryDelayMin             = 100 * time.Millisecond
	retryDelayMax             = time.Second
	releaseRetryMax           = 30 * time.Second
)

// Scheduler queues requests and runs the workers that serve them.
type Scheduler struct {
	cfg Config
	lc  Lifecycle
	log *slog.Logger

	// ctx bounds lifecycle calls. It outlives Close's drain so that actors
	// in service are still released, and is canceled when the drain gives up.
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu     sync.Mutex
	queues []*queue
	byName map[string]*queue
	pools  []*pool
	// actors holds every actor that has queued or in-flight requests.
	actors map[ActorRef]*actor
	seq    uint64
	closed bool
	frozen bool
}

type actorState int

const (
	// actorRunnable: waiting in its queue's run queue for a worker.
	actorRunnable actorState = iota
	// actorRunning: held by a worker, from before resume until after release.
	actorRunning
)

type actor struct {
	ref     ActorRef
	q       *queue
	state   actorState
	pending *iheap[*Request]
	// inflight counts requests granted and not yet released.
	inflight int
	// index is the actor's position in q.runq while runnable.
	index int
	// notify tells the worker holding the actor that pending or inflight changed.
	notify chan struct{}
}

func (a *actor) head() *Request {
	r, _ := a.pending.peek()
	return r
}

func (a *actor) poke() {
	select {
	case a.notify <- struct{}{}:
	default:
	}
}

// pool is a Substrate worker pool and the workers that keep actors on it.
type pool struct {
	name   string
	size   int
	queues []*queue
	// workers holds every worker that has not retired.
	workers map[*worker]struct{}
	// idle holds the parked workers.
	idle []*worker
	// waking counts workers taken off idle that have not picked yet.
	waking int
	// lingering holds the workers keeping an idle actor warm.
	lingering map[*worker]struct{}
	// picks numbers the picks made, to order queues by their last one.
	picks uint64
}

type queue struct {
	cfg  QueueConfig
	pool *pool
	// runq holds the queue's runnable actors, best head request first. Every
	// actor in it needs a resume before it can be served.
	runq    *iheap[*actor]
	depth   int
	running int
	// lastPick is when a worker last took one of the queue's actors, as a
	// value of pool.picks.
	lastPick uint64
	gate     gate
	stats    QueueStats
}

// gate holds back resumes for a queue whose last resume found no capacity.
// While tripped, one worker at a time probes with a real resume after each
// backoff; the first success opens the gate again.
type gate struct {
	tripped bool
	probing bool
	until   time.Time
	backoff time.Duration
	timer   *time.Timer
}

type worker struct {
	s    *Scheduler
	pool *pool
	// wake unparks the worker, or cuts its linger short.
	wake chan struct{}
	// woken is set while the worker counts towards pool.waking.
	woken bool
	// probe is set while the worker's resume is the gate's probe.
	probe bool
}

func (p *worker) signal() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// Lease is the right to deliver one request to its actor. The actor stays
// resumed until every lease on it is released.
type Lease struct {
	Queue string
	// Wait is how long the request was queued.
	Wait time.Duration

	once    sync.Once
	release func()
}

// Release reports the request delivered. It is safe to call more than once.
func (l *Lease) Release() { l.once.Do(l.release) }

// Validate reports whether cfg describes a scheduler that New would accept.
func Validate(cfg Config) error {
	_, err := normalize(cfg)
	return err
}

// normalize checks cfg and fills in its defaults.
func normalize(cfg Config) (Config, error) {
	if cfg.ResumeRetryBudget <= 0 {
		cfg.ResumeRetryBudget = defaultResumeRetryBudget
	}
	if cfg.CapacityBackoffMin <= 0 {
		cfg.CapacityBackoffMin = defaultCapacityBackoffMin
	}
	if cfg.CapacityBackoffMax < cfg.CapacityBackoffMin {
		cfg.CapacityBackoffMax = max(defaultCapacityBackoffMax, cfg.CapacityBackoffMin)
	}
	if len(cfg.Queues) == 0 {
		return cfg, errors.New("no queues configured")
	}
	queues := make([]QueueConfig, len(cfg.Queues))
	copy(queues, cfg.Queues)
	cfg.Queues = queues

	seen := map[string]bool{}
	for i := range cfg.Queues {
		qc := &cfg.Queues[i]
		if err := normalizeQueue(qc); err != nil {
			return cfg, err
		}
		if seen[qc.Name] {
			return cfg, fmt.Errorf("queue %q configured twice", qc.Name)
		}
		seen[qc.Name] = true
	}
	return cfg, nil
}

// New validates cfg and starts the scheduler's workers.
func New(cfg Config, lc Lifecycle, log *slog.Logger) (*Scheduler, error) {
	if log == nil {
		log = slog.Default()
	}
	cfg, err := normalize(cfg)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(context.Background())
	s := &Scheduler{
		cfg:    cfg,
		lc:     lc,
		log:    log,
		ctx:    ctx,
		cancel: cancel,
		byName: map[string]*queue{},
		actors: map[ActorRef]*actor{},
	}
	for _, qc := range cfg.Queues {
		pl := s.pool(qc.Pool)
		if pl == nil {
			pl = &pool{name: qc.Pool, workers: map[*worker]struct{}{}, lingering: map[*worker]struct{}{}}
			s.pools = append(s.pools, pl)
		}
		q := &queue{
			cfg:   qc,
			pool:  pl,
			stats: QueueStats{Name: qc.Name, Pool: qc.Pool, Policy: qc.Policy.Name()},
		}
		pl.queues = append(pl.queues, q)
		q.runq = newHeap(
			func(a, b *actor) bool { return a.head().before(b.head()) },
			func(a *actor, i int) { a.index = i },
		)
		s.queues = append(s.queues, q)
		s.byName[qc.Name] = q
	}

	for _, pl := range s.pools {
		s.SetPoolSize(pl.name, cfg.PoolSizes[pl.name])
	}
	return s, nil
}

func (s *Scheduler) pool(name string) *pool {
	for _, pl := range s.pools {
		if pl.name == name {
			return pl
		}
	}
	return nil
}

// SetPoolSize tells the scheduler how many actors a pool can hold. A pool that
// grew gets more workers at once. One that shrank loses idle workers first; a
// worker with an actor retires when it is done with it. Pools that no queue
// uses are ignored.
func (s *Scheduler) SetPoolSize(name string, size int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	pl := s.pool(name)
	if pl == nil || s.closed {
		return
	}
	pl.size = max(size, 0)
	for len(pl.workers) < pl.size {
		p := &worker{s: s, pool: pl, wake: make(chan struct{}, 1)}
		pl.workers[p] = struct{}{}
		s.wg.Add(1)
		go p.run()
	}
	for excess := len(pl.workers) - pl.size; excess > 0; excess-- {
		if p := pl.popIdle(); p != nil {
			p.signal()
		} else if !pl.kickLingerer() {
			break
		}
	}
}

func normalizeQueue(qc *QueueConfig) error {
	if qc.Name == "" {
		return errors.New("queue with no name")
	}
	if qc.Pool == "" {
		return fmt.Errorf("queue %q: no worker pool", qc.Name)
	}
	if qc.Policy == nil {
		return fmt.Errorf("queue %q: no policy", qc.Name)
	}
	if qc.MaxDepth < 0 || qc.MaxDepthPerActor < 0 || qc.Concurrency < 0 ||
		qc.MaxWaitDur < 0 || qc.TimeSliceDur < 0 || qc.IdleWaitDur < 0 {
		return fmt.Errorf("queue %q: negative setting", qc.Name)
	}
	if qc.Concurrency == 0 {
		qc.Concurrency = 1
	}
	switch qc.Overflow {
	case "":
		qc.Overflow = OverflowReject
	case OverflowReject, OverflowEvict:
	default:
		return fmt.Errorf("queue %q: unknown overflow %q", qc.Name, qc.Overflow)
	}
	switch qc.Release {
	case "":
		qc.Release = ReleaseSuspend
	case ReleaseSuspend, ReleasePause, ReleaseNone:
	default:
		return fmt.Errorf("queue %q: unknown release mode %q", qc.Name, qc.Release)
	}
	return nil
}

// Acquire queues a request and blocks until its actor is resumed and it is
// the request's turn. The caller delivers the request and then releases the
// lease. Acquire fails with ErrQueueFull, ErrEvicted, ErrExpired, ErrClosed,
// a *ResumeError, or ctx's error. A request granted in the same instant ctx
// ends still returns its lease, so a non-nil lease must always be released.
func (s *Scheduler) Acquire(ctx context.Context, queueName string, spec Spec) (*Lease, error) {
	t, err := s.Submit(queueName, spec)
	if err != nil {
		return nil, err
	}
	return t.Wait(ctx)
}

// Ticket is a queued request's place in line.
type Ticket struct {
	s *Scheduler
	r *Request
}

// Submit queues a request without waiting for its turn, failing with
// ErrQueueFull or ErrClosed if it is not admitted. The caller must follow up
// with Wait or Cancel: the request's deadline is only enforced by Wait.
func (s *Scheduler) Submit(queueName string, spec Spec) (*Ticket, error) {
	r, err := s.enqueue(queueName, spec)
	if err != nil {
		return nil, err
	}
	return &Ticket{s: s, r: r}, nil
}

// Wait blocks until the request is granted or fails, as Acquire does.
func (t *Ticket) Wait(ctx context.Context) (*Lease, error) {
	s, r := t.s, t.r
	var expire <-chan time.Time
	if !r.Deadline.IsZero() {
		tm := time.NewTimer(time.Until(r.Deadline))
		defer tm.Stop()
		expire = tm.C
	}
	select {
	case <-r.done:
	case <-ctx.Done():
		s.abandon(r, ctx.Err())
	case <-expire:
		s.abandon(r, ErrExpired)
	}
	<-r.done
	return r.lease, r.err
}

// Cancel takes the request out of the queue and reports whether it was still
// waiting. A request that was already granted keeps its lease, which Wait
// returns.
func (t *Ticket) Cancel() bool { return t.s.abandon(t.r, context.Canceled) }

func (s *Scheduler) enqueue(queueName string, spec Spec) (*Request, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, ErrClosed
	}
	q, ok := s.byName[queueName]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnknownQueue, queueName)
	}
	a := s.actors[spec.Actor]
	if a != nil && a.q != q {
		return nil, fmt.Errorf("%w: %s is in %q", ErrQueueConflict, spec.Actor, a.q.cfg.Name)
	}
	if q.cfg.MaxDepthPerActor > 0 && a != nil && a.pending.len() >= q.cfg.MaxDepthPerActor {
		q.stats.Rejected++
		return nil, fmt.Errorf("%w: actor %s has %d requests queued", ErrQueueFull, spec.Actor, a.pending.len())
	}

	now := time.Now()
	if !spec.Enqueued.IsZero() {
		now = spec.Enqueued
	}
	s.seq++
	r := &Request{
		Actor:    spec.Actor,
		Priority: spec.Priority,
		Enqueued: now,
		seq:      s.seq,
		done:     make(chan struct{}),
	}
	wait := q.cfg.MaxWaitDur
	if spec.Timeout > 0 && (wait == 0 || spec.Timeout < wait) {
		wait = spec.Timeout
	}
	if wait > 0 {
		r.Deadline = now.Add(wait)
	}
	r.rank = q.cfg.Policy.Rank(r)

	if q.cfg.MaxDepth > 0 && q.depth >= q.cfg.MaxDepth {
		var victim *Request
		if q.cfg.Overflow == OverflowEvict {
			victim = s.worstLocked(q)
		}
		if victim == nil || !r.before(victim) {
			q.stats.Rejected++
			return nil, fmt.Errorf("%w: %q holds %d requests", ErrQueueFull, q.cfg.Name, q.depth)
		}
		q.stats.Evicted++
		s.failLocked(victim, ErrEvicted)
		// Evicting an actor's only request drops the actor.
		a = s.actors[spec.Actor]
	}

	q.stats.Admitted++
	q.depth++
	if a == nil {
		a = &actor{ref: spec.Actor, q: q, notify: make(chan struct{}, 1)}
		a.pending = newHeap(
			func(x, y *Request) bool { return x.before(y) },
			func(x *Request, i int) { x.index = i },
		)
		s.actors[spec.Actor] = a
		r.actor = a
		a.pending.push(r)
		a.state = actorRunnable
		q.runq.push(a)
		s.wakeLocked(q)
		return r, nil
	}
	r.actor = a
	a.pending.push(r)
	if a.state == actorRunnable {
		q.runq.fix(a.index)
	} else {
		a.poke()
	}
	return r, nil
}

// abandon fails r with err unless it has already been granted or failed, and
// reports whether it did.
func (s *Scheduler) abandon(r *Request, err error) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r.index < 0 {
		return false
	}
	if errors.Is(err, ErrExpired) {
		r.actor.q.stats.Expired++
	} else {
		r.actor.q.stats.Canceled++
	}
	s.failLocked(r, err)
	return true
}

// failLocked removes a queued request and fails it with err.
func (s *Scheduler) failLocked(r *Request, err error) {
	a := r.actor
	a.pending.remove(r.index)
	a.q.depth--
	r.err = err
	close(r.done)
	if a.state != actorRunnable {
		// The worker holding the actor accounts for it; an actor left with
		// nothing to do while lingering or resuming is noticed there.
		a.poke()
		return
	}
	if a.pending.len() == 0 {
		a.q.runq.remove(a.index)
		delete(s.actors, a.ref)
		return
	}
	a.q.runq.fix(a.index)
}

// failAllLocked fails every request queued for a.
func (s *Scheduler) failAllLocked(a *actor, err error) {
	for a.pending.len() > 0 {
		r, _ := a.pending.pop()
		a.q.depth--
		r.err = err
		close(r.done)
	}
}

// worstLocked returns q's worst-ranked queued request.
func (s *Scheduler) worstLocked(q *queue) *Request {
	var worst *Request
	for _, a := range s.actors {
		if a.q != q {
			continue
		}
		for _, r := range a.pending.items {
			if worst == nil || worst.before(r) {
				worst = r
			}
		}
	}
	return worst
}

// eligibleLocked reports whether a worker may take an actor from q now.
func (s *Scheduler) eligibleLocked(q *queue) bool {
	if s.frozen || q.runq.len() == 0 || q.gate.probing {
		return false
	}
	return !q.gate.tripped || !time.Now().Before(q.gate.until)
}

// wakeLocked finds a worker for q's waiting work: a parked one, or failing that
// one that is only keeping an idle actor warm.
func (s *Scheduler) wakeLocked(q *queue) {
	if !s.eligibleLocked(q) {
		return
	}
	if p := q.pool.popIdle(); p != nil {
		p.signal()
		return
	}
	q.pool.kickLingerer()
}

func (pl *pool) popIdle() *worker {
	n := len(pl.idle)
	if n == 0 {
		return nil
	}
	p := pl.idle[n-1]
	pl.idle = pl.idle[:n-1]
	p.woken = true
	pl.waking++
	return p
}

func (pl *pool) removeIdle(p *worker) {
	for i, x := range pl.idle {
		if x == p {
			pl.idle = append(pl.idle[:i], pl.idle[i+1:]...)
			return
		}
	}
}

func (pl *pool) kickLingerer() bool {
	for p := range pl.lingering {
		delete(pl.lingering, p)
		p.signal()
		return true
	}
	return false
}

// takeLocked moves q's best actor onto p.
func (s *Scheduler) takeLocked(p *worker, q *queue) *actor {
	a, _ := q.runq.pop()
	a.state = actorRunning
	q.running++
	q.pool.picks++
	q.lastPick = q.pool.picks
	if q.gate.tripped {
		p.probe = true
		q.gate.probing = true
	}
	// Whoever finds work passes the word on while there is more.
	s.wakeLocked(q)
	return a
}

// pickLocked chooses p's next actor: the best one of the waiting queue with the
// fewest actors running, and among equals the one picked from longest ago.
func (s *Scheduler) pickLocked(p *worker) *actor {
	var best *queue
	for _, q := range p.pool.queues {
		if !s.eligibleLocked(q) {
			continue
		}
		if best == nil || q.running < best.running || (q.running == best.running && q.lastPick < best.lastPick) {
			best = q
		}
	}
	if best == nil {
		return nil
	}
	return s.takeLocked(p, best)
}

// workWaiting reports whether any actor that could run on pl is queued,
// including behind a capacity gate: releasing an actor is what frees the
// capacity such work is waiting for.
func (pl *pool) workWaiting() bool {
	for _, q := range pl.queues {
		if q.runq.len() > 0 {
			return true
		}
	}
	return false
}

func (p *worker) run() {
	defer p.s.wg.Done()
	for {
		a := p.findRunnable()
		if a == nil {
			return
		}
		if p.resume(a) {
			p.serve(a)
			p.release(a)
		}
	}
}

// findRunnable blocks until p has an actor to run. It returns nil once the
// scheduler is closed or the pool has shrunk and has a worker too many.
func (p *worker) findRunnable() *actor {
	s := p.s
	s.mu.Lock()
	defer s.mu.Unlock()
	for {
		if s.closed || len(p.pool.workers) > p.pool.size {
			delete(p.pool.workers, p)
			return nil
		}
		if a := s.pickLocked(p); a != nil {
			return a
		}
		p.pool.idle = append(p.pool.idle, p)
		s.mu.Unlock()
		<-p.wake
		s.mu.Lock()
		// A stale wake-up leaves p on the idle list.
		p.pool.removeIdle(p)
		if p.woken {
			p.woken = false
			p.pool.waking--
		}
	}
}

// resume brings a onto a worker pod. It returns false if a ended up back in its
// run queue or dropped instead.
func (p *worker) resume(a *actor) bool {
	s, q := p.s, a.q
	var budgetEnd time.Time
	delay := retryDelayMin
	for {
		s.mu.Lock()
		if s.closed || a.pending.len() == 0 {
			// Every request gave up while the actor waited for a worker.
			s.probeAbandonedLocked(p, q)
			s.parkLocked(p, a)
			s.mu.Unlock()
			return false
		}
		s.mu.Unlock()

		err := s.lc.Resume(s.ctx, a.ref, q.cfg.Pool, q.cfg.Release)

		s.mu.Lock()
		switch {
		case err == nil:
			q.stats.Resumes++
			s.probeSucceededLocked(p, q)
			s.mu.Unlock()
			return true
		case errors.Is(err, ErrCapacity):
			q.stats.CapacityBlocks++
			s.probeFailedLocked(p, q)
			s.parkLocked(p, a)
			s.mu.Unlock()
			return false
		case errors.Is(err, ErrRetry) && (budgetEnd.IsZero() || time.Now().Before(budgetEnd)):
			if budgetEnd.IsZero() {
				budgetEnd = time.Now().Add(s.cfg.ResumeRetryBudget)
			}
			s.probeAbandonedLocked(p, q)
			s.mu.Unlock()
			s.sleep(delay)
			delay = min(delay*2, retryDelayMax)
		default:
			q.stats.ResumeFailures++
			s.log.Warn("resume failed", "actor", a.ref.String(), "queue", q.cfg.Name, "err", err)
			s.probeAbandonedLocked(p, q)
			s.failAllLocked(a, &ResumeError{Actor: a.ref, Err: err})
			s.parkLocked(p, a)
			s.mu.Unlock()
			return false
		}
	}
}

// probeSucceededLocked records a successful resume against q's gate. A resume
// that started before the gate tripped says nothing about capacity now.
func (s *Scheduler) probeSucceededLocked(p *worker, q *queue) {
	if !p.probe {
		return
	}
	p.probe = false
	if q.gate.timer != nil {
		q.gate.timer.Stop()
	}
	q.gate = gate{}
	s.wakeLocked(q)
}

// probeFailedLocked records a resume that found no capacity: it trips the
// gate, or lengthens the backoff if the resume was the gate's probe.
func (s *Scheduler) probeFailedLocked(p *worker, q *queue) {
	g := &q.gate
	switch {
	case p.probe:
		p.probe = false
		g.probing = false
		g.backoff = min(g.backoff*2, s.cfg.CapacityBackoffMax)
	case !g.tripped:
		g.tripped = true
		g.backoff = s.cfg.CapacityBackoffMin
	default:
		return
	}
	// Jitter keeps queues sharing a Substrate worker pool from probing in step.
	wait := g.backoff + time.Duration(rand.Int64N(int64(g.backoff)/4+1))
	g.until = time.Now().Add(wait)
	if g.timer != nil {
		g.timer.Stop()
	}
	g.timer = time.AfterFunc(wait, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.wakeLocked(q)
	})
	// Workers keeping idle actors warm are sitting on the capacity q needs.
	for q.pool.kickLingerer() {
	}
}

// probeAbandonedLocked hands the probe on when p's resume ended without
// learning anything about capacity.
func (s *Scheduler) probeAbandonedLocked(p *worker, q *queue) {
	if !p.probe {
		return
	}
	p.probe = false
	q.gate.probing = false
	q.gate.until = time.Now()
	s.wakeLocked(q)
}

// parkLocked takes a off p: back into its run queue if it still has requests
// and the scheduler is open, otherwise out of the scheduler.
func (s *Scheduler) parkLocked(p *worker, a *actor) {
	q := a.q
	q.running--
	if s.closed {
		s.failAllLocked(a, ErrClosed)
	}
	if a.pending.len() == 0 {
		delete(s.actors, a.ref)
		return
	}
	a.state = actorRunnable
	q.runq.push(a)
	s.wakeLocked(q)
}

// serve hands a's requests out until a has none left, or should give its worker
// to an actor that ranks ahead of it.
func (p *worker) serve(a *actor) {
	s, q := p.s, a.q
	start := time.Now()
	served := false
	var lingerUntil time.Time
	for {
		s.mu.Lock()
		now := time.Now()
		if s.closed {
			s.failAllLocked(a, ErrClosed)
		}
		// An activation always serves at least one request, so that the
		// resume it cost is never wasted.
		yield := served && s.shouldYieldLocked(p, a, now.Sub(start))
		if !yield {
			for a.inflight < q.cfg.Concurrency && a.pending.len() > 0 {
				s.grantLocked(a, now)
				served = true
				lingerUntil = time.Time{}
			}
		}
		if a.inflight > 0 {
			s.mu.Unlock()
			<-a.notify
			continue
		}
		if yield {
			q.stats.Yields++
			s.mu.Unlock()
			return
		}

		// Idle. Keep the actor warm for a while if nobody needs the worker.
		if q.cfg.IdleWaitDur == 0 || s.closed || p.pool.workWaiting() || len(p.pool.workers) > p.pool.size {
			s.mu.Unlock()
			return
		}
		if lingerUntil.IsZero() {
			lingerUntil = now.Add(q.cfg.IdleWaitDur)
		}
		left := lingerUntil.Sub(now)
		if left <= 0 {
			s.mu.Unlock()
			return
		}
		p.pool.lingering[p] = struct{}{}
		s.mu.Unlock()

		t := time.NewTimer(left)
		select {
		case <-a.notify:
		case <-p.wake:
		case <-t.C:
		}
		t.Stop()

		s.mu.Lock()
		delete(p.pool.lingering, p)
		s.mu.Unlock()
	}
}

// shouldYieldLocked reports whether a should stop taking requests so that its
// worker can go to other work. Once its time slice is up it yields to an actor
// of its own queue whose next request ranks ahead of its own, and to another
// queue on the pool that has fallen behind.
func (s *Scheduler) shouldYieldLocked(p *worker, a *actor, held time.Duration) bool {
	q := a.q
	// A worker on its way will take the waiting work.
	if a.pending.len() == 0 || held < q.cfg.TimeSliceDur || p.pool.waking > 0 {
		return false
	}
	if other, ok := q.runq.peek(); ok && other.head().before(a.head()) {
		return true
	}
	for _, v := range p.pool.queues {
		// Handing a worker over must leave the queues more even than before,
		// or they would pass it back and forth. A queue with nothing running
		// gets its turn regardless.
		if v != q && s.eligibleLocked(v) && (v.running == 0 || v.running+1 < q.running) {
			return true
		}
	}
	return false
}

// grantLocked hands a's best request to its caller.
func (s *Scheduler) grantLocked(a *actor, now time.Time) {
	q := a.q
	r, _ := a.pending.pop()
	q.depth--
	a.inflight++
	q.stats.Granted++
	r.lease = &Lease{
		Queue: q.cfg.Name,
		Wait:  now.Sub(r.Enqueued),
		release: func() {
			s.mu.Lock()
			a.inflight--
			s.mu.Unlock()
			a.poke()
		},
	}
	close(r.done)
}

// release takes a off its worker pod and returns it to the scheduler.
//
// A release that fails is retried, with backoff, for as long as it takes:
// the actor still holds its worker pod, so the worker keeps holding the actor
// rather than move on and resume another one into a pool that has no room
// for it. The actor is still resumed in the meantime, so a request that
// arrives for it is delivered straight away, and the release is tried again
// afterwards. Only shutdown ends the retries; the actor is then left running.
func (p *worker) release(a *actor) {
	s, q := p.s, a.q
	if mode := q.cfg.Release; mode != ReleaseNone {
		delay := retryDelayMin
		for {
			err := s.lc.Release(s.ctx, a.ref, mode)
			s.mu.Lock()
			if err == nil {
				q.stats.Releases++
				s.mu.Unlock()
				break
			}
			q.stats.ReleaseFailures++
			s.mu.Unlock()
			if s.ctx.Err() != nil {
				s.log.Error("release failed; actor left running", "actor", a.ref.String(), "queue", q.cfg.Name, "mode", string(mode), "err", err)
				break
			}
			s.log.Warn("release failed; keeping the actor and retrying", "actor", a.ref.String(), "queue", q.cfg.Name, "mode", string(mode), "retry_in", delay, "err", err)
			if p.awaitRelease(a, delay) {
				p.serve(a)
			}
			delay = min(delay*2, releaseRetryMax)
		}
	}
	s.mu.Lock()
	s.parkLocked(p, a)
	s.mu.Unlock()
}

// awaitRelease waits out the delay before a's release is tried again. It
// returns true early if a has a request to deliver instead.
func (p *worker) awaitRelease(a *actor, delay time.Duration) bool {
	s := p.s
	t := time.NewTimer(delay)
	defer t.Stop()
	for {
		s.mu.Lock()
		waiting := a.pending.len() > 0 && !s.closed
		s.mu.Unlock()
		if waiting {
			return true
		}
		select {
		case <-a.notify:
		case <-t.C:
			return false
		case <-s.ctx.Done():
			return false
		}
	}
}

func (s *Scheduler) sleep(d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-s.ctx.Done():
	}
}

// Freeze stops workers from taking new actors until Thaw; requests are still
// admitted and actors already on a worker are served. Loading a batch of
// requests while frozen lets the first pick see all of them.
func (s *Scheduler) Freeze() {
	s.mu.Lock()
	s.frozen = true
	s.mu.Unlock()
}

// Thaw undoes Freeze.
func (s *Scheduler) Thaw() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.frozen = false
	for _, q := range s.queues {
		s.wakeLocked(q)
	}
}

// Drain stops admission and fails every queued request with ErrClosed.
// Requests already granted run to completion and their actors are released.
func (s *Scheduler) Drain() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.closed = true
	for _, a := range s.actors {
		s.failAllLocked(a, ErrClosed)
		if a.state == actorRunnable {
			a.q.runq.remove(a.index)
			delete(s.actors, a.ref)
		} else {
			a.poke()
		}
	}
	for _, q := range s.queues {
		if q.gate.timer != nil {
			q.gate.timer.Stop()
		}
	}
	for _, pl := range s.pools {
		for p := range pl.workers {
			p.signal()
		}
	}
}

// Close drains the scheduler and waits for its workers to release their actors.
// If ctx ends first, in-flight lifecycle calls are canceled and Close returns
// ctx's error; actors still running at that point are left running.
func (s *Scheduler) Close(ctx context.Context) error {
	s.Drain()
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		s.cancel()
		return nil
	case <-ctx.Done():
		s.cancel()
		return ctx.Err()
	}
}

// Stats returns a snapshot of every queue, in configuration order.
func (s *Scheduler) Stats() []QueueStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]QueueStats, 0, len(s.queues))
	for _, q := range s.queues {
		st := q.stats
		st.Depth = q.depth
		st.Runnable = q.runq.len()
		st.Running = q.running
		st.CapacityBlocked = q.gate.tripped
		out = append(out, st)
	}
	return out
}

// PoolStats returns a snapshot of every pool, in configuration order.
func (s *Scheduler) PoolStats() []PoolStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]PoolStats, 0, len(s.pools))
	for _, pl := range s.pools {
		out = append(out, PoolStats{
			Name: pl.name, Size: pl.size, Workers: len(pl.workers), Idle: len(pl.idle), Lingering: len(pl.lingering),
		})
	}
	return out
}
