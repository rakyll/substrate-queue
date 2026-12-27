package sched

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeLC is a Lifecycle that records calls and can be scripted per actor.
type fakeLC struct {
	mu      sync.Mutex
	events  []string
	running map[ActorRef]bool
	// resumeErr is consulted on each Resume; a nil result means success.
	resumeErr func(a ActorRef, attempt int) error
	attempts  map[ActorRef]int
	// capacity bounds concurrently running actors when > 0.
	capacity int
	// gate, when set, blocks Resume until it is closed.
	gate chan struct{}
	// releaseErr is consulted on each Release; a nil result means success.
	releaseErr func(a ActorRef) error
}

func newFakeLC() *fakeLC {
	return &fakeLC{running: map[ActorRef]bool{}, attempts: map[ActorRef]int{}}
}

func (f *fakeLC) Resume(ctx context.Context, a ActorRef, _ ReleaseMode) error {
	f.mu.Lock()
	gate := f.gate
	f.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.attempts[a]++
	if f.resumeErr != nil {
		if err := f.resumeErr(a, f.attempts[a]); err != nil {
			return err
		}
	}
	if f.capacity > 0 && !f.running[a] && len(f.running) >= f.capacity {
		return fmt.Errorf("%w: pool full", ErrCapacity)
	}
	f.running[a] = true
	f.events = append(f.events, "resume "+a.Name)
	return nil
}

func (f *fakeLC) Release(_ context.Context, a ActorRef, mode ReleaseMode) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.releaseErr != nil {
		if err := f.releaseErr(a); err != nil {
			f.events = append(f.events, "failed "+string(mode)+" "+a.Name)
			return err
		}
	}
	delete(f.running, a)
	f.events = append(f.events, string(mode)+" "+a.Name)
	return nil
}

func (f *fakeLC) log() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.events...)
}

func (f *fakeLC) count(event string) int {
	n := 0
	for _, e := range f.log() {
		if e == event {
			n++
		}
	}
	return n
}

func (f *fakeLC) totalAttempts() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.attempts {
		n += c
	}
	return n
}

func ref(name string) ActorRef { return ActorRef{Atespace: "ns", Name: name} }

func mustPolicy(t *testing.T, name string) Policy {
	t.Helper()
	p, err := NewPolicy(name)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func newSched(t *testing.T, lc Lifecycle, cfg Config) *Scheduler {
	t.Helper()
	for i := range cfg.Queues {
		if cfg.Queues[i].Policy == nil {
			cfg.Queues[i].Policy = mustPolicy(t, "fifo")
		}
	}
	s, err := New(cfg, lc, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.Close(ctx); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return s
}

type result struct {
	name  string
	lease *Lease
	err   error
}

// submit runs Acquire in a goroutine and reports its result on out. It
// returns once the request is queued, so that submissions are ordered.
func submit(t *testing.T, s *Scheduler, queue string, spec Spec, name string, out chan<- result) context.CancelFunc {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	before := admitted(s, queue)
	go func() {
		l, err := s.Acquire(ctx, queue, spec)
		out <- result{name: name, lease: l, err: err}
	}()
	waitFor(t, func() bool { return admitted(s, queue) > before || rejected(s, queue) })
	return cancel
}

func stats(s *Scheduler, queue string) QueueStats {
	for _, st := range s.Stats() {
		if st.Name == queue {
			return st
		}
	}
	return QueueStats{}
}

func admitted(s *Scheduler, queue string) uint64 { return stats(s, queue).Admitted }
func rejected(s *Scheduler, queue string) bool   { return stats(s, queue).Rejected > 0 }

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met within 5s")
		}
		time.Sleep(time.Millisecond)
	}
}

func recv(t *testing.T, ch <-chan result) result {
	t.Helper()
	select {
	case r := <-ch:
		return r
	case <-time.After(5 * time.Second):
		t.Fatal("no result within 5s")
		return result{}
	}
}

// serveInOrder receives n grants, releasing each before taking the next, and
// returns the order they were granted in.
func serveInOrder(t *testing.T, ch <-chan result, n int) []string {
	t.Helper()
	var order []string
	for range n {
		r := recv(t, ch)
		if r.err != nil {
			t.Fatalf("%s: %v", r.name, r.err)
		}
		order = append(order, r.name)
		r.lease.Release()
	}
	return order
}

func equal(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestResumeDeliverSuspend(t *testing.T) {
	lc := newFakeLC()
	s := newSched(t, lc, Config{Queues: []QueueConfig{{Name: "q", Workers: 1}}})

	l, err := s.Acquire(context.Background(), "q", Spec{Actor: ref("a")})
	if err != nil {
		t.Fatal(err)
	}
	if got := lc.log(); !equal(got, []string{"resume a"}) {
		t.Fatalf("events before release = %v", got)
	}
	l.Release()
	l.Release() // idempotent
	waitFor(t, func() bool { return equal(lc.log(), []string{"resume a", "suspend a"}) })
	waitFor(t, func() bool { return stats(s, "q").Running == 0 })
}

// One worker, held by a blocker, with a backlog behind it: the backlog drains
// in policy order.
func TestPolicyOrder(t *testing.T) {
	type req struct {
		name     string
		priority int
	}
	cases := []struct {
		policy string
		reqs   []req
		want   []string
	}{
		{policy: "fifo", reqs: []req{{name: "a", priority: 1}, {name: "b", priority: 9}, {name: "c"}}, want: []string{"a", "b", "c"}},
		{
			policy: "priority",
			reqs:   []req{{name: "low", priority: 1}, {name: "high", priority: 9}, {name: "mid", priority: 5}, {name: "high2", priority: 9}},
			want:   []string{"high", "high2", "mid", "low"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.policy, func(t *testing.T) {
			lc := newFakeLC()
			s := newSched(t, lc, Config{Queues: []QueueConfig{{Name: "q", Workers: 1, Policy: mustPolicy(t, tc.policy)}}})

			blocker, err := s.Acquire(context.Background(), "q", Spec{Actor: ref("blocker")})
			if err != nil {
				t.Fatal(err)
			}
			out := make(chan result, len(tc.reqs))
			for _, r := range tc.reqs {
				submit(t, s, "q", Spec{Actor: ref(r.name), Priority: r.priority}, r.name, out)
			}
			blocker.Release()
			if got := serveInOrder(t, out, len(tc.reqs)); !equal(got, tc.want) {
				t.Errorf("order = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestNewPolicyErrors(t *testing.T) {
	if _, err := NewPolicy("lifo"); err == nil {
		t.Error("NewPolicy succeeded for an unknown policy")
	}
}

// Requests for one actor share an activation when nothing else is waiting.
func TestActorBatching(t *testing.T) {
	lc := newFakeLC()
	s := newSched(t, lc, Config{Queues: []QueueConfig{{Name: "q", Workers: 2}}})

	out := make(chan result, 3)
	for i := range 3 {
		submit(t, s, "q", Spec{Actor: ref("a")}, fmt.Sprint(i), out)
	}
	first := recv(t, out)
	// Concurrency is 1: the others wait for the first to finish.
	select {
	case r := <-out:
		t.Fatalf("request %s granted while another is in flight", r.name)
	case <-time.After(20 * time.Millisecond):
	}
	first.lease.Release()
	serveInOrder(t, out, 2)
	waitFor(t, func() bool { return lc.count("suspend a") == 1 })
	if n := lc.count("resume a"); n != 1 {
		t.Errorf("resumes = %d, want 1", n)
	}
}

// A release that fails is retried until it succeeds, and the worker does not
// take another actor before then: the first actor still holds its worker pod.
func TestReleaseRetriedUntilItSucceeds(t *testing.T) {
	for name, releaseErr := range map[string]error{
		"retryable error": fmt.Errorf("%w: mid-transition", ErrRetry),
		"other error":     errors.New("internal"),
	} {
		t.Run(name, func(t *testing.T) {
			lc := newFakeLC()
			var failures atomic.Int32
			lc.releaseErr = func(a ActorRef) error {
				if a == ref("a") && failures.Add(1) <= 2 {
					return releaseErr
				}
				return nil
			}
			s := newSched(t, lc, Config{Queues: []QueueConfig{{Name: "q", Workers: 1}}})

			out := make(chan result, 2)
			submit(t, s, "q", Spec{Actor: ref("a")}, "a", out)
			submit(t, s, "q", Spec{Actor: ref("b")}, "b", out)
			recv(t, out).lease.Release()
			recv(t, out).lease.Release()
			waitFor(t, func() bool { return lc.count("suspend b") == 1 })

			want := []string{"resume a", "failed suspend a", "failed suspend a", "suspend a", "resume b", "suspend b"}
			if got := lc.log(); !equal(got, want) {
				t.Errorf("events = %v, want %v", got, want)
			}
			if st := s.Stats()[0]; st.ReleaseFailures != 2 || st.Releases != 2 {
				t.Errorf("release failures = %d, releases = %d, want 2 and 2", st.ReleaseFailures, st.Releases)
			}
		})
	}
}

// While its release keeps failing an actor is still resumed, so a request
// that arrives for it is delivered without another resume.
func TestRequestServedWhileReleaseFails(t *testing.T) {
	lc := newFakeLC()
	var broken atomic.Bool
	broken.Store(true)
	lc.releaseErr = func(ActorRef) error {
		if broken.Load() {
			return errors.New("ate-api is down")
		}
		return nil
	}
	s := newSched(t, lc, Config{Queues: []QueueConfig{{Name: "q", Workers: 1}}})

	out := make(chan result, 2)
	submit(t, s, "q", Spec{Actor: ref("a")}, "first", out)
	recv(t, out).lease.Release()
	waitFor(t, func() bool { return lc.count("failed suspend a") >= 1 })

	submit(t, s, "q", Spec{Actor: ref("a")}, "second", out)
	recv(t, out).lease.Release()
	broken.Store(false)
	waitFor(t, func() bool { return lc.count("suspend a") == 1 })
	if n := lc.count("resume a"); n != 1 {
		t.Errorf("resumes = %d, want 1", n)
	}
}

// Shutdown ends the retries: Close returns although a release never succeeds.
func TestCloseDuringFailingRelease(t *testing.T) {
	lc := newFakeLC()
	lc.releaseErr = func(ActorRef) error { return errors.New("ate-api is down") }
	cfg := Config{Queues: []QueueConfig{{Name: "q", Workers: 1, Policy: mustPolicy(t, "fifo")}}}
	s, err := New(cfg, lc, nil)
	if err != nil {
		t.Fatal(err)
	}
	out := make(chan result, 1)
	submit(t, s, "q", Spec{Actor: ref("a")}, "a", out)
	recv(t, out).lease.Release()
	waitFor(t, func() bool { return lc.count("failed suspend a") >= 1 })

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	if err := s.Close(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Close = %v, want deadline exceeded", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("Close took %v", d)
	}
}

func TestConcurrency(t *testing.T) {
	lc := newFakeLC()
	s := newSched(t, lc, Config{Queues: []QueueConfig{{Name: "q", Workers: 1, Concurrency: 2}}})

	out := make(chan result, 3)
	for i := range 3 {
		submit(t, s, "q", Spec{Actor: ref("a")}, fmt.Sprint(i), out)
	}
	r1, r2 := recv(t, out), recv(t, out)
	select {
	case r := <-out:
		t.Fatalf("request %s granted beyond the concurrency limit", r.name)
	case <-time.After(20 * time.Millisecond):
	}
	r1.lease.Release()
	r3 := recv(t, out)
	r2.lease.Release()
	r3.lease.Release()
	waitFor(t, func() bool { return lc.count("suspend a") == 1 })
}

// With no time slice the policy order is exact: an actor gives up its worker as
// soon as another actor's request ranks ahead of its next one.
func TestYieldFollowsPolicyOrder(t *testing.T) {
	lc := newFakeLC()
	s := newSched(t, lc, Config{Queues: []QueueConfig{{Name: "q", Workers: 1}}})

	out := make(chan result, 4)
	for _, n := range []string{"a1", "b1", "a2", "b2"} {
		submit(t, s, "q", Spec{Actor: ref(n[:1])}, n, out)
	}
	if got := serveInOrder(t, out, 4); !equal(got, []string{"a1", "b1", "a2", "b2"}) {
		t.Errorf("order = %v", got)
	}
	waitFor(t, func() bool { return lc.count("suspend b") == 2 })
	if n := lc.count("resume a"); n != 2 {
		t.Errorf("resumes of a = %d, want 2", n)
	}
}

// A time slice lets a resumed actor drain its own requests first.
func TestTimeSliceDurBatches(t *testing.T) {
	lc := newFakeLC()
	s := newSched(t, lc, Config{Queues: []QueueConfig{{Name: "q", Workers: 1, TimeSliceDur: time.Minute}}})

	out := make(chan result, 4)
	for _, n := range []string{"a1", "b1", "a2", "b2"} {
		submit(t, s, "q", Spec{Actor: ref(n[:1])}, n, out)
	}
	if got := serveInOrder(t, out, 4); !equal(got, []string{"a1", "a2", "b1", "b2"}) {
		t.Errorf("order = %v", got)
	}
	waitFor(t, func() bool { return lc.count("suspend b") == 1 })
	if n := lc.count("resume a"); n != 1 {
		t.Errorf("resumes of a = %d, want 1", n)
	}
}

// An expired time slice hands the worker over even mid-backlog.
func TestTimeSliceDurExpires(t *testing.T) {
	lc := newFakeLC()
	s := newSched(t, lc, Config{Queues: []QueueConfig{{Name: "q", Workers: 1, TimeSliceDur: 30 * time.Millisecond}}})

	out := make(chan result, 3)
	for _, n := range []string{"a1", "b1", "a2"} {
		submit(t, s, "q", Spec{Actor: ref(n[:1])}, n, out)
	}
	a1 := recv(t, out)
	time.Sleep(50 * time.Millisecond)
	a1.lease.Release()
	if got := serveInOrder(t, out, 2); !equal(got, []string{"b1", "a2"}) {
		t.Errorf("order after slice = %v", got)
	}
}

func TestWorkStealing(t *testing.T) {
	lc := newFakeLC()
	s := newSched(t, lc, Config{Queues: []QueueConfig{
		{Name: "owner", Workers: 1, Sharable: true},
		{Name: "guest", Workers: 0, Borrow: true},
	}})

	l, err := s.Acquire(context.Background(), "guest", Spec{Actor: ref("g")})
	if err != nil {
		t.Fatal(err)
	}
	if !l.Borrowed {
		t.Error("lease not marked borrowed")
	}
	if st := stats(s, "owner"); st.WorkersLent != 1 {
		t.Errorf("owner lent workers = %d, want 1", st.WorkersLent)
	}
	l.Release()
	waitFor(t, func() bool { return lc.count("suspend g") == 1 })
	if st := stats(s, "guest"); st.Borrows != 1 {
		t.Errorf("guest borrows = %d, want 1", st.Borrows)
	}
}

func TestNoStealingWithoutConsent(t *testing.T) {
	for _, tc := range []struct {
		name             string
		sharable, borrow bool
	}{{"owner is not sharable", false, true}, {"guest does not borrow", true, false}} {
		t.Run(tc.name, func(t *testing.T) {
			lc := newFakeLC()
			s := newSched(t, lc, Config{Queues: []QueueConfig{
				{Name: "owner", Workers: 1, Sharable: tc.sharable},
				{Name: "guest", Workers: 1, Borrow: tc.borrow},
			}})
			// Fill guest's own worker, then queue a second guest actor.
			held, err := s.Acquire(context.Background(), "guest", Spec{Actor: ref("g1")})
			if err != nil {
				t.Fatal(err)
			}
			out := make(chan result, 1)
			submit(t, s, "guest", Spec{Actor: ref("g2")}, "g2", out)
			select {
			case <-out:
				t.Fatal("g2 ran on owner's idle worker")
			case <-time.After(30 * time.Millisecond):
			}
			held.Release()
			recv(t, out).lease.Release()
		})
	}
}

// A borrowed worker goes back to its owner at the next request boundary, even
// though the borrower has more requests for the actor it is running.
func TestOwnerReclaimsLentWorker(t *testing.T) {
	lc := newFakeLC()
	s := newSched(t, lc, Config{Queues: []QueueConfig{
		{Name: "owner", Workers: 1, Sharable: true, TimeSliceDur: time.Minute},
		{Name: "guest", Workers: 0, Borrow: true, TimeSliceDur: time.Minute},
	}})

	out := make(chan result, 3)
	submit(t, s, "guest", Spec{Actor: ref("g")}, "g1", out)
	g1 := recv(t, out)
	submit(t, s, "guest", Spec{Actor: ref("g")}, "g2", out)
	submit(t, s, "owner", Spec{Actor: ref("o")}, "o1", out)
	g1.lease.Release()
	if got := serveInOrder(t, out, 2); !equal(got, []string{"o1", "g2"}) {
		t.Errorf("order = %v, want owner's request first", got)
	}
}

// A queue with no workers is served on the fairness tick even while the lender's own
// queue never empties.
func TestFairnessTick(t *testing.T) {
	lc := newFakeLC()
	s := newSched(t, lc, Config{
		FairnessTick: 3,
		Queues: []QueueConfig{
			{Name: "owner", Workers: 1, Sharable: true},
			{Name: "guest", Workers: 0, Borrow: true},
		},
	})

	blocker, err := s.Acquire(context.Background(), "owner", Spec{Actor: ref("blocker")})
	if err != nil {
		t.Fatal(err)
	}
	out := make(chan result, 9)
	submit(t, s, "guest", Spec{Actor: ref("g")}, "g", out)
	for i := range 8 {
		n := fmt.Sprintf("o%d", i)
		submit(t, s, "owner", Spec{Actor: ref(n)}, n, out)
	}
	blocker.Release()
	order := serveInOrder(t, out, 9)
	pos := -1
	for i, n := range order {
		if n == "g" {
			pos = i
		}
	}
	if pos < 0 || pos > 2 {
		t.Errorf("guest served at position %d of %v; want within the first 3 picks", pos, order)
	}
}

// When the pool is full the queue backs off behind a single probe rather than
// failing requests or hammering the control plane.
func TestCapacityGate(t *testing.T) {
	lc := newFakeLC()
	lc.capacity = 1
	s := newSched(t, lc, Config{
		CapacityBackoffMin: 5 * time.Millisecond,
		CapacityBackoffMax: 20 * time.Millisecond,
		Queues:             []QueueConfig{{Name: "q", Workers: 2}},
	})

	a, err := s.Acquire(context.Background(), "q", Spec{Actor: ref("a")})
	if err != nil {
		t.Fatal(err)
	}
	out := make(chan result, 3)
	for _, n := range []string{"b", "c", "d"} {
		submit(t, s, "q", Spec{Actor: ref(n)}, n, out)
	}
	waitFor(t, func() bool { return stats(s, "q").CapacityBlocked })
	time.Sleep(200 * time.Millisecond)
	// One resume for a, one that found the pool full, then a probe per backoff.
	if n := lc.totalAttempts(); n > 2+200/5 {
		t.Errorf("%d resume attempts in 200ms; the gate is not limiting probes", n)
	}
	select {
	case r := <-out:
		t.Fatalf("%s granted with the pool full (err=%v)", r.name, r.err)
	default:
	}

	a.Release()
	// All three are served once there is room. With more workers than worker
	// pods the order is only approximate: a worker whose resume is refused
	// holds its actor off the run queue for a moment, and another worker can
	// resume the next one into a worker pod that frees up meanwhile.
	got := serveInOrder(t, out, 3)
	sort.Strings(got)
	if !equal(got, []string{"b", "c", "d"}) {
		t.Errorf("served = %v", got)
	}
	waitFor(t, func() bool { return !stats(s, "q").CapacityBlocked })
}

// An actor keeping its worker yields it when a better-ranked actor is stuck
// behind the capacity gate: suspending is what frees the worker pod.
func TestYieldFreesCapacityForHigherPriority(t *testing.T) {
	lc := newFakeLC()
	lc.capacity = 1
	s := newSched(t, lc, Config{
		CapacityBackoffMin: 5 * time.Millisecond,
		CapacityBackoffMax: 10 * time.Millisecond,
		Queues:             []QueueConfig{{Name: "q", Workers: 2, Policy: mustPolicy(t, "priority")}},
	})

	out := make(chan result, 3)
	submit(t, s, "q", Spec{Actor: ref("low")}, "low1", out)
	low1 := recv(t, out)
	submit(t, s, "q", Spec{Actor: ref("low")}, "low2", out)
	submit(t, s, "q", Spec{Actor: ref("high"), Priority: 5}, "high", out)
	waitFor(t, func() bool { return stats(s, "q").CapacityBlocked })
	low1.lease.Release()
	if got := serveInOrder(t, out, 2); !equal(got, []string{"high", "low2"}) {
		t.Errorf("order = %v", got)
	}
}

func TestResumeRetry(t *testing.T) {
	lc := newFakeLC()
	lc.resumeErr = func(_ ActorRef, attempt int) error {
		if attempt == 1 {
			return fmt.Errorf("%w: concurrent update", ErrRetry)
		}
		return nil
	}
	s := newSched(t, lc, Config{Queues: []QueueConfig{{Name: "q", Workers: 1}}})
	l, err := s.Acquire(context.Background(), "q", Spec{Actor: ref("a")})
	if err != nil {
		t.Fatal(err)
	}
	l.Release()
}

func TestResumeFailureFailsActorRequests(t *testing.T) {
	lc := newFakeLC()
	notFound := errors.New("actor not found")
	lc.resumeErr = func(a ActorRef, _ int) error {
		if a.Name == "missing" {
			return notFound
		}
		return nil
	}
	s := newSched(t, lc, Config{Queues: []QueueConfig{{Name: "q", Workers: 1}}})

	_, err := s.Acquire(context.Background(), "q", Spec{Actor: ref("missing")})
	var re *ResumeError
	if !errors.As(err, &re) || !errors.Is(err, notFound) {
		t.Fatalf("err = %v, want ResumeError wrapping not found", err)
	}
	// The worker is free for the next actor.
	l, err := s.Acquire(context.Background(), "q", Spec{Actor: ref("ok")})
	if err != nil {
		t.Fatal(err)
	}
	l.Release()
	if lc.count("suspend missing") != 0 {
		t.Error("released an actor that never resumed")
	}
}

func TestCancelWhileQueued(t *testing.T) {
	lc := newFakeLC()
	s := newSched(t, lc, Config{Queues: []QueueConfig{{Name: "q", Workers: 1}}})

	blocker, err := s.Acquire(context.Background(), "q", Spec{Actor: ref("blocker")})
	if err != nil {
		t.Fatal(err)
	}
	out := make(chan result, 1)
	cancel := submit(t, s, "q", Spec{Actor: ref("a")}, "a", out)
	cancel()
	if r := recv(t, out); !errors.Is(r.err, context.Canceled) {
		t.Fatalf("err = %v, want canceled", r.err)
	}
	blocker.Release()
	waitFor(t, func() bool { return stats(s, "q").Running == 0 })
	if lc.count("resume a") != 0 {
		t.Error("resumed an actor nobody is waiting for")
	}
	if st := stats(s, "q"); st.Depth != 0 || st.Runnable != 0 || st.Canceled != 1 {
		t.Errorf("stats = %+v", st)
	}
}

func TestExpiry(t *testing.T) {
	lc := newFakeLC()
	s := newSched(t, lc, Config{Queues: []QueueConfig{{Name: "q", Workers: 1, MaxWaitDur: 30 * time.Millisecond}}})

	blocker, err := s.Acquire(context.Background(), "q", Spec{Actor: ref("blocker")})
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Release()
	start := time.Now()
	if _, err := s.Acquire(context.Background(), "q", Spec{Actor: ref("a")}); !errors.Is(err, ErrExpired) {
		t.Fatalf("err = %v, want ErrExpired", err)
	}
	if d := time.Since(start); d < 30*time.Millisecond {
		t.Errorf("expired after %v, before MaxWaitDur", d)
	}
	// A request's own timeout can only shorten the wait.
	start = time.Now()
	if _, err := s.Acquire(context.Background(), "q", Spec{Actor: ref("b"), Timeout: time.Millisecond}); !errors.Is(err, ErrExpired) {
		t.Fatalf("err = %v, want ErrExpired", err)
	}
	if d := time.Since(start); d > 25*time.Millisecond {
		t.Errorf("expired after %v, want ~1ms", d)
	}
}

func TestOverflow(t *testing.T) {
	t.Run("reject", func(t *testing.T) {
		lc := newFakeLC()
		s := newSched(t, lc, Config{Queues: []QueueConfig{{Name: "q", Workers: 1, MaxDepth: 1}}})
		blocker, _ := s.Acquire(context.Background(), "q", Spec{Actor: ref("blocker")})
		out := make(chan result, 1)
		submit(t, s, "q", Spec{Actor: ref("a")}, "a", out)
		if _, err := s.Acquire(context.Background(), "q", Spec{Actor: ref("b")}); !errors.Is(err, ErrQueueFull) {
			t.Fatalf("err = %v, want ErrQueueFull", err)
		}
		blocker.Release()
		recv(t, out).lease.Release()
	})
	t.Run("evict", func(t *testing.T) {
		lc := newFakeLC()
		s := newSched(t, lc, Config{Queues: []QueueConfig{{
			Name: "q", Workers: 1, MaxDepth: 1, Overflow: OverflowEvict, Policy: mustPolicy(t, "priority"),
		}}})
		blocker, _ := s.Acquire(context.Background(), "q", Spec{Actor: ref("blocker")})
		out := make(chan result, 2)
		submit(t, s, "q", Spec{Actor: ref("low"), Priority: 1}, "low", out)
		// A worse arrival is turned away; a better one displaces the queued request.
		if _, err := s.Acquire(context.Background(), "q", Spec{Actor: ref("lower")}); !errors.Is(err, ErrQueueFull) {
			t.Fatalf("err = %v, want ErrQueueFull", err)
		}
		submit(t, s, "q", Spec{Actor: ref("high"), Priority: 9}, "high", out)
		if r := recv(t, out); r.name != "low" || !errors.Is(r.err, ErrEvicted) {
			t.Fatalf("got %s err=%v, want low evicted", r.name, r.err)
		}
		blocker.Release()
		if r := recv(t, out); r.name != "high" || r.err != nil {
			t.Fatalf("got %s err=%v, want high granted", r.name, r.err)
		} else {
			r.lease.Release()
		}
	})
	t.Run("per actor", func(t *testing.T) {
		lc := newFakeLC()
		s := newSched(t, lc, Config{Queues: []QueueConfig{{Name: "q", Workers: 1, MaxDepthPerActor: 1}}})
		first, _ := s.Acquire(context.Background(), "q", Spec{Actor: ref("a")})
		out := make(chan result, 1)
		submit(t, s, "q", Spec{Actor: ref("a")}, "a2", out)
		if _, err := s.Acquire(context.Background(), "q", Spec{Actor: ref("a")}); !errors.Is(err, ErrQueueFull) {
			t.Fatalf("err = %v, want ErrQueueFull", err)
		}
		first.Release()
		recv(t, out).lease.Release()
	})
}

func TestIdleWaitDur(t *testing.T) {
	lc := newFakeLC()
	s := newSched(t, lc, Config{Queues: []QueueConfig{{Name: "q", Workers: 1, IdleWaitDur: time.Minute}}})

	for range 3 {
		l, err := s.Acquire(context.Background(), "q", Spec{Actor: ref("a")})
		if err != nil {
			t.Fatal(err)
		}
		l.Release()
		waitFor(t, func() bool { return stats(s, "q").WorkersLingering == 1 })
	}
	if got := lc.log(); !equal(got, []string{"resume a"}) {
		t.Fatalf("events = %v, want a single resume", got)
	}
	// Another actor needing the worker ends the linger at once.
	l, err := s.Acquire(context.Background(), "q", Spec{Actor: ref("b")})
	if err != nil {
		t.Fatal(err)
	}
	l.Release()
	if got := lc.log(); !equal(got[:3], []string{"resume a", "suspend a", "resume b"}) {
		t.Fatalf("events = %v", got)
	}
}

func TestIdleWaitDurExpires(t *testing.T) {
	lc := newFakeLC()
	s := newSched(t, lc, Config{Queues: []QueueConfig{{Name: "q", Workers: 1, IdleWaitDur: 20 * time.Millisecond}}})
	l, err := s.Acquire(context.Background(), "q", Spec{Actor: ref("a")})
	if err != nil {
		t.Fatal(err)
	}
	l.Release()
	waitFor(t, func() bool { return lc.count("suspend a") == 1 })
}

func TestReleaseModes(t *testing.T) {
	lc := newFakeLC()
	s := newSched(t, lc, Config{Queues: []QueueConfig{
		{Name: "pause", Workers: 1, Release: ReleasePause},
		{Name: "none", Workers: 1, Release: ReleaseNone},
	}})
	for _, q := range []string{"pause", "none"} {
		l, err := s.Acquire(context.Background(), q, Spec{Actor: ref(q)})
		if err != nil {
			t.Fatal(err)
		}
		l.Release()
		waitFor(t, func() bool { return stats(s, q).Running == 0 })
	}
	if lc.count("pause pause") != 1 {
		t.Errorf("events = %v, want a pause", lc.log())
	}
	if lc.count("suspend none") != 0 || lc.count("pause none") != 0 {
		t.Errorf("events = %v, want no release for mode none", lc.log())
	}
}

// Requests loaded while frozen are all in place before the first pick.
func TestFreezeThaw(t *testing.T) {
	lc := newFakeLC()
	s := newSched(t, lc, Config{Queues: []QueueConfig{{Name: "q", Workers: 1, Policy: mustPolicy(t, "priority")}}})
	s.Freeze()
	out := make(chan result, 3)
	for i, n := range []string{"low", "mid", "high"} {
		submit(t, s, "q", Spec{Actor: ref(n), Priority: i}, n, out)
	}
	select {
	case r := <-out:
		t.Fatalf("%s granted while frozen", r.name)
	case <-time.After(20 * time.Millisecond):
	}
	s.Thaw()
	if got := serveInOrder(t, out, 3); !equal(got, []string{"high", "mid", "low"}) {
		t.Errorf("order = %v", got)
	}
}

func TestQueueErrors(t *testing.T) {
	lc := newFakeLC()
	s := newSched(t, lc, Config{Queues: []QueueConfig{{Name: "q1", Workers: 1}, {Name: "q2", Workers: 1}}})
	if _, err := s.Acquire(context.Background(), "nope", Spec{Actor: ref("a")}); !errors.Is(err, ErrUnknownQueue) {
		t.Errorf("err = %v, want ErrUnknownQueue", err)
	}
	l, err := s.Acquire(context.Background(), "q1", Spec{Actor: ref("a")})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Release()
	if _, err := s.Acquire(context.Background(), "q2", Spec{Actor: ref("a")}); !errors.Is(err, ErrQueueConflict) {
		t.Errorf("err = %v, want ErrQueueConflict", err)
	}
}

func TestConfigValidation(t *testing.T) {
	fifo := mustPolicy(t, "fifo")
	for name, cfg := range map[string]Config{
		"no queues":           {},
		"no workers anywhere": {Queues: []QueueConfig{{Name: "q", Policy: fifo, Borrow: true}}},
		"duplicate":           {Queues: []QueueConfig{{Name: "q", Workers: 1, Policy: fifo}, {Name: "q", Workers: 1, Policy: fifo}}},
		"no policy":           {Queues: []QueueConfig{{Name: "q", Workers: 1}}},
		"stranded queue":      {Queues: []QueueConfig{{Name: "a", Workers: 1, Policy: fifo}, {Name: "b", Policy: fifo, Borrow: true}}},
		"bad release":         {Queues: []QueueConfig{{Name: "q", Workers: 1, Policy: fifo, Release: "hibernate"}}},
	} {
		if s, err := New(cfg, newFakeLC(), nil); err == nil {
			s.Close(context.Background())
			t.Errorf("%s: New succeeded", name)
		}
	}
}

func TestDrain(t *testing.T) {
	lc := newFakeLC()
	s := newSched(t, lc, Config{Queues: []QueueConfig{{Name: "q", Workers: 1}}})

	inflight, err := s.Acquire(context.Background(), "q", Spec{Actor: ref("a")})
	if err != nil {
		t.Fatal(err)
	}
	out := make(chan result, 2)
	submit(t, s, "q", Spec{Actor: ref("a")}, "same actor", out)
	submit(t, s, "q", Spec{Actor: ref("b")}, "other actor", out)

	s.Drain()
	for range 2 {
		if r := recv(t, out); !errors.Is(r.err, ErrClosed) {
			t.Errorf("%s: err = %v, want ErrClosed", r.name, r.err)
		}
	}
	if _, err := s.Acquire(context.Background(), "q", Spec{Actor: ref("c")}); !errors.Is(err, ErrClosed) {
		t.Errorf("err = %v, want ErrClosed", err)
	}

	closed := make(chan error, 1)
	go func() { closed <- s.Close(context.Background()) }()
	select {
	case <-closed:
		t.Fatal("Close returned with a request in flight")
	case <-time.After(20 * time.Millisecond):
	}
	inflight.Release()
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	if got := lc.log(); !equal(got, []string{"resume a", "suspend a"}) {
		t.Errorf("events = %v", got)
	}
}

// Many callers, few workers, mixed queues: every request is served exactly once
// and the pool limit is never exceeded.
func TestStress(t *testing.T) {
	lc := newFakeLC()
	lc.capacity = 6
	s := newSched(t, lc, Config{
		CapacityBackoffMin: time.Millisecond,
		CapacityBackoffMax: 5 * time.Millisecond,
		Queues: []QueueConfig{
			{Name: "a", Workers: 4, Sharable: true, Borrow: true, Policy: mustPolicy(t, "priority")},
			{Name: "b", Workers: 4, Sharable: true, Borrow: true, Policy: mustPolicy(t, "fifo"), Concurrency: 2, TimeSliceDur: time.Millisecond},
			{Name: "c", Workers: 0, Borrow: true, Policy: mustPolicy(t, "fifo"), IdleWaitDur: time.Millisecond},
		},
	})

	const callers, perCaller = 30, 40
	var wg sync.WaitGroup
	var mu sync.Mutex
	perActor := map[ActorRef]int{}
	errs := make(chan error, callers)
	for c := range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			queue := string(rune('a' + c%3))
			for i := range perCaller {
				actor := ActorRef{Atespace: queue, Name: fmt.Sprint((c + i) % 7)}
				l, err := s.Acquire(context.Background(), queue, Spec{Actor: actor, Priority: i % 4})
				if err != nil {
					errs <- err
					return
				}
				mu.Lock()
				perActor[actor]++
				limit := 1
				if queue == "b" {
					limit = 2
				}
				over := perActor[actor] > limit
				mu.Unlock()
				lc.mu.Lock()
				running := lc.running[actor]
				lc.mu.Unlock()
				if over || !running {
					errs <- fmt.Errorf("actor %s: over concurrency=%v running=%v", actor, over, running)
				}
				mu.Lock()
				perActor[actor]--
				mu.Unlock()
				l.Release()
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	waitFor(t, func() bool {
		for _, st := range s.Stats() {
			if st.Running != 0 || st.Depth != 0 || st.Runnable != 0 {
				return false
			}
		}
		return true
	})
	var granted uint64
	for _, st := range s.Stats() {
		granted += st.Granted
	}
	if granted != callers*perCaller {
		t.Errorf("granted = %d, want %d", granted, callers*perCaller)
	}
	lc.mu.Lock()
	defer lc.mu.Unlock()
	if len(lc.running) != 0 {
		t.Errorf("actors left running: %v", lc.running)
	}
}
