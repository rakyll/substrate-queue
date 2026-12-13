package sched

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
)

// nopLC resumes and releases instantly, so these benchmarks measure what the
// scheduler itself costs per request. In production that cost sits next to a
// resume and a suspend of hundreds of milliseconds each.
type nopLC struct{}

func (nopLC) Resume(context.Context, ActorRef, ReleaseMode) error  { return nil }
func (nopLC) Release(context.Context, ActorRef, ReleaseMode) error { return nil }

func benchSched(b *testing.B, queues ...QueueConfig) *Scheduler {
	b.Helper()
	for i := range queues {
		if queues[i].Policy == nil {
			p, err := NewPolicy(PolicyPriority, 0.1)
			if err != nil {
				b.Fatal(err)
			}
			queues[i].Policy = p
		}
	}
	s, err := New(Config{Queues: queues}, nopLC{}, nil)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { s.Close(context.Background()) })
	return s
}

func benchActors(n int) []ActorRef {
	actors := make([]ActorRef, n)
	for i := range actors {
		actors[i] = ActorRef{Atespace: "bench", Name: fmt.Sprint("a", i)}
	}
	return actors
}

// runParallel drives the scheduler from many more callers than workers, each
// request for the next of the given actors.
func runParallel(b *testing.B, s *Scheduler, queue string, actors []ActorRef) {
	b.Helper()
	var next atomic.Uint64
	ctx := context.Background()
	b.SetParallelism(16)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			n := next.Add(1)
			l, err := s.Acquire(ctx, queue, Spec{Actor: actors[n%uint64(len(actors))], Priority: int(n % 10)})
			if err != nil {
				b.Error(err)
				return
			}
			l.Release()
		}
	})
}

// One caller, one request at a time: the full cycle of queue, pick, resume,
// grant, release for a single request.
func BenchmarkActivation(b *testing.B) {
	s := benchSched(b, QueueConfig{Name: "q", Workers: 1})
	actor := benchActors(1)[0]
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		l, err := s.Acquire(ctx, "q", Spec{Actor: actor})
		if err != nil {
			b.Fatal(err)
		}
		l.Release()
	}
}

// Many callers over many actors, with more or fewer workers to serve them.
func BenchmarkThroughput(b *testing.B) {
	for _, workers := range []int{1, 8, 64} {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			s := benchSched(b, QueueConfig{Name: "q", Workers: workers})
			runParallel(b, s, "q", benchActors(1024))
		})
	}
}

// Every caller wants the same actor: requests pile onto one activation
// instead of each paying for its own.
func BenchmarkHotActor(b *testing.B) {
	s := benchSched(b, QueueConfig{Name: "q", Workers: 8})
	runParallel(b, s, "q", benchActors(1))
}

// All the work belongs to a queue with no workers, so every activation runs
// on a worker stolen from the other queue.
func BenchmarkWorkStealing(b *testing.B) {
	s := benchSched(b,
		QueueConfig{Name: "owner", Workers: 8, Lend: true},
		QueueConfig{Name: "guest", Workers: 0, Borrow: true},
	)
	runParallel(b, s, "guest", benchActors(1024))
}

// Admission into a queue that already holds a backlog: the cost of ranking a
// request and placing it, and of taking it out again.
func BenchmarkSubmitCancel(b *testing.B) {
	for _, depth := range []int{0, 1_000, 100_000} {
		b.Run(fmt.Sprintf("depth=%d", depth), func(b *testing.B) {
			s := benchSched(b, QueueConfig{Name: "q", Workers: 1})
			s.Freeze() // nothing is served; the backlog stays put
			for i, a := range benchActors(depth) {
				if _, err := s.Submit("q", Spec{Actor: a, Priority: i % 10}); err != nil {
					b.Fatal(err)
				}
			}
			actor := ActorRef{Atespace: "bench", Name: "new"}
			b.ReportAllocs()
			n := 0
			for b.Loop() {
				n++
				t, err := s.Submit("q", Spec{Actor: actor, Priority: n % 10})
				if err != nil {
					b.Fatal(err)
				}
				t.Cancel()
			}
		})
	}
}
