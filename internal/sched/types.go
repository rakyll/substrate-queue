// Package sched schedules requests onto Substrate actors.
//
// An actor with pending requests is the runnable unit. A worker is the right
// to keep one actor resumed: it takes the best-ranked actor off a run queue,
// resumes it, delivers its requests and releases it again. Each queue owns a
// fixed number of workers and one run queue, shared by those workers and
// ordered by the queue's policy. A worker whose queue is empty steals the best
// actor of another queue, in random victim order, and gives the actor up as
// soon as its own queue has work. Every FairnessTick-th pick a worker steals
// first, so a queue that only ever borrows is not starved by a busy lender.
//
// Workers have no queue of their own, and stealing takes one actor at a time,
// always the victim queue's best. A shared run queue keeps policy order exact.
package sched

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ActorRef names an actor.
type ActorRef struct {
	Atespace string
	Name     string
}

func (r ActorRef) String() string { return r.Atespace + "/" + r.Name }

// ReleaseMode is what a worker does to an actor it is done with.
type ReleaseMode string

const (
	// ReleaseSuspend checkpoints the actor to durable storage and frees its worker pod.
	ReleaseSuspend ReleaseMode = "suspend"
	// ReleasePause checkpoints the actor node-locally and frees its worker pod.
	ReleasePause ReleaseMode = "pause"
	// ReleaseNone leaves the actor running.
	ReleaseNone ReleaseMode = "none"
)

// Lifecycle moves actors on and off worker pods. Implementations apply their own
// timeouts and must be safe for concurrent use.
type Lifecycle interface {
	// Resume returns once the actor is running. release is how the actor
	// will be released afterwards, for implementations that keep track of
	// what they have resumed. Wrap ErrCapacity when no worker pod is available
	// and ErrRetry when the actor is mid-transition; any other error fails
	// the actor's queued requests.
	Resume(ctx context.Context, actor ActorRef, release ReleaseMode) error
	// Release suspends or pauses the actor. Wrap ErrRetry for a failure worth
	// another attempt.
	Release(ctx context.Context, actor ActorRef, mode ReleaseMode) error
}

var (
	// ErrCapacity marks a resume that failed because the Substrate worker pool (or the
	// control plane) has no room right now. The actor's queue stops resuming
	// until a probe succeeds.
	ErrCapacity = errors.New("no capacity")
	// ErrRetry marks a lifecycle call that failed on a condition specific to
	// the actor that is expected to clear, such as a concurrent transition.
	ErrRetry = errors.New("retry")

	// ErrQueueFull rejects a request at admission.
	ErrQueueFull = errors.New("queue full")
	// ErrEvicted fails a queued request displaced by a better-ranked arrival.
	ErrEvicted = errors.New("evicted from queue")
	// ErrExpired fails a request that waited past its deadline.
	ErrExpired = errors.New("queue wait deadline exceeded")
	// ErrClosed fails requests queued or arriving during shutdown.
	ErrClosed = errors.New("scheduler closed")
	// ErrUnknownQueue rejects a request naming a queue that does not exist.
	ErrUnknownQueue = errors.New("unknown queue")
	// ErrQueueConflict rejects a request for an actor that already has
	// requests in a different queue.
	ErrQueueConflict = errors.New("actor is queued in another queue")
)

// ResumeError fails the requests queued for an actor that could not be resumed.
type ResumeError struct {
	Actor ActorRef
	Err   error
}

func (e *ResumeError) Error() string { return fmt.Sprintf("resume %s: %v", e.Actor, e.Err) }
func (e *ResumeError) Unwrap() error { return e.Err }

// Overflow is what a full queue does with a new request.
type Overflow string

const (
	// OverflowReject turns the new request away.
	OverflowReject Overflow = "reject"
	// OverflowEvict drops the worst-ranked queued request when the new one
	// outranks it, and turns the new one away otherwise.
	OverflowEvict Overflow = "evict"
)

// QueueConfig describes one queue.
type QueueConfig struct {
	Name string
	// Workers is how many actors the queue may keep resumed on its own account.
	// A queue with no workers runs only on workers it borrows.
	Workers int
	// Sharable lets the queue's idle workers run other queues' actors.
	Sharable bool
	// Borrow lets other queues' idle workers run this queue's actors.
	Borrow bool
	// Policy ranks the queue's requests.
	Policy Policy
	// MaxDepth caps queued requests; 0 means no cap.
	MaxDepth int
	// MaxDepthPerActor caps queued requests per actor; 0 means no cap.
	MaxDepthPerActor int
	Overflow         Overflow
	// MaxWaitDur caps how long a request may stay queued; 0 means no cap.
	MaxWaitDur time.Duration
	// Concurrency is how many requests an actor is handed at once.
	Concurrency int
	// TimeSliceDur is how long a resumed actor keeps its worker while a
	// better-ranked actor waits. Zero follows the policy order exactly, at
	// the cost of a suspend and resume each time the order alternates.
	TimeSliceDur time.Duration
	// IdleWaitDur keeps an actor resumed this long after its last request, in
	// case another arrives. Waiting work cuts it short.
	IdleWaitDur time.Duration
	Release     ReleaseMode
}

// Config describes a Scheduler.
type Config struct {
	Queues []QueueConfig
	// FairnessTick makes every n-th pick of a lending worker steal before it
	// looks at its own queue. Defaults to 61.
	FairnessTick int
	// ResumeRetryBudget bounds retries of a resume failing with ErrRetry.
	ResumeRetryBudget time.Duration
	// CapacityBackoffMin and CapacityBackoffMax bound the pause between
	// resume probes while a queue is out of capacity.
	CapacityBackoffMin time.Duration
	CapacityBackoffMax time.Duration
	// ReleaseAttempts is how often a release failing with ErrRetry is tried.
	ReleaseAttempts int
}

// Spec describes a request to queue.
type Spec struct {
	Actor    ActorRef
	Priority int
	// Timeout caps the queue wait below the queue's MaxWaitDur; 0 uses MaxWaitDur.
	Timeout time.Duration
	// Enqueued backdates a request recovered from persistent storage, so that
	// it keeps the rank and deadline it had; zero means now. Recovered
	// requests must be submitted oldest first.
	Enqueued time.Time
}

// Request is a queued request as a Policy sees it.
type Request struct {
	Actor    ActorRef
	Priority int
	Enqueued time.Time
	// Deadline is when the request stops waiting; zero means never.
	Deadline time.Time

	seq   uint64
	rank  float64
	index int
	actor *actor
	// done is closed once lease or err is set.
	done  chan struct{}
	lease *Lease
	err   error
}

// before reports whether r runs ahead of o.
func (r *Request) before(o *Request) bool {
	if r.rank != o.rank {
		return r.rank < o.rank
	}
	return r.seq < o.seq
}

// QueueStats is a point-in-time view of one queue.
type QueueStats struct {
	Name   string
	Policy string
	// Depth is the number of queued requests.
	Depth int
	// Runnable is the number of actors waiting for a worker.
	Runnable int
	// Running is the number of the queue's actors holding a worker.
	Running int
	// Workers counts the queue's own workers by what they are doing.
	Workers, WorkersIdle, WorkersLingering, WorkersLent int
	// CapacityBlocked is true while resumes are held back after ErrCapacity.
	CapacityBlocked bool

	Admitted, Granted, Rejected, Evicted, Expired, Canceled uint64
	Resumes, ResumeFailures, CapacityBlocks                 uint64
	Releases, ReleaseFailures                               uint64
	// Yields counts actors released with requests still queued.
	Yields uint64
	// Borrows counts activations of this queue's actors on another queue's worker.
	Borrows uint64
}
