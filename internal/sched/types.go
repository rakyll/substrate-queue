// Package sched schedules requests onto Substrate actors.
//
// An actor with pending requests is the runnable unit. Every queue runs on a
// worker pool, and each pool has as many workers as it can hold actors. A
// worker is the right to keep one actor resumed: it takes the best-ranked
// actor off a run queue, resumes it, delivers its requests and releases it
// again. Each queue has one run queue, ordered by the queue's policy.
//
// Queues on the same pool share its workers evenly. A worker picks from the
// waiting queue with the fewest actors running, and an actor gives its worker
// up when that lets a waiting queue catch up with its own. A queue that is
// alone on a busy pool uses all of it. Queues on different pools never affect
// each other.
//
// Workers have no queue of their own: a shared run queue keeps policy order
// exact.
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
	// Resume returns once the actor is running. pool is the worker pool it
	// is expected to run on, and release is how it will be released
	// afterwards, for implementations that keep track of what they have
	// resumed. Wrap ErrCapacity when no worker pod is available
	// and ErrRetry when the actor is mid-transition; any other error fails
	// the actor's queued requests.
	Resume(ctx context.Context, actor ActorRef, pool string, release ReleaseMode) error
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
	// Pool is the worker pool the queue's actors run on. Queues naming the
	// same pool share it.
	Pool string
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
	// PoolSizes is how many actors each pool can hold to begin with; a pool
	// that is not listed starts empty. SetPoolSize changes it later.
	PoolSizes map[string]int
	// ResumeRetryBudget bounds retries of a resume failing with ErrRetry.
	ResumeRetryBudget time.Duration
	// CapacityBackoffMin and CapacityBackoffMax bound the pause between
	// resume probes while a queue is out of capacity.
	CapacityBackoffMin time.Duration
	CapacityBackoffMax time.Duration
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
	Pool   string
	Policy string
	// Depth is the number of queued requests.
	Depth int
	// Runnable is the number of actors waiting for a worker.
	Runnable int
	// Running is the number of the queue's actors holding a worker.
	Running int
	// CapacityBlocked is true while resumes are held back after ErrCapacity.
	CapacityBlocked bool

	Admitted, Granted, Rejected, Evicted, Expired, Canceled uint64
	Resumes, ResumeFailures, CapacityBlocks                 uint64
	Releases, ReleaseFailures                               uint64
	// Yields counts actors released with requests still queued.
	Yields uint64
}

// PoolStats is a point-in-time view of one worker pool.
type PoolStats struct {
	Name string
	// Size is how many actors the pool can hold.
	Size int
	// Workers is the number of workers. It exceeds Size for a while after the
	// pool shrinks, until enough workers are done with their actors.
	Workers int
	// Idle workers have no actor. Lingering ones keep an idle actor warm.
	Idle, Lingering int
}
