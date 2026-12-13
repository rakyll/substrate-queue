package sched

import (
	"fmt"
	"math"
	"time"
)

// Policy orders the requests of one queue. Rank is called once, at admission,
// and the request with the lowest rank runs first; ties run in arrival order.
// A rank is fixed for the life of the request, which is what lets the queue
// keep requests in a heap.
type Policy interface {
	Name() string
	Rank(r *Request) float64
}

// Policy names.
const (
	PolicyFIFO     = "fifo"
	PolicyPriority = "priority"
)

// NewPolicy returns the named policy. aging applies to the priority policy
// only: it is the priority a request gains per second queued, and zero means
// none.
func NewPolicy(name string, aging float64) (Policy, error) {
	if aging < 0 || math.IsNaN(aging) || math.IsInf(aging, 0) {
		return nil, fmt.Errorf("aging must be a finite number >= 0")
	}
	switch name {
	case PolicyFIFO:
		if aging != 0 {
			return nil, fmt.Errorf("aging applies to the %s policy, not %s", PolicyPriority, PolicyFIFO)
		}
		return fifo{}, nil
	case PolicyPriority:
		return priority{aging: aging, epoch: time.Now()}, nil
	default:
		return nil, fmt.Errorf("unknown policy %q (have %s, %s)", name, PolicyFIFO, PolicyPriority)
	}
}

// fifo runs requests in arrival order.
type fifo struct{}

func (fifo) Name() string          { return PolicyFIFO }
func (fifo) Rank(*Request) float64 { return 0 }

// priority runs the highest Priority first, and requests of equal priority in
// arrival order. With aging, a request's effective priority grows by aging
// for every second it has been queued, so a low priority is delayed rather
// than starved: it overtakes a request d priorities above it once it has
// waited d/aging seconds longer.
//
// Every request ages at the same rate, so comparing effective priorities at
// any one instant gives the same answer as comparing
// aging*enqueueTime - priority, which never changes while a request waits.
// That is what lets a rank be fixed at admission.
type priority struct {
	aging float64
	// epoch keeps enqueue times small enough to add priorities to exactly.
	epoch time.Time
}

func (priority) Name() string { return PolicyPriority }

func (p priority) Rank(r *Request) float64 {
	return p.aging*r.Enqueued.Sub(p.epoch).Seconds() - float64(r.Priority)
}
