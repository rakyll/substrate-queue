package sched

import "fmt"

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

// NewPolicy returns the named policy.
func NewPolicy(name string) (Policy, error) {
	switch name {
	case PolicyFIFO:
		return fifo{}, nil
	case PolicyPriority:
		return priority{}, nil
	default:
		return nil, fmt.Errorf("unknown policy %q (have %s, %s)", name, PolicyFIFO, PolicyPriority)
	}
}

// fifo runs requests in arrival order.
type fifo struct{}

func (fifo) Name() string          { return PolicyFIFO }
func (fifo) Rank(*Request) float64 { return 0 }

// priority runs the highest Priority first, and requests of equal priority in
// arrival order.
type priority struct{}

func (priority) Name() string { return PolicyPriority }

func (priority) Rank(r *Request) float64 { return -float64(r.Priority) }
