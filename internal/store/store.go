// Package store persists durable requests: the ones accepted for delivery
// whether or not their client is still connected. A request is written when
// it is admitted to the queue, marked running when it is handed to its actor,
// and replaced by its result when it completes, so that after a restart the
// queue can be rebuilt in order and results remain available to clients.
package store

import (
	"context"
	"net/http"
	"sync"
	"time"

	"github.com/agent-substrate/substrate-queue/internal/sched"
)

// State is where a durable request is in its life.
type State string

const (
	StateQueued  State = "queued"
	StateRunning State = "running"
	StateDone    State = "done"
)

// Record is everything needed to queue and deliver a request again.
type Record struct {
	ID       string         `json:"id"`
	Queue    string         `json:"queue"`
	Actor    sched.ActorRef `json:"actor"`
	Priority int            `json:"priority,omitempty"`
	Timeout  time.Duration  `json:"timeout,omitempty"`
	Enqueued time.Time      `json:"enqueued"`

	Method string      `json:"method"`
	URI    string      `json:"uri"`
	Host   string      `json:"host,omitempty"`
	Header http.Header `json:"header,omitempty"`
	Body   []byte      `json:"body,omitempty"`
}

// Result is the response to a durable request: the actor's, or the queue's
// own when the request never reached the actor.
type Result struct {
	// Outcome is "delivered" for an actor's response, and otherwise names
	// why the queue answered instead.
	Outcome   string      `json:"outcome"`
	Status    int         `json:"status"`
	Header    http.Header `json:"header,omitempty"`
	Body      []byte      `json:"body,omitempty"`
	Completed time.Time   `json:"completed"`
}

// Entry is a stored request. Record is nil only for an entry damaged in
// storage; Result is set once State is StateDone.
type Entry struct {
	ID     string
	State  State
	Record *Record
	Result *Result
}

// Store keeps durable requests. Implementations are safe for concurrent use.
type Store interface {
	// Put stores a newly queued request. It reports false, and stores
	// nothing, if a request with the same ID is already known.
	Put(ctx context.Context, rec *Record) (bool, error)
	// Get returns the entry for id, or nil if there is none.
	Get(ctx context.Context, id string) (*Entry, error)
	// SetRunning records that the request is being delivered.
	SetRunning(ctx context.Context, id string) error
	// Complete stores the request's result, which is kept for the store's
	// result TTL.
	Complete(ctx context.Context, id string, res *Result) error
	// Unfinished returns the entries that have no result yet, oldest first.
	Unfinished(ctx context.Context) ([]*Entry, error)
	Close() error
}

// Memory is a Store that lives and dies with the process. It gives durable
// requests their semantics (detached delivery, results by ID) without
// surviving a restart.
type Memory struct {
	ttl time.Duration

	mu      sync.Mutex
	entries map[string]*memEntry
	puts    int
}

type memEntry struct {
	Entry
	expires time.Time
}

// NewMemory returns an empty in-memory store keeping results for ttl.
func NewMemory(ttl time.Duration) *Memory {
	return &Memory{ttl: ttl, entries: map[string]*memEntry{}}
}

func (m *Memory) Put(_ context.Context, rec *Record) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	if m.puts++; m.puts%256 == 0 {
		for id, e := range m.entries {
			if e.expired(now) {
				delete(m.entries, id)
			}
		}
	}
	if e, ok := m.entries[rec.ID]; ok && !e.expired(now) {
		return false, nil
	}
	cp := *rec
	m.entries[rec.ID] = &memEntry{Entry: Entry{ID: rec.ID, State: StateQueued, Record: &cp}}
	return true, nil
}

func (e *memEntry) expired(now time.Time) bool { return !e.expires.IsZero() && now.After(e.expires) }

func (m *Memory) Get(_ context.Context, id string) (*Entry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[id]
	if !ok || e.expired(time.Now()) {
		return nil, nil
	}
	cp := e.Entry
	return &cp, nil
}

func (m *Memory) SetRunning(_ context.Context, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if e, ok := m.entries[id]; ok && e.State != StateDone {
		e.State = StateRunning
	}
	return nil
}

func (m *Memory) Complete(_ context.Context, id string, res *Result) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[id]
	if !ok {
		e = &memEntry{Entry: Entry{ID: id}}
		m.entries[id] = e
	}
	e.State, e.Result = StateDone, res
	e.expires = time.Now().Add(m.ttl)
	return nil
}

func (m *Memory) Unfinished(context.Context) ([]*Entry, error) { return nil, nil }

func (m *Memory) Close() error { return nil }
