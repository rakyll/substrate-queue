package config

import (
	"strings"
	"testing"
	"time"
)

const sample = `
persistence:
  ttl: 10m
queues:
  - name: interactive
    workers: 8
    policy: priority
    aging: 0.5
    maxDepth: 500
    maxWait: 30s
  - name: batch
`

func TestParse(t *testing.T) {
	f, err := Parse([]byte(sample))
	if err != nil {
		t.Fatal(err)
	}
	if f.Persistence.TTL != 10*time.Minute {
		t.Errorf("ttl = %v", f.Persistence.TTL)
	}
	cfg, err := f.Build()
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Queues) != 2 {
		t.Fatalf("queues = %+v", cfg.Queues)
	}
	q := cfg.Queues[0]
	if q.Name != "interactive" || q.Policy.Name() != "priority" || q.Workers != 8 || q.MaxDepth != 500 ||
		q.MaxWaitDur != 30*time.Second || !q.Lend || !q.Borrow {
		t.Errorf("interactive = %+v", q)
	}
	// Everything but the name is optional: fifo, no workers of its own, no limits.
	b := cfg.Queues[1]
	if b.Name != "batch" || b.Policy.Name() != "fifo" || b.Workers != 0 || b.MaxDepth != 0 || b.MaxWaitDur != 0 {
		t.Errorf("batch = %+v", b)
	}
}

func TestDefaultTTL(t *testing.T) {
	f, err := Parse([]byte("queues: [{name: q, workers: 1}]"))
	if err != nil {
		t.Fatal(err)
	}
	if f.Persistence.TTL != DefaultTTL {
		t.Errorf("ttl = %v, want %v", f.Persistence.TTL, DefaultTTL)
	}
}

func TestParseErrors(t *testing.T) {
	for name, tc := range map[string]struct{ doc, want string }{
		"unknown field":     {"queues: [{name: q, workers: 1, timeSlice: 2s}]", "timeSlice"},
		"no queues":         {"persistence: {}", "no queues"},
		"unknown policy":    {"queues: [{name: q, workers: 1, policy: fair}]", "unknown policy"},
		"aging on fifo":     {"queues: [{name: q, workers: 1, aging: 1}]", "aging"},
		"negative aging":    {"queues: [{name: q, workers: 1, policy: priority, aging: -1}]", "aging"},
		"bad name":          {"queues: [{name: 'a b', workers: 1}]", "name"},
		"duplicate":         {"queues: [{name: q, workers: 1}, {name: q, workers: 1}]", "twice"},
		"no workers at all": {"queues: [{name: q}]", "no queue has any workers"},
		"negative depth":    {"queues: [{name: q, workers: 1, maxDepth: -1}]", "negative"},
		"negative ttl":      {"persistence: {ttl: -1s}\nqueues: [{name: q, workers: 1}]", "ttl"},
	} {
		_, err := Parse([]byte(tc.doc))
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want mention of %q", name, err, tc.want)
		}
	}
}
