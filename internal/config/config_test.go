package config

import (
	"strings"
	"testing"
	"time"
)

const sample = `
queues:
  - name: interactive
    workerpool:
      namespace: ate
      name: gpu
    policy: priority
    maxDepth: 500
    maxWait: 30s
  - name: batch
    workerpool:
      namespace: ate
      name: gpu
`

func TestParse(t *testing.T) {
	f, err := Parse([]byte(sample))
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := f.Build()
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Queues) != 2 {
		t.Fatalf("queues = %+v", cfg.Queues)
	}
	q := cfg.Queues[0]
	if q.Name != "interactive" || q.Policy.Name() != "priority" || q.Pool != "ate/gpu" || q.MaxDepth != 500 ||
		q.MaxWaitDur != 30*time.Second {
		t.Errorf("interactive = %+v", q)
	}
	// Everything but the name and the pool is optional: fifo, no limits.
	b := cfg.Queues[1]
	if b.Name != "batch" || b.Policy.Name() != "fifo" || b.Pool != "ate/gpu" || b.MaxDepth != 0 || b.MaxWaitDur != 0 {
		t.Errorf("batch = %+v", b)
	}
}

func TestParseErrors(t *testing.T) {
	for name, tc := range map[string]struct{ doc, want string }{
		"unknown field":     {"queues: [{name: q, workerpool: {namespace: ate, name: gpu}, timeSlice: 2s}]", "timeSlice"},
		"no queues":         {"queues: []", "no queues"},
		"unknown policy":    {"queues: [{name: q, workerpool: {namespace: ate, name: gpu}, policy: fair}]", "unknown policy"},
		"bad name":          {"queues: [{name: 'a b', workerpool: {namespace: ate, name: gpu}}]", "name"},
		"duplicate":         {"queues: [{name: q, workerpool: {namespace: ate, name: gpu}}, {name: q, workerpool: {namespace: ate, name: gpu}}]", "twice"},
		"no pool":           {"queues: [{name: q}]", "workerpool"},
		"no pool name":      {"queues: [{name: q, workerpool: {namespace: ate}}]", "workerpool.name"},
		"no pool namespace": {"queues: [{name: q, workerpool: {name: gpu}}]", "workerpool.namespace"},
		"bad pool name":     {"queues: [{name: q, workerpool: {namespace: ate, name: a/b}}]", "workerpool.name"},
		"workers setting":   {"queues: [{name: q, workerpool: {namespace: ate, name: gpu}, workers: 8}]", "workers"},
		"negative depth":    {"queues: [{name: q, workerpool: {namespace: ate, name: gpu}, maxDepth: -1}]", "negative"},
	} {
		_, err := Parse([]byte(tc.doc))
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want mention of %q", name, err, tc.want)
		}
	}
}
