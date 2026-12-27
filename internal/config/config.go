// Package config loads the atequeue configuration file.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"regexp"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/rakyll/substrate-queue/internal/sched"
)

// DefaultTTL is how long results are kept when the file does not say.
const DefaultTTL = time.Hour

// File is the configuration file.
type File struct {
	Persistence Persistence `yaml:"persistence"`
	// Queues lists the queues. A request names its queue; one that names
	// none goes to the first.
	Queues []Queue `yaml:"queues"`
}

// Persistence configures durable requests.
type Persistence struct {
	// TTL is how long a finished request's result stays retrievable.
	TTL time.Duration `yaml:"ttl"`
}

// Queue configures one queue.
type Queue struct {
	Name string `yaml:"name"`
	// WorkerPool is the Substrate WorkerPool the queue's actors run on.
	// Queues naming the same pool share it.
	WorkerPool WorkerPool `yaml:"workerpool"`
	// Policy is "fifo" (the default) or "priority".
	Policy string `yaml:"policy"`
	// MaxDepth caps queued requests; 0 means no cap.
	MaxDepth int `yaml:"maxDepth"`
	// MaxWaitDur caps how long a request may stay queued; 0 means no cap.
	MaxWaitDur time.Duration `yaml:"maxWait"`
}

// WorkerPool names a Kubernetes WorkerPool object.
type WorkerPool struct {
	Namespace string `yaml:"namespace"`
	Name      string `yaml:"name"`
}

func (p WorkerPool) String() string { return p.Namespace + "/" + p.Name }

// queueName is what a queue may be called: it travels in a header and labels
// metrics.
var queueName = regexp.MustCompile(`^[A-Za-z0-9._-]{1,63}$`)

// poolNamespace and poolName are what Kubernetes allows.
var (
	poolNamespace = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)
	poolName      = regexp.MustCompile(`^[a-z0-9]([-.a-z0-9]{0,251}[a-z0-9])?$`)
)

// Load reads and validates the file at name.
func Load(name string) (*File, error) {
	data, err := os.ReadFile(name)
	if err != nil {
		return nil, err
	}
	return Parse(data)
}

// Parse decodes and validates a configuration document.
func Parse(data []byte) (*File, error) {
	var f File
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("parsing config: %w", err)
	}
	if f.Persistence.TTL < 0 {
		return nil, errors.New("config: persistence.ttl must not be negative")
	}
	if f.Persistence.TTL == 0 {
		f.Persistence.TTL = DefaultTTL
	}
	if _, err := f.Build(); err != nil {
		return nil, err
	}
	return &f, nil
}

// Build turns the file into a scheduler configuration, with the queues in
// file order. Pool sizes are not in the file: they come from Substrate.
func (f *File) Build() (sched.Config, error) {
	var cfg sched.Config
	if len(f.Queues) == 0 {
		return cfg, errors.New("config: no queues")
	}
	for i, q := range f.Queues {
		if !queueName.MatchString(q.Name) {
			return cfg, fmt.Errorf("config: queues[%d]: name %q must be 1-63 characters of a-z A-Z 0-9 . _ -", i, q.Name)
		}
		if !poolNamespace.MatchString(q.WorkerPool.Namespace) {
			return cfg, fmt.Errorf("config: queue %q: workerpool.namespace %q is missing or not a Kubernetes name", q.Name, q.WorkerPool.Namespace)
		}
		if !poolName.MatchString(q.WorkerPool.Name) {
			return cfg, fmt.Errorf("config: queue %q: workerpool.name %q is missing or not a Kubernetes name", q.Name, q.WorkerPool.Name)
		}
		name := q.Policy
		if name == "" {
			name = sched.PolicyFIFO
		}
		policy, err := sched.NewPolicy(name)
		if err != nil {
			return cfg, fmt.Errorf("config: queue %q: %v", q.Name, err)
		}
		cfg.Queues = append(cfg.Queues, sched.QueueConfig{
			Name:       q.Name,
			Pool:       q.WorkerPool.String(),
			Policy:     policy,
			MaxDepth:   q.MaxDepth,
			MaxWaitDur: q.MaxWaitDur,
		})
	}
	if err := sched.Validate(cfg); err != nil {
		return cfg, fmt.Errorf("config: %w", err)
	}
	return cfg, nil
}
