// Package substrate drives actor lifecycles through the Substrate control
// plane (ate-api).
package substrate

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/agent-substrate/substrate/pkg/proto/ateapipb"

	"github.com/rakyll/substrate-queue/internal/sched"
)

// Options says how to reach and authenticate to ate-api.
type Options struct {
	// Addr is the gRPC target, e.g. "dns:///api.ate-system.svc:443".
	Addr string
	// Insecure dials without TLS. For local development only: it cannot be
	// combined with a bearer token.
	Insecure bool
	// CAFile verifies the server; empty uses the system roots.
	CAFile string
	// ServerName overrides the name the server certificate must carry.
	ServerName string
	// TokenFile holds a bearer JWT, re-read as it rotates.
	TokenFile string
	// CertFile and KeyFile hold an mTLS client certificate, re-read as it
	// rotates. With no KeyFile, CertFile is a bundle holding both, as
	// Substrate's pod certificates are issued.
	CertFile, KeyFile string
	// ResumeTimeout and ReleaseTimeout bound each call.
	ResumeTimeout  time.Duration
	ReleaseTimeout time.Duration
}

// Client implements sched.Lifecycle against ate-api.
type Client struct {
	conn    *grpc.ClientConn
	api     ateapipb.ControlClient
	resume  time.Duration
	release time.Duration
}

// Dial builds a client. The connection is established lazily.
func Dial(o Options) (*Client, error) {
	var opts []grpc.DialOption
	switch {
	case o.Insecure:
		if o.TokenFile != "" || o.CertFile != "" {
			return nil, errors.New("refusing to send credentials over an insecure connection")
		}
		opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	default:
		tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: o.ServerName}
		if o.CAFile != "" {
			pem, err := os.ReadFile(o.CAFile)
			if err != nil {
				return nil, fmt.Errorf("reading CA file: %w", err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pem) {
				return nil, fmt.Errorf("no certificates in %s", o.CAFile)
			}
			tlsCfg.RootCAs = pool
		}
		if o.CertFile == "" && o.KeyFile != "" {
			return nil, errors.New("client key given without a certificate")
		}
		if o.CertFile != "" {
			load := func() (*tls.Certificate, error) {
				keyFile := o.KeyFile
				if keyFile == "" {
					keyFile = o.CertFile
				}
				c, err := tls.LoadX509KeyPair(o.CertFile, keyFile)
				if err != nil {
					return nil, fmt.Errorf("loading client certificate: %w", err)
				}
				return &c, nil
			}
			if _, err := load(); err != nil {
				return nil, err
			}
			tlsCfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return load() }
		}
		opts = append(opts, grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)))
		if o.TokenFile != "" {
			if _, err := (tokenFile(o.TokenFile)).GetRequestMetadata(context.Background()); err != nil {
				return nil, err
			}
			opts = append(opts, grpc.WithPerRPCCredentials(tokenFile(o.TokenFile)))
		}
	}
	// ate-api sits behind a headless Service; spread calls over its pods.
	opts = append(opts, grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}]}`))
	conn, err := grpc.NewClient(o.Addr, opts...)
	if err != nil {
		return nil, fmt.Errorf("dialing ate-api: %w", err)
	}
	return New(conn, o.ResumeTimeout, o.ReleaseTimeout), nil
}

// New wraps an existing connection.
func New(conn *grpc.ClientConn, resumeTimeout, releaseTimeout time.Duration) *Client {
	return &Client{conn: conn, api: ateapipb.NewControlClient(conn), resume: resumeTimeout, release: releaseTimeout}
}

// Close closes the connection.
func (c *Client) Close() error { return c.conn.Close() }

// tokenFile supplies the bearer token stored in a file, reading it on each
// call so that a rotated token is picked up.
type tokenFile string

func (f tokenFile) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	b, err := os.ReadFile(string(f))
	if err != nil {
		return nil, fmt.Errorf("reading bearer token: %w", err)
	}
	tok := strings.TrimSpace(string(b))
	if tok == "" {
		return nil, fmt.Errorf("bearer token file %s is empty", string(f))
	}
	return map[string]string{"authorization": "Bearer " + tok}, nil
}

func (tokenFile) RequireTransportSecurity() bool { return true }

func objectRef(a sched.ActorRef) *ateapipb.ObjectRef {
	return &ateapipb.ObjectRef{Atespace: a.Atespace, Name: a.Name}
}

func withTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if d <= 0 {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, d)
}

// Resume implements sched.Lifecycle. Substrate chooses the pool, from the
// worker selectors of the actor and its template; an actor that lands
// elsewhere than on the wanted pool is served all the same, with a warning.
func (c *Client) Resume(ctx context.Context, a sched.ActorRef, pool string, _ sched.ReleaseMode) error {
	ctx, cancel := withTimeout(ctx, c.resume)
	defer cancel()
	resp, err := c.api.ResumeActor(ctx, &ateapipb.ResumeActorRequest{Actor: objectRef(a)})
	if err != nil {
		return classifyResume(err)
	}
	if w := resp.GetActor().GetStatus().GetWorkerAssignment(); w != nil {
		if got := w.GetWorkerNamespace() + "/" + w.GetWorkerPool(); got != pool {
			slog.Warn("actor runs on a different worker pool than its queue's; check its workerSelector",
				"actor", a.String(), "pool", got, "want", pool)
		}
	}
	return nil
}

// PoolSizes returns how many actors each worker pool can hold, counting the
// workers that accept new ones. Pools are named <namespace>/<name>; a pool with
// no such workers is absent.
func (c *Client) PoolSizes(ctx context.Context) (map[string]int, error) {
	sizes := map[string]int{}
	req := &ateapipb.ListWorkersRequest{PageSize: 1000}
	for {
		resp, err := c.api.ListWorkers(ctx, req)
		if err != nil {
			return nil, fmt.Errorf("listing workers: %w", err)
		}
		for _, w := range resp.GetWorkers() {
			if w.GetStatus().GetState() == ateapipb.WorkerState_WORKER_STATE_ACTIVE {
				sizes[w.GetWorkerNamespace()+"/"+w.GetWorkerPool()] += int(w.GetStatus().GetCapacity().GetActors())
			}
		}
		if resp.GetNextPageToken() == "" {
			return sizes, nil
		}
		req.PageToken = resp.GetNextPageToken()
	}
}

// firstReadRetry is short because nothing runs until pool sizes are known.
const firstReadRetry = 5 * time.Second

// WatchPools reports the size of each of the given pools to set, once before
// it returns and then every interval until ctx ends. When Substrate cannot be
// asked, the last known sizes stand; until there are any, it is asked again
// every firstReadRetry.
func (c *Client) WatchPools(ctx context.Context, interval time.Duration, pools []string, set func(pool string, size int), log *slog.Logger) {
	last := map[string]int{}
	refresh := func() (ok bool) {
		cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		sizes, err := c.PoolSizes(cctx)
		if err != nil {
			if ctx.Err() == nil {
				log.Warn("reading worker pool sizes failed; keeping the last known ones", "err", err)
			}
			return false
		}
		for _, p := range pools {
			n := sizes[p]
			if old, known := last[p]; known && old == n {
				continue
			}
			last[p] = n
			if n == 0 {
				log.Warn("worker pool has no active workers; its queues wait", "pool", p)
			} else {
				log.Info("worker pool", "pool", p, "size", n)
			}
			set(p, n)
		}
		return true
	}
	known := refresh()
	go func() {
		for {
			wait := interval
			if !known {
				wait = min(interval, firstReadRetry)
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(wait):
				known = refresh() || known
			}
		}
	}()
}

// classifyResume sorts ResumeActor failures the way the atenet router does:
// an exhausted Substrate worker pool or an unreachable control plane is a capacity
// condition, a concurrent transition is worth retrying on the spot, and the
// rest will not get better by waiting.
func classifyResume(err error) error {
	switch status.Code(err) {
	case codes.OK:
		return nil
	case codes.ResourceExhausted, codes.Unavailable:
		return fmt.Errorf("%w: %w", sched.ErrCapacity, err)
	case codes.Aborted, codes.FailedPrecondition:
		return fmt.Errorf("%w: %w", sched.ErrRetry, err)
	default:
		return err
	}
}

// Release implements sched.Lifecycle.
func (c *Client) Release(ctx context.Context, a sched.ActorRef, mode sched.ReleaseMode) error {
	ctx, cancel := withTimeout(ctx, c.release)
	defer cancel()
	var err error
	switch mode {
	case sched.ReleaseSuspend:
		_, err = c.api.SuspendActor(ctx, &ateapipb.SuspendActorRequest{Actor: objectRef(a)})
	case sched.ReleasePause:
		_, err = c.api.PauseActor(ctx, &ateapipb.PauseActorRequest{Actor: objectRef(a)})
	default:
		return fmt.Errorf("unsupported release mode %q", mode)
	}
	switch status.Code(err) {
	case codes.OK:
		return nil
	case codes.NotFound:
		// The actor was deleted while it ran; there is nothing left to release.
		return nil
	case codes.Aborted, codes.Unavailable:
		return fmt.Errorf("%w: %w", sched.ErrRetry, err)
	default:
		return err
	}
}
