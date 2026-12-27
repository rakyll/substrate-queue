// Command atequeue is a priority queuing gateway for Agent Substrate. It
// accepts HTTP requests addressed to actors, queues them, and for each actor
// in turn resumes it, delivers its requests through the Substrate router and
// suspends it again.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"slices"
	"syscall"
	"time"

	"github.com/rakyll/substrate-queue/internal/config"
	"github.com/rakyll/substrate-queue/internal/gateway"
	"github.com/rakyll/substrate-queue/internal/sched"
	"github.com/rakyll/substrate-queue/internal/store"
	"github.com/rakyll/substrate-queue/internal/substrate"
)

// poolRefresh is how often worker pool sizes are read from Substrate.
const poolRefresh = time.Minute

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	slog.SetDefault(log)
	if err := run(log); err != nil {
		log.Error("atequeue failed", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	var (
		configPath  = flag.String("config", "", "path to the queue configuration file (required)")
		listen      = flag.String("listen", ":8080", "address serving actor requests")
		adminListen = flag.String("admin-listen", ":9090", "address serving /healthz, /readyz, /metrics and /statusz")
		routerURL   = flag.String("router-url", "http://atenet-router.ate-system.svc", "Substrate router to deliver requests through")
		maxBody     = flag.Int64("max-buffered-body", gateway.DefaultMaxBufferedBody, "largest request body, in bytes, buffered while queued; larger bodies are streamed at dispatch (-1 buffers nothing)")
		redisURL    = flag.String("redis-url", os.Getenv("ATEQUEUE_REDIS_URL"), "Redis holding durable requests, as redis://[user:password@]host:port[/db] or rediss://...; prefer the ATEQUEUE_REDIS_URL environment variable when the URL carries a password (default: durable requests are kept in memory and lost on restart)")
		tlsCert     = flag.String("tls-cert", "", "certificate for serving actor requests over TLS (default: cleartext HTTP/1.1 and HTTP/2)")
		tlsKey      = flag.String("tls-key", "", "key for --tls-cert")
		shutdown    = flag.Duration("shutdown-timeout", 30*time.Second, "how long shutdown waits for in-flight requests and for their actors to be released")
		api         substrate.Options
	)
	flag.StringVar(&api.Addr, "ateapi-address", "dns:///api.ate-system.svc:443", "gRPC target of ate-api")
	flag.StringVar(&api.CAFile, "ateapi-ca-file", "", "CA bundle verifying ate-api (default: system roots)")
	flag.StringVar(&api.ServerName, "ateapi-server-name", "", "name expected on ate-api's certificate (default: from the address)")
	flag.StringVar(&api.TokenFile, "ateapi-token-file", "", "file holding a bearer JWT for ate-api")
	flag.StringVar(&api.CertFile, "ateapi-client-cert", "", "mTLS client certificate for ate-api, or a bundle holding certificate and key")
	flag.StringVar(&api.KeyFile, "ateapi-client-key", "", "mTLS client key, when not bundled with the certificate")
	flag.BoolVar(&api.Insecure, "ateapi-insecure", false, "dial ate-api without TLS or credentials (local development only)")
	flag.DurationVar(&api.ResumeTimeout, "resume-timeout", 2*time.Minute, "deadline for one ResumeActor call")
	flag.DurationVar(&api.ReleaseTimeout, "release-timeout", 5*time.Minute, "deadline for one SuspendActor or PauseActor call")
	flag.Parse()

	if *configPath == "" {
		return errors.New("--config is required")
	}
	if (*tlsCert == "") != (*tlsKey == "") {
		return errors.New("--tls-cert and --tls-key go together")
	}
	file, err := config.Load(*configPath)
	if err != nil {
		return err
	}
	schedCfg, err := file.Build()
	if err != nil {
		return err
	}
	router, err := url.Parse(*routerURL)
	if err != nil {
		return fmt.Errorf("--router-url: %w", err)
	}

	client, err := substrate.Dial(api)
	if err != nil {
		return err
	}
	defer client.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// With Redis, hold the leader lock before touching the queue: two
	// schedulers would each resume and suspend the same actors.
	var (
		requests  store.Store
		lost      <-chan struct{}
		lifecycle sched.Lifecycle = client
	)
	if *redisURL != "" {
		rs, err := store.NewRedis(ctx, store.RedisOptions{URL: *redisURL, TTL: file.Persistence.TTL})
		if err != nil {
			return err
		}
		defer rs.Close()
		var release func()
		if lost, release, err = rs.Lead(ctx, log); err != nil {
			return err
		}
		defer release()
		requests = rs

		// Journal activations, and release the actors a previous process
		// resumed but did not live to suspend.
		journaled := store.NewJournaled(client, rs, log)
		n, err := journaled.ReleaseLeftovers(ctx)
		if err != nil {
			return err
		}
		if n > 0 {
			log.Info("released actors left running by a previous process", "actors", n)
		}
		lifecycle = journaled
	} else {
		log.Warn("no --redis-url: durable requests are kept in memory and will not survive a restart")
	}

	var queueNames, pools []string
	for _, q := range schedCfg.Queues {
		queueNames = append(queueNames, q.Name)
		if !slices.Contains(pools, q.Pool) {
			pools = append(pools, q.Pool)
		}
	}
	scheduler, err := sched.New(schedCfg, lifecycle, log)
	if err != nil {
		return err
	}
	gw, err := gateway.New(gateway.Options{
		Scheduler:       scheduler,
		Queues:          queueNames,
		RouterURL:       router,
		MaxBufferedBody: *maxBody,
		Log:             log,
		Store:           requests,
		Durable:         gateway.DurableOptions{TTL: file.Persistence.TTL},
	})
	if err != nil {
		return err
	}
	client.WatchPools(ctx, poolRefresh, pools, scheduler.SetPoolSize, log)
	requeued, closed, err := gw.Recover(ctx)
	if err != nil {
		return fmt.Errorf("recovering stored requests: %w", err)
	}
	if requeued+closed > 0 {
		log.Info("recovered stored requests", "requeued", requeued, "settled", closed)
	}

	// No read or write deadline on actor traffic: requests wait in the queue
	// and responses stream for as long as the actor takes.
	// HTTP/1.1 and HTTP/2 share the port, with or without TLS, so plain HTTP
	// clients and gRPC clients are both served.
	data := &http.Server{Addr: *listen, Handler: gw, ReadHeaderTimeout: 10 * time.Second, Protocols: gateway.ServerProtocols()}
	admin := &http.Server{Addr: *adminListen, Handler: gw.AdminHandler(), ReadHeaderTimeout: 10 * time.Second}

	errc := make(chan error, 2)
	for _, srv := range []*http.Server{data, admin} {
		go func() {
			var err error
			if srv == data && *tlsCert != "" {
				err = srv.ListenAndServeTLS(*tlsCert, *tlsKey)
			} else {
				err = srv.ListenAndServe()
			}
			if !errors.Is(err, http.ErrServerClosed) {
				errc <- fmt.Errorf("serving %s: %w", srv.Addr, err)
			}
		}()
	}
	for _, q := range schedCfg.Queues {
		log.Info("queue", "name", q.Name, "policy", q.Policy.Name(), "workerpool", q.Pool)
	}
	log.Info("atequeue serving", "listen", *listen, "admin", *adminListen, "router", router.String(), "ateapi", api.Addr)

	select {
	case err = <-errc:
	case <-lost:
		err = errors.New("lost the Redis leader lock")
	case <-ctx.Done():
		log.Info("shutting down")
	}
	stop()

	// Queued requests are failed so their clients can retry elsewhere;
	// requests already with an actor finish, then every actor is released.
	gw.SetReady(false)
	scheduler.Drain()
	sctx, cancel := context.WithTimeout(context.Background(), *shutdown)
	defer cancel()
	if serr := data.Shutdown(sctx); serr != nil {
		log.Warn("in-flight requests cut off", "err", serr)
		data.Close()
	}
	if serr := gw.Close(sctx); serr != nil {
		log.Warn("durable deliveries cut off", "err", serr)
	}
	if serr := scheduler.Close(sctx); serr != nil {
		log.Error("shutdown gave up waiting; some actors may still be running", "err", serr)
	}
	admin.Close()
	return err
}
