# atequeue

A priority queuing gateway for [Agent Substrate](../substrate).

Substrate multiplexes many mostly-idle actors onto a few worker pods. Its router
resumes an actor when a request arrives, but it does not decide *which*
request gets the next free worker pod, and it leaves suspending the actor to
someone else. `atequeue` sits in front of the router and does both:

1. **accepts** an HTTP request addressed to an actor and puts it in a queue;
2. when the queue's policy says it is that actor's turn, **resumes** the actor
   (`ResumeActor` on ate-api);
3. **delivers** the request through the Substrate router and returns the
   response;
4. once the actor has nothing left to do, **suspends** it (`SuspendActor`),
   freeing its worker pod for the next actor in line.

```
client ──HTTP──▶ atequeue ──HTTP──▶ atenet-router ──▶ actor
                    │  ▲
     ResumeActor /  │  │  queued requests, results,
     SuspendActor   ▼  ▼  activation journal
                 ate-api   Redis
```

## How it schedules

The scheduler is modeled on the Go runtime's work-stealing scheduler.

| Go runtime | atequeue |
| --- | --- |
| goroutine (G) | an **actor** with queued requests: the unit that gets scheduled |
| processor (P) | a **worker**: the right to keep one actor resumed |
| local run queue | a **queue**'s run queue, ordered by the queue's policy |
| work stealing | a worker whose queue is empty runs another queue's best actor |
| global queue checked every 61st tick | every 61st pick, a worker steals *before* looking at its own queue |
| preemption | an actor gives up its worker when another actor's request outranks its next one |

Two similar words mean different things here. A **worker** is atequeue's: a
scheduling loop that keeps one actor resumed at a time. A **worker pod** is
Substrate's: the Kubernetes pod an actor runs in while resumed.

A worker runs a loop: take the best-ranked actor, resume it, hand out its
requests, release it, repeat. Requests are ranked individually, and an actor
ranks as its best request.

* **Queues own workers.** `workers` is the number of actors a queue may keep
  resumed on its own account. Size the total to the Substrate worker pool.
* **Idle workers steal.** A worker whose queue is empty runs another queue's best
  actor, trying victims in random order. A queue with no `workers` runs only on
  borrowed ones.
* **Owners get their worker back.** An actor on a borrowed worker gives it up at
  the next request boundary once the worker's own queue has work.
* **Nobody starves.** Every 61st pick steals first, so a queue that only
  borrows still makes progress against a lender that is never idle.
* **One activation, many requests.** Requests for an actor that is already
  resumed are delivered on the same activation, one at a time. The actor is
  suspended as soon as it has none left, or as soon as another actor's request
  outranks its next one. Every activation serves at least one request.
* **An exhausted Substrate worker pool is backpressure, not an error.** When
  `ResumeActor` reports no free worker pod, the queue stops resuming and probes
  with a single resume after an exponential backoff (50ms to 1s). Queued
  requests keep their place.

### Policies

Each queue has one ordering policy.

| `policy` | Order |
| --- | --- |
| `fifo` (default) | arrival order |
| `priority` | highest `ate-queue-priority` first, arrival order within a priority |

Strict priority starves: under a steady stream of high-priority requests, a
low-priority one waits until `maxWait` and gets a 504. `aging` prevents that.
It is the priority a request gains per second queued, so a request overtakes
one *d* priorities above it once it has waited *d* / `aging` seconds longer.
With `aging: 0.1`, a priority-0 request passes a fresh priority-9 one after 90
seconds. Aging survives a restart: recovered requests keep their arrival time.

Adding one means implementing `sched.Policy` (a name and a rank function) and
listing it in `sched.NewPolicy`.

## Try it locally

`cmd/fakesubstrate` stands in for ate-api and the router, with a Substrate worker pool
of fixed size.

```sh
go build -o bin/ ./cmd/...

bin/fakesubstrate -workers 2 &
bin/atequeue --config config.example.yaml \
  --router-url http://127.0.0.1:7080 \
  --ateapi-address 127.0.0.1:7443 --ateapi-insecure &

# resume → deliver → suspend
curl -i -H 'ate-target-actor: demo/a' http://127.0.0.1:8080/hello

# queue state
curl -s http://127.0.0.1:9090/statusz
```

Add `--redis-url redis://127.0.0.1:6379` to persist durable requests.

## Sending requests

Send the request you would send to the Substrate router to atequeue instead.

| Request header | Meaning |
| --- | --- |
| `ate-target-actor` | `<atespace>/<actor>`, as for the router. Required. |
| `ate-queue` | Queue to join. Without it the request joins the first queue in the config. |
| `ate-queue-priority` | Integer priority from 0 (default) to 9, clamped to that range. Only `priority` queues look at it. |
| `ate-queue-timeout` | Longest time to wait in the queue: a duration (`1.5s`) or seconds. Can only shorten `maxWait`. |
| `ate-queue-request-id` | Makes the request durable and idempotent (see below). |
| `ate-queue-mode: async` | Answer `202` once queued instead of holding the connection. |

The response carries `ate-queue` (the queue used) and `ate-queue-wait-ms`.

| Status | When |
| --- | --- |
| the actor's | delivered |
| `404` | bad actor reference, unknown queue, or the actor does not exist |
| `409` | the actor has requests waiting in a different queue (an actor is served from one queue at a time) |
| `429` | queue full |
| `503` | the actor could not be resumed, or the gateway is shutting down |
| `504` | waited longer than `maxWait` / `ate-queue-timeout` |

Clients are not authenticated by atequeue: anyone who can reach it can name
any queue and any priority. Put it behind whatever authenticates callers
today.

### HTTP/2 and gRPC

The actor port speaks HTTP/1.1 and HTTP/2 side by side, in the clear (h2c) or
over TLS with `--tls-cert` / `--tls-key`. gRPC clients connect to it directly
and name the actor in call metadata:

```go
conn, _ := grpc.NewClient("atequeue:8080", grpc.WithTransportCredentials(insecure.NewCredentials()))
ctx := metadata.AppendToOutgoingContext(ctx, "ate-target-actor", "demo/a", "ate-queue-priority", "7")
resp, err := pb.NewAgentClient(conn).Run(ctx, req)
```

* Unary, server-streaming, client-streaming and bidirectional calls are all
  proxied, with trailers. gRPC calls travel to the Substrate router over
  HTTP/2; other requests use HTTP/1.1, whichever protocol the client used.
* What the queue has to say arrives as a gRPC status: `RESOURCE_EXHAUSTED`
  (queue full), `DEADLINE_EXCEEDED` (waited too long), `NOT_FOUND` (bad actor
  or queue), `ABORTED` (actor busy in another queue), `UNAVAILABLE` (actor
  could not be resumed, or shutting down), `INVALID_ARGUMENT`.
* The call's deadline (`grpc-timeout`) bounds its queue wait, and the actor
  receives what is left of it.
* A stream keeps its actor resumed, and its worker taken, for as long as it is
  open, whether or not anything is flowing. An actor is handed one request at
  a time, so other calls for the same actor wait behind an open stream.
* gRPC calls cannot be durable: `ate-queue-request-id` and
  `ate-queue-mode: async` are answered `UNIMPLEMENTED`.

### Streaming requests

A request with neither `ate-queue-request-id` nor `ate-queue-mode` is proxied:
the body and the response are streamed, with no size limit, and the actor
stays resumed until the response ends. If the client hangs up while queued,
the request leaves the queue and its actor is not resumed. (Over HTTP/1, Go
only notices a client hanging up once the request body has been read, so
bodies up to `--max-buffered-body` are read at admission; a larger body holds
its place until dispatch or `maxWait`. HTTP/2 has no such limit.)

These requests live only as long as their connection, so there is nothing to
persist.

### Durable requests

A request with `ate-queue-request-id` or `ate-queue-mode: async` is
**durable**: it is stored when admitted, runs whether or not the client stays
connected, and its result is kept for `persistence.ttl`.

```sh
# Queue it and return immediately.
curl -i -H 'ate-target-actor: demo/a' -H 'ate-queue-mode: async' -d '{"task": 1}' \
  http://127.0.0.1:8080/run
# HTTP/1.1 202 Accepted
# Ate-Queue-Request-Id: 5f0c…
# Location: /_atequeue/requests/5f0c…

# Fetch the result; ?wait= long-polls (up to 1m).
curl -i 'http://127.0.0.1:8080/_atequeue/requests/5f0c…?wait=30s'

# Cancel while still queued (409 once it is with the actor).
curl -X DELETE http://127.0.0.1:8080/_atequeue/requests/5f0c…
```

* `GET /_atequeue/requests/<id>` replays the stored response (status, headers,
  body) with `ate-queue-outcome: delivered`, or answers `202` with the state
  (`queued`, `running`) while there is no result. When the queue answered
  instead of the actor, the outcome says why: `expired`, `canceled`,
  `resume_failed`, `delivery_failed`, `response_too_large`, `interrupted`.
* A request ID you choose is an idempotency key. Sending it again attaches to
  the request in progress or replays its result; the actor sees the request
  once. Without `async`, the connection is held for the response, and a client
  that reconnects with the same ID picks up where it left off.
* Durable requests are buffered, not streamed: bodies up to 1 MiB (else
  `413`), responses up to 4 MiB, and one delivery may take up to 10 minutes.

## Persistence (Redis)

With `--redis-url` (or `ATEQUEUE_REDIS_URL`, preferable when the URL carries a
password), atequeue keeps its state in Redis under four keys:

| Key | Contents |
| --- | --- |
| `{atequeue}:req:<id>` | a durable request, its state, and finally its result (expires `ttl` after completion) |
| `{atequeue}:pending` | IDs of unfinished requests, ordered by arrival |
| `{atequeue}:active` | actors atequeue has resumed and not yet released |
| `{atequeue}:leader` | the leader lock |

On startup atequeue:

1. takes the **leader lock**. Only one instance schedules at a time; a second
   one stands by until the lock is released or expires (15s after a crash).
   Two schedulers would resume and suspend each other's actors.
2. **releases leftover actors**: any actor the previous process resumed and
   did not live to suspend.
3. **re-queues unfinished requests** with their original arrival time, so they
   keep their rank and their deadline.

A request that was *with its actor* when the process died is completed as
`interrupted` (503) rather than delivered again, because the actor may already
have acted on it. Delivery is at-most-once from that point; the client decides
whether to send it again.

A graceful shutdown (SIGTERM) lets requests already with an actor finish,
suspends every actor, and leaves queued durable requests in Redis for the next
process. Queued streaming requests get `503` with `Retry-After`.

Without Redis, durable requests work the same but are kept in memory and do
not survive a restart, and leftover actors are not tracked.

Stored requests include their headers and bodies. Treat the Redis instance as
holding whatever your clients send, credentials included.

## Configuration

The whole file ([`config.example.yaml`](config.example.yaml)):

```yaml
persistence:
  ttl: 1h              # how long a durable request's result is kept (default 1h)

queues:                # the first queue is the default
  - name: interactive
    workers: 8         # actors this queue keeps resumed at once (default 0: borrow only)
    policy: priority   # fifo (default) or priority
    aging: 0.1         # priority queues: priority gained per second queued (default 0: none)
    maxDepth: 1000     # requests queued before new ones get 429 (default 0: no limit)
    maxWait: 30s       # time queued before a request gets 504 (default 0: no limit)
```

Flags (`atequeue --help`): `--config`, `--listen` (`:8080`), `--admin-listen`
(`:9090`), `--tls-cert` / `--tls-key`, `--router-url`, `--redis-url`, `--max-buffered-body`,
`--shutdown-timeout`, and for ate-api: `--ateapi-address`, `--ateapi-ca-file`,
`--ateapi-server-name`, `--ateapi-client-cert` / `--ateapi-client-key` (mTLS;
the certificate may be a bundle that also holds the key, as Substrate's pod
certificates are issued), `--ateapi-token-file` (bearer JWT), `--resume-timeout`,
`--release-timeout`, `--ateapi-insecure` (local development).

## Operating it

The admin port serves `/healthz`, `/readyz` (503 while draining), `/statusz`
(JSON snapshot of every queue) and `/metrics` (Prometheus):

| Metric | |
| --- | --- |
| `atequeue_requests_total{queue,outcome}` | requests by how they ended |
| `atequeue_queue_wait_seconds{queue}` | time queued before reaching the actor |
| `atequeue_queue_depth{queue}` | requests queued |
| `atequeue_actors_runnable{queue}`, `atequeue_actors_running{queue}` | actors waiting for a worker / holding one |
| `atequeue_workers{queue,state}` | workers `idle`, `busy`, `lent` (`lingering` is always 0) |
| `atequeue_capacity_blocked{queue}` | 1 while the Substrate worker pool is exhausted |
| `atequeue_resumes_total`, `atequeue_releases_total`, `atequeue_resume_failures_total`, `atequeue_release_failures_total`, `atequeue_capacity_blocks_total` | lifecycle calls |
| `atequeue_yields_total`, `atequeue_borrows_total` | actors preempted for better-ranked work / run on another queue's worker |

Things to know:

* **atequeue owns the lifecycle of the actors it fronts.** It suspends an
  actor as soon as its own requests are done; traffic that reaches the same
  actor around atequeue will be cut off by that suspend.
* **Ordering is exact while workers are the limit.** If the Substrate worker pool runs out
  before the workers do, the workers race each other for the next free worker pod and
  the order among the few best-ranked actors is approximate. Keep the sum of
  `workers` at or below the pool size.
* **Policy order is exact, and that costs lifecycle calls.** When requests for
  two actors alternate in rank, each one is a suspend and a resume.
* **Queues are isolated only by their workers.** Every queue lends idle workers
  and borrows others'; there is no cap on borrowing beyond the owner taking
  its worker back.
* **One active instance.** Standbys are safe with Redis, but they do not share
  load.
* **A failed suspend leaves the actor running** (logged, counted in
  `atequeue_release_failures_total`). With Redis it is retried at the next
  start.

## Layout

```
cmd/atequeue/        the gateway
cmd/fakesubstrate/   stand-in for ate-api and the router, for local runs and e2e tests
internal/sched/      scheduler: queues, workers, stealing, policies (no Substrate or HTTP in it)
internal/gateway/    HTTP and gRPC: admission, proxying, durable requests, metrics
internal/store/      durable request store (memory, Redis), leader lock, activation journal
internal/substrate/  ate-api client
internal/config/     configuration file
e2e/                 end-to-end tests of the built binaries
```

The module depends on Substrate's public API package
(`github.com/agent-substrate/substrate/pkg/proto/ateapipb`) through a
`replace` directive pointing at `../substrate`.

## Testing

```sh
go test -race ./...          # everything
go test -race -short ./...   # skip the end-to-end tests
```

The end-to-end tests in `e2e/` build the real `atequeue` and `fakesubstrate`
binaries and run them as separate processes: HTTP and gRPC requests, priority
order, overflow, graceful shutdown, and recovery from `kill -9` with Redis.
They need nothing installed beyond Go; Redis is an in-process server.
