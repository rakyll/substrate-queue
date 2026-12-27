# atequeue

A priority queuing gateway for [Agent Substrate](https://github.com/agent-substrate/substrate).

Substrate multiplexes many mostly-idle actors onto a few worker pods, but it
does not decide which request gets the next free pod, and it leaves suspending
actors to someone else. `atequeue` sits in front of Substrate's router and does
both. It queues each request, resumes the actor when its turn comes, delivers
the request, and suspends the actor once it has nothing left to do.

```
client ──HTTP──▶ atequeue ──HTTP──▶ atenet-router ──▶ actor
                    │  ▲
     ResumeActor /  │  │  queued requests, results,
     SuspendActor   ▼  ▼  activation journal
                 ate-api   Redis (optional)
```

## Quick start

`./demo.sh` runs a guided tour against `fakesubstrate`, a local stand-in for
Substrate. By hand:

```sh
make build

bin/fakesubstrate -workers 2 &
bin/atequeue --config config.example.yaml \
  --router-url http://127.0.0.1:7080 \
  --ateapi-address 127.0.0.1:7443 --ateapi-insecure &

curl -i -H 'ate-target-actor: demo/a' http://127.0.0.1:8080/hello
curl -s http://127.0.0.1:9090/statusz   # queue state
```

To watch the scheduler work, open the simulator,
[`docs/index.html`](docs/index.html), in a browser.

## Scheduling

Each queue has an ordering policy and a number of **workers**. A worker is a
scheduling loop that keeps one actor resumed at a time; it is not a Substrate
**worker pod**, which is where the actor runs.

* A worker takes the actor with the best-ranked request, resumes it, and
  delivers its requests one at a time. It suspends the actor when no requests
  are left or another actor's request ranks higher.
* A worker whose queue is empty runs another queue's best actor, and returns to
  its own queue at the next request boundary once there is work. A queue with
  no workers runs only on borrowed ones.
* Every 61st pick tries other queues first, so a queue that only borrows still
  makes progress.
* When Substrate has no free worker pod, requests keep their place and the
  queue retries with backoff (50ms to 1s).

| Policy | Order |
| --- | --- |
| `fifo` (default) | arrival |
| `priority` | highest `ate-queue-priority` first, then arrival |

Priority is strict: a steady stream of high-priority requests can hold a
low-priority one back until it times out.

## Configuration

See [`config.example.yaml`](config.example.yaml).

```yaml
persistence:
  ttl: 1h              # how long a durable request's result is kept (default 1h)

queues:                # the first queue is the default
  - name: interactive
    workers: 8         # actors kept resumed at once (default 0: borrow only)
    policy: priority   # fifo (default) or priority
    maxDepth: 1000     # queued requests before 429 (default 0: no limit)
    maxWait: 30s       # time queued before 504 (default 0: no limit)
```

Keep the total number of `workers` at or below the size of the Substrate worker
pool. Above it, workers race for free pods and ordering becomes approximate.

Run `atequeue --help` for flags, including TLS and ate-api credentials.

## Sending requests

Send atequeue the request you would send to the Substrate router.

| Request header | Meaning |
| --- | --- |
| `ate-target-actor` | `<atespace>/<actor>`. Required. |
| `ate-queue` | Queue to join. Defaults to the first in the config. |
| `ate-queue-priority` | 0 (default) to 9. Used by `priority` queues. |
| `ate-queue-timeout` | Longest time to wait in the queue, as a duration (`1.5s`) or seconds. Can only shorten `maxWait`. |
| `ate-queue-request-id` | Makes the request [durable](#durable-requests) and idempotent. |
| `ate-queue-mode: async` | Makes the request durable and answers `202` once it is queued. |

Responses carry `ate-queue` and `ate-queue-wait-ms`. The status is the actor's,
unless atequeue answers instead:

| Status | gRPC status | When |
| --- | --- | --- |
| `404` | `NOT_FOUND` | bad actor reference, unknown queue, or no such actor |
| `409` | `ABORTED` | the actor has requests waiting in a different queue |
| `429` | `RESOURCE_EXHAUSTED` | queue full |
| `503` | `UNAVAILABLE` | the actor could not be resumed, or atequeue is shutting down |
| `504` | `DEADLINE_EXCEEDED` | waited too long |

Requests are streamed in both directions unless they are durable. If the client
disconnects while queued, the request is dropped. Over HTTP/1, a disconnect
goes unnoticed while a body larger than `--max-buffered-body` is waiting.

**atequeue does not authenticate clients.** Anyone who can reach it can use any
queue and any priority, so put it behind whatever authenticates callers today.

### gRPC

gRPC clients connect to the same port, in cleartext or over TLS, and set the
headers above as call metadata. All four call types work.

* The call's deadline also bounds its queue wait.
* An open stream keeps its actor resumed and its worker taken, and other
  requests for that actor wait behind it.
* gRPC calls cannot be durable.

### Durable requests

A durable request runs whether or not the client stays connected, and its
result is kept for `persistence.ttl`.

```sh
# Queue it. The response's Location header is the result's URL.
curl -i -H 'ate-target-actor: demo/a' -H 'ate-queue-mode: async' \
  -d '{"task": 1}' http://127.0.0.1:8080/run

# Fetch the result, waiting up to 30s (at most 1m).
curl -i 'http://127.0.0.1:8080/_atequeue/requests/<id>?wait=30s'

# Cancel it, if it is still queued.
curl -X DELETE http://127.0.0.1:8080/_atequeue/requests/<id>
```

* Fetching answers `202` until there is a result, then replays the response.
  `ate-queue-outcome` is `delivered`, or says why the actor's response is
  missing: `expired`, `canceled`, `resume_failed`, `delivery_failed`,
  `response_too_large` or `interrupted`.
* Sending the same `ate-queue-request-id` again attaches to the request in
  progress or replays its result.
* Request bodies are limited to 1 MiB, responses to 4 MiB, and a delivery to 10
  minutes.

## Persistence

Set `--redis-url`, or `ATEQUEUE_REDIS_URL` if the URL carries a password, to
keep durable requests across restarts. Without it they are held in memory.

* **One instance is active at a time.** Others stand by until its lock is
  released, or expires 15s after a crash.
* **On startup**, atequeue suspends actors the previous process left running and
  re-queues unfinished requests in their original order.
* **Delivery is at most once.** A request that was with its actor during a crash
  ends as `interrupted` (503) and is not sent again.
* **Stored requests include headers and bodies**, so protect Redis as you would
  the credentials clients send.

## Operations

The admin port (`:9090`) serves `/healthz`, `/readyz`, `/statusz` (JSON) and
`/metrics` (Prometheus, `atequeue_*`).

* **Send all of an actor's traffic through atequeue.** It suspends an actor when
  its own requests are done, which cuts off traffic that went around it.
* **Failed suspends are retried until they succeed**, up to 30s apart. The
  worker is held meanwhile, because the actor still occupies its pod. Watch
  `atequeue_release_failures_total`.
* **On SIGTERM**, requests already with an actor finish and every actor is
  suspended, within `--shutdown-timeout`. Queued streaming requests get `503`;
  queued durable ones stay in Redis.

## Development

```sh
make test        # or test-short
make benchmark
```
