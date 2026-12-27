<div align="center">

<h1><img src="docs/logo.svg" alt="Yolo, the Agent Substrate mascot, serving a queue of sleeping robots" width="360" /><br />atequeue</h1>

**A priority queue in front of your actors. It decides who runs next, wakes them up, and puts them back to sleep.**

Serve many mostly-idle [Agent Substrate](https://github.com/agent-substrate/substrate) actors from a few worker pods. Send atequeue the same HTTP and gRPC requests you send to Substrate's router today.

</div>

Substrate resumes an actor when a request arrives, but it does not decide which request gets the next free worker pod, and it leaves suspending actors to someone else. `atequeue` does both. It queues each request, resumes the actor when its turn comes, delivers the request, and suspends the actor once it has nothing left to do.

## Why atequeue?

<p align="center"><img src="docs/request-flow.svg" alt="A client's request waits in atequeue, which resumes the actor through ate-api and delivers the request through atenet-router; Redis is optional" width="880" /></p>

- **Important work goes first.** Give requests a priority from 0 to 9, or keep a queue in arrival order.
- **Idle actors don't use capacity.** An actor is suspended as soon as its requests are done, which frees its worker pod for the next one.
- **A full cluster means waiting, not errors.** When there is no free worker pod, requests keep their place in line.
- **Queues share worker pools fairly.** Point each queue at a Substrate `WorkerPool`. Queues on the same pool split it evenly when they are busy, and any of them can use all of it when the others are quiet.
- **Hang up and come back later.** Send a request with `ate-queue-mode: async`, then fetch the result when it is ready. With Redis, queued requests survive restarts.

## Quick start

You'll need Go and a clone of this repo. No cluster is required: `fakesubstrate` is a local stand-in for Substrate.

```bash
./demo.sh        # a guided tour
```

Or run it by hand:

```bash
make build

bin/fakesubstrate -workers 2 &
bin/atequeue --config config.example.yaml \
  --router-url http://127.0.0.1:7080 \
  --ateapi-address 127.0.0.1:7443 --ateapi-insecure &

curl -i -H 'ate-target-actor: demo/a' http://127.0.0.1:8080/hello
curl -s http://127.0.0.1:9090/statusz   # queue state
```

To watch the scheduler work, open the simulator, [`docs/index.html`](docs/index.html), in a browser.

To use it with a real cluster, install the gateway:

```bash
go install github.com/rakyll/substrate-queue/cmd/atequeue@latest
atequeue --help
```

## Sending requests

Send atequeue the request you would send to the Substrate router, and add headers to say how it should queue.

| Request header | Meaning |
| --- | --- |
| `ate-target-actor` | `<atespace>/<actor>`. Required. |
| `ate-queue` | Queue to join. Defaults to the first in the config. |
| `ate-queue-priority` | 0 (default) to 9. Used by `priority` queues. |
| `ate-queue-timeout` | Longest time to wait in the queue, as a duration (`1.5s`) or seconds. Can only shorten `maxWait`. |
| `ate-queue-request-id` | Makes the request [durable](#durable-requests) and idempotent. |
| `ate-queue-mode: async` | Makes the request durable and answers `202` once it is queued. |

Responses carry `ate-queue` and `ate-queue-wait-ms`. The status is the actor's, unless atequeue answers instead:

| Status | gRPC status | When |
| --- | --- | --- |
| `404` | `NOT_FOUND` | bad actor reference, unknown queue, or no such actor |
| `409` | `ABORTED` | the actor has requests waiting in a different queue |
| `429` | `RESOURCE_EXHAUSTED` | queue full |
| `503` | `UNAVAILABLE` | the actor could not be resumed, or atequeue is shutting down |
| `504` | `DEADLINE_EXCEEDED` | waited too long |

Requests are streamed in both directions unless they are durable. If the client disconnects while queued, the request is dropped.

<details>
<summary>gRPC</summary>

gRPC clients connect to the same port, in cleartext or over TLS, and set the headers above as call metadata. All four call types work. The call's deadline also bounds its queue wait.

</details>

### Durable requests

A durable request runs whether or not the client stays connected, and its result is kept for `persistence.ttl`.

```bash
# Queue it. The response's Location header is the result's URL.
curl -i -H 'ate-target-actor: demo/a' -H 'ate-queue-mode: async' \
  -d '{"task": 1}' http://127.0.0.1:8080/run

# Fetch the result, waiting up to 30s (at most 1m).
curl -i 'http://127.0.0.1:8080/_atequeue/requests/<id>?wait=30s'

# Cancel it, if it is still queued.
curl -X DELETE http://127.0.0.1:8080/_atequeue/requests/<id>
```

- Fetching answers `202` until there is a result, then replays the response. `ate-queue-outcome` is `delivered`, or says why the actor's response is missing: `expired`, `canceled`, `resume_failed`, `delivery_failed`, `response_too_large` or `interrupted`.
- Sending the same `ate-queue-request-id` again attaches to the request in progress or replays its result.

## Scheduling

Each queue has an ordering policy and runs on a Substrate `WorkerPool`. atequeue keeps as many actors resumed on a pool as its active workers can hold. It reads that number from Substrate once a minute, so it takes up to a minute to notice that a pool has scaled.

- When the pool has room, atequeue takes the actor with the best-ranked request, resumes it, and delivers its requests one at a time. It suspends the actor when no requests are left or another actor's request in the queue ranks higher.
- Queues on the same pool share it evenly. Room goes to the waiting queue with the fewest actors running, and a queue that has more than its share gives some back at the next request boundary. A queue on its own can use the whole pool.
- Queues on different pools do not affect each other.
- When Substrate has no free worker for an actor, requests keep their place and the queue retries with backoff (50ms to 1s).

| Policy | Order |
| --- | --- |
| `fifo` (default) | arrival |
| `priority` | highest `ate-queue-priority` first, then arrival |

## Configuration

See [`config.example.yaml`](config.example.yaml).

```yaml
persistence:
  ttl: 1h              # how long a durable request's result is kept (default 1h)

queues:                # the first queue is the default
  - name: interactive
    workerpool:        # Substrate WorkerPool the actors run on (required)
      namespace: default
      name: workers
    policy: priority   # fifo (default) or priority
    maxDepth: 1000     # queued requests before 429 (default 0: no limit)
    maxWait: 30s       # time queued before 504 (default 0: no limit)
```

Run `atequeue --help` for flags, including TLS and ate-api credentials. atequeue's identity must be allowed to list workers and to resume and suspend actors.

### Placing actors on the pool

`workerpool` tells atequeue how much room there is, but Substrate chooses where an actor runs. Give the pool a label, and select it with `workerSelector` in the actor's template, or in the actor itself:

```yaml
workerSelector:
  matchLabels:
    pool: interactive
```

An actor that lands on a different pool is still served, and atequeue logs a warning.

## Persistence

Set `--redis-url`, or `ATEQUEUE_REDIS_URL` if the URL carries a password, to keep durable requests across restarts. Without it they are held in memory.

- **On startup**, atequeue suspends actors the previous process left running and re-queues unfinished requests in their original order.
- **Stored requests include headers and bodies**, so protect Redis as you would the credentials clients send.

## Operations

The admin port (`:9090`) serves `/healthz`, `/readyz`, `/statusz` (JSON) and `/metrics` (Prometheus, `atequeue_*`).

- **Failed suspends are retried until they succeed**, up to 30s apart. Its place on the pool is held meanwhile, because the actor is still there. Watch `atequeue_release_failures_total`.
- **On SIGTERM**, requests already with an actor finish and every actor is suspended, within `--shutdown-timeout`. Queued streaming requests get `503`; queued durable ones stay in Redis.

## Limitations

- **No authentication.** Anyone who can reach atequeue can use any queue and any priority. Put it behind whatever authenticates callers today.
- **One active instance.** With Redis, extra instances stand by and take over when the active one stops, or 15s after it crashes. They do not share load. Without Redis nothing coordinates instances, so run only one.
- **All of an actor's traffic must go through atequeue.** It suspends an actor when its own requests are done, which cuts off traffic that went around it.
- **One request at a time per actor.** An open stream keeps its actor resumed and its place on the pool taken, and other requests for that actor wait behind it.
- **One queue at a time per actor.** A request for an actor that has requests waiting in a different queue gets `409`.
- **Priority is strict.** A steady stream of high-priority requests can hold a low-priority one back until it times out, or forever if there is no `maxWait`.
- **Running requests are not interrupted.** An important request waits for a running one to finish.
- **atequeue does not place actors.** Their `workerSelector` has to match the queue's pool. If it does not, atequeue counts them against the wrong pool.
- **Pools are shared evenly only.** There are no weights, and a queue cannot reserve part of a pool. Give it a pool of its own instead.
- **Ordering is approximate when a pool is fuller than it looks.** If actors that atequeue does not manage run on the same pool, or an actor needs more CPU or memory than a worker has left, resumes are refused and retried, and the best-ranked actor may not go first.
- **Alternating priorities cost resumes.** When requests for different actors alternate in rank, each one can take a suspend and a resume.
- **Autoscaling needs its own signal.** atequeue does not resume actors beyond the size of the pool, so refused resumes will not show the backlog. Scale on `atequeue_queue_depth`, and note that nothing runs while a pool has no workers.
- **Durable requests are buffered.** Request bodies are limited to 1 MiB, responses to 4 MiB, and a delivery to 10 minutes. gRPC calls cannot be durable.
- **Durable delivery is at most once.** A request that was with its actor during a crash ends as `interrupted` and is not sent again.
- **Some HTTP/1 disconnects go unnoticed.** If a client hangs up while a body larger than `--max-buffered-body` is waiting, the request keeps its place in the queue.

## Development

```bash
make test        # or test-short
make benchmark
```
