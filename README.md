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

Responses carry `ate-queue` and `ate-queue-wait-ms`. The status is the actor's, unless atequeue answers instead:

| Status | gRPC status | When |
| --- | --- | --- |
| `404` | `NOT_FOUND` | bad actor reference, unknown queue, or no such actor |
| `409` | `ABORTED` | the actor is waiting, running or being suspended in a different queue |
| `429` | `RESOURCE_EXHAUSTED` | queue full |
| `503` | `UNAVAILABLE` | the actor could not be resumed, or atequeue is shutting down |
| `504` | `DEADLINE_EXCEEDED` | waited too long |

Requests are streamed in both directions. If the client disconnects while queued, the request is dropped.

<details>
<summary>gRPC</summary>

gRPC clients connect to the same port, in cleartext or over TLS, and set the headers above as call metadata. All four call types work. The call's deadline also bounds its queue wait.

</details>

## Scheduling

Each queue has an ordering policy and runs on a Substrate `WorkerPool`. atequeue schedules actors, not single requests: an actor ranks as high as the best request waiting for it.

**Order within a queue**

| Policy | Order |
| --- | --- |
| `fifo` (default) | arrival |
| `priority` | highest `ate-queue-priority` first, then arrival |

- A request's rank is fixed when it arrives. It does not rise with waiting, and deadlines do not affect it.
- Priorities outside 0 to 9 are clamped. They only count within a queue, never between queues.

**Joining and leaving a queue**

- A queue that already holds `maxDepth` waiting requests answers new ones with `429`, whatever their priority. Requests being served do not count.
- An actor belongs to one queue at a time, from its first request until it is suspended. Requests for it in another queue get `409`.
- A request leaves the queue when its client disconnects, or with `504` after the shortest of `maxWait`, `ate-queue-timeout` and the gRPC deadline. Time spent resuming the actor counts as waiting.
- A request that has to wait gets `429` if there is no room to keep its body (`--max-spool`).

**Running an actor**

- When its pool has room, a queue's best-ranked actor is resumed and gets its requests one at a time, best first.
- A running actor is never interrupted. Between requests, it gives up its place if another actor in its queue has a higher-ranked request, or if another queue is due a turn (see below). Each resume serves at least one request, unless they have all left the queue.
- An actor that gives up its place is suspended, and its remaining requests keep their rank.
- An actor with no requests left is suspended right away.

**Sharing a pool**

- A pool runs as many actors as its active workers can hold. atequeue reads that number from Substrate once a minute. When a pool shrinks, no running actor is stopped: each keeps its place until it is done or gives it up.
- Free room goes to the waiting queue with the fewest actors running. On a tie, it goes to the queue that has gone longest without starting one.
- A queue gives up a place, between requests, to a waiting queue that has nothing running or at least two fewer actors running.
- A queue can use the whole pool while the others have nothing waiting. Queues on different pools do not affect each other.

**When Substrate says no**

- **No free worker, or ate-api is unreachable:** requests keep their place. The queue stops resuming actors, except for one attempt at a time after a pause that grows from 50ms to 1s, until one succeeds.
- **Actor busy changing state:** the resume is retried for about 5 seconds.
- **Any other resume error:** every request waiting for that actor fails, with `404` if it does not exist, `504` if the resume took too long, and `503` otherwise.
- **Failed suspend:** it is retried until it succeeds, up to 30s apart. The actor keeps its place on the pool, and is still sent new requests meanwhile.

## Configuration

See [`config.example.yaml`](config.example.yaml).

```yaml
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

## High availability

Set `--redis-url`, or `ATEQUEUE_REDIS_URL` if the URL carries a password, to recover from crashes. Redis holds a lock and the list of resumed actors, never requests.

- **Standby instances** wait for the active one to stop, or for its lock to expire 15s after a crash.
- **On startup**, atequeue suspends actors the previous process left running.

## Operations

The admin port (`:9090`) serves `/healthz`, `/readyz`, `/statusz` (JSON) and `/metrics` (Prometheus, `atequeue_*`).

- **Failed suspends are retried until they succeed**, up to 30s apart. Its place on the pool is held meanwhile, because the actor is still there. Watch `atequeue_release_failures_total`.
- **On SIGTERM**, requests already with an actor finish and every actor is suspended, within `--shutdown-timeout`. Queued requests get `503`.

## Limitations

- **No authentication.** Anyone who can reach atequeue can use any queue and any priority. Put it behind whatever authenticates callers today.
- **Redundancy requires Redis.** Only one instance serves requests at a time. With Redis, others can stand by and take over when it stops, or 15s after it crashes. Without Redis, run only one instance.
- **One request at a time per actor.** An open stream keeps its actor resumed and its place on the pool taken, and other requests for that actor wait behind it.
- **One queue at a time per actor.** A request for an actor that is waiting, running or being suspended in a different queue gets `409`.
- **Priority is strict.** A steady stream of high-priority requests can hold a low-priority one back until it times out, or forever if there is no `maxWait`.
- **Pools are shared evenly only.** There are no weights, and a queue cannot reserve part of a pool. Give it a pool of its own instead.
- **Ordering is approximate when a pool is fuller than it looks.** If actors that atequeue does not manage run on the same pool, or an actor needs more CPU or memory than a worker has left, resumes are refused and retried, and the best-ranked actor may not go first.
- **Requests live only as long as their connection.** If a client disconnects or atequeue restarts, its request is lost and the client has to send it again.
- **Large uploads can be refused.** Request bodies are kept while they wait, in memory and then in temporary files. Once those files take up `--max-spool` (1 GiB by default), a request that has to wait with a larger body gets a 429 and has to be sent again.

## Roadmap

- **Async mode.** Answer as soon as a request is queued, instead of holding the connection. Store it so that it survives a restart, and let the client fetch the result later.

## Development

```bash
make test        # or test-short
make benchmark
```
