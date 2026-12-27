#!/usr/bin/env bash
# A guided tour of atequeue on one machine, against a fake Substrate.
#
#   ./demo.sh
#
# It builds the binaries, starts cmd/fakesubstrate (one worker pod; resuming,
# working and suspending each take a visible fraction of a second) and
# atequeue in front of it, then sends requests and shows what happened to
# the actors.
#
# Set ATEQUEUE_REDIS_URL (e.g. redis://127.0.0.1:6379) to also see durable
# requests survive a kill -9.
set -euo pipefail
cd "$(dirname "$0")"

API=127.0.0.1:${DEMO_API_PORT:-17443}
ROUTER=127.0.0.1:${DEMO_ROUTER_PORT:-17080}
QUEUE=http://127.0.0.1:${DEMO_PORT:-18080}
ADMIN=http://127.0.0.1:${DEMO_ADMIN_PORT:-19090}

TMP=$(mktemp -d)
FAKE_PID=
QUEUE_PID=
cleanup() {
  [ -n "$QUEUE_PID" ] && kill "$QUEUE_PID" 2>/dev/null || true
  [ -n "$FAKE_PID" ] && kill "$FAKE_PID" 2>/dev/null || true
  wait 2>/dev/null || true
  rm -rf "${TMP:?}"
}
trap cleanup EXIT

bold() { printf '\n\033[1m%s\033[0m\n' "$*"; }
note() { printf '  %s\n' "$*"; }

wait_for() {
  for _ in $(seq 1 150); do
    curl -fs -o /dev/null "$1" && return 0
    sleep 0.2
  done
  echo "timed out waiting for $1; logs are in $TMP" >&2
  trap - EXIT
  exit 1
}

start_queue() {
  bin/atequeue --config "$TMP/config.yaml" \
    --listen "${QUEUE#http://}" --admin-listen "${ADMIN#http://}" \
    --router-url "http://$ROUTER" --ateapi-address "$API" --ateapi-insecure \
    >>"$TMP/atequeue.log" 2>&1 &
  QUEUE_PID=$!
  wait_for "$ADMIN/readyz"
}

# events prints what the fake Substrate has done to actors since the last call.
SEEN=0
events() {
  local all
  all=$(curl -s "http://$ROUTER/_fake/events")
  echo "$all" | tail -n +$((SEEN + 1)) | sed 's/^/    substrate: /'
  SEEN=$(echo "$all" | grep -c . || true)
}

# quiet waits until every actor has been suspended again.
quiet() {
  for _ in $(seq 1 150); do
    curl -s "$ADMIN/statusz" | grep -q '"Running": [1-9]' || return 0
    sleep 0.2
  done
}

# req <actor> [curl args...]: one request through atequeue, body only.
req() {
  local actor=$1
  shift
  curl -s -H "ate-target-actor: $actor" "$@" "$QUEUE/work"
}

bold "Building"
go build -o bin/ ./cmd/...

cat >"$TMP/config.yaml" <<'CONFIG'
queues:
  - name: main
    workerpool:
      namespace: default
      name: workers
    policy: priority
    maxDepth: 3
    maxWait: 30s
  - name: guest      # shares the pool with main
    workerpool:
      namespace: default
      name: workers
CONFIG
note "config:"
sed 's/^/    /' "$TMP/config.yaml"

bin/fakesubstrate -api-listen "$API" -router-listen "$ROUTER" -workers 1 \
  -resume-latency 300ms -work-latency 400ms -release-latency 200ms \
  >"$TMP/fake.log" 2>&1 &
FAKE_PID=$!
wait_for "http://$ROUTER/_fake/events"
start_queue

bold "1. A request resumes its actor, is delivered, and the actor is suspended"
curl -s -i -H 'ate-target-actor: demo/alice' "$QUEUE/hello" | tr -d '\r' |
  grep -i -E '^HTTP|^ate-queue|^actor' | sed 's/^/    /'
quiet
events

bold "2. With one worker busy, waiting requests are served by priority"
note "a slow request holds the worker; then priorities 2, 8 and 5 arrive in that order"
req demo/blocker -H 'fake-work: 1s' -o /dev/null &
pids=$!
sleep 0.5
for p in 2 8 5; do
  req "demo/prio-$p" -H "ate-queue-priority: $p" -o /dev/null \
    -w "    priority $p answered after %{time_total}s\n" &
  pids="$pids $!"
  sleep 0.1
done
wait $pids
quiet
events

bold "3. Requests for one actor share a single resume and suspend"
pids=
for i in 1 2 3; do
  req demo/busy -d "request $i" | sed 's/^/    /' &
  pids="$pids $!"
done
wait $pids
quiet
events

bold "4. A full queue (maxDepth: 3) turns requests away with 429"
req demo/blocker -H 'fake-work: 1s' -o /dev/null &
pids=$!
sleep 0.5
for i in 1 2 3; do
  req "demo/waiting-$i" -o /dev/null &
  pids="$pids $!"
done
sleep 0.3
req demo/one-too-many -o /dev/null -w "    one more request: HTTP %{http_code}\n"
wait $pids
quiet
events

bold "5. Two queues can share one worker pool"
curl -s -i -H 'ate-target-actor: demo/visitor' -H 'ate-queue: guest' "$QUEUE/hello" | tr -d '\r' |
  grep -i -E '^HTTP|^ate-queue:|^actor' | sed 's/^/    /'
quiet
events

bold "6. An async request is queued, answered 202, and its result fetched later"
req demo/job -H 'ate-queue-mode: async' -H 'ate-queue-request-id: demo-job-1' -d '{"task": 1}' | sed 's/^/    /'
note "GET /_atequeue/requests/demo-job-1?wait=10s"
curl -s -i "$QUEUE/_atequeue/requests/demo-job-1?wait=10s" | tr -d '\r' |
  grep -i -E '^HTTP|^ate-queue-outcome|^actor' | sed 's/^/    /'
quiet
events

if [ -n "${ATEQUEUE_REDIS_URL:-}" ]; then
  bold "7. With Redis, queued requests survive kill -9"
  req demo/blocker -H 'fake-work: 30s' -o /dev/null &
  blocker=$!
  sleep 0.6
  for i in 1 2 3; do
    req "demo/durable-$i" -H 'ate-queue-mode: async' -H "ate-queue-request-id: demo-durable-$i-$$" \
      -H "ate-queue-priority: $i" -d "payload $i" -o /dev/null -w "    durable-$i queued: HTTP %{http_code}\n"
  done
  note "kill -9 atequeue, with demo/blocker still resumed and three requests queued"
  kill -9 "$QUEUE_PID"
  wait "$QUEUE_PID" "$blocker" 2>/dev/null || true
  events
  note "starting a new atequeue (it waits up to 15s for the dead one's leader lock to expire)"
  start_queue
  for i in 3 2 1; do
    curl -s -i "$QUEUE/_atequeue/requests/demo-durable-$i-$$?wait=20s" | tr -d '\r' |
      grep -i -E '^ate-queue-outcome|^actor' | tr '\n' ' ' | sed 's/^/    /'
    echo
  done
  quiet
  note "the leftover actor was suspended first, then the queue was served by priority:"
  events
else
  bold "7. (skipped) Set ATEQUEUE_REDIS_URL to see queued requests survive kill -9"
fi

bold "Queue state (GET $ADMIN/statusz) and counters (GET $ADMIN/metrics)"
curl -s "$ADMIN/metrics" | grep -E '^atequeue_(requests_total|resumes_total|releases_total)' | sed 's/^/    /'
echo
