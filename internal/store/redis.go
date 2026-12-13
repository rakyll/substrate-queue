package store

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"
)

// DefaultKeyPrefix carries a hash tag so that every key lands in one worker of
// a Redis Cluster, which the multi-key operations below need.
const DefaultKeyPrefix = "{atequeue}:"

// Redis is a Store backed by a Redis server.
//
// Each request is a hash at <prefix>req:<id> with fields "record", "state"
// and "result". The IDs of requests without a result are also kept in the
// sorted set <prefix>pending, scored by enqueue time, which is what recovery
// reads. A hash gets its TTL when its result is written.
type Redis struct {
	rdb    redis.UniversalClient
	prefix string
	ttl    time.Duration
}

// RedisOptions configures a Redis store.
type RedisOptions struct {
	// URL is a redis:// or rediss:// URL.
	URL string
	// KeyPrefix namespaces the store's keys; empty uses DefaultKeyPrefix.
	KeyPrefix string
	// TTL is how long a completed request's result is kept.
	TTL time.Duration
}

// NewRedis connects to Redis and checks that it answers.
func NewRedis(ctx context.Context, o RedisOptions) (*Redis, error) {
	opts, err := redis.ParseURL(o.URL)
	if err != nil {
		return nil, fmt.Errorf("redis URL: %w", err)
	}
	if o.KeyPrefix == "" {
		o.KeyPrefix = DefaultKeyPrefix
	}
	if o.TTL <= 0 {
		return nil, errors.New("redis: result TTL must be positive")
	}
	r := &Redis{rdb: redis.NewClient(opts), prefix: o.KeyPrefix, ttl: o.TTL}
	if err := r.rdb.Ping(ctx).Err(); err != nil {
		r.rdb.Close()
		return nil, fmt.Errorf("redis: %w", err)
	}
	return r, nil
}

func (r *Redis) reqKey(id string) string { return r.prefix + "req:" + id }
func (r *Redis) pendingKey() string      { return r.prefix + "pending" }
func (r *Redis) leaderKey() string       { return r.prefix + "leader" }
func (r *Redis) activeKey() string       { return r.prefix + "active" }

var putScript = redis.NewScript(`
if redis.call('EXISTS', KEYS[1]) == 1 then
  return 0
end
redis.call('HSET', KEYS[1], 'record', ARGV[1], 'state', 'queued')
redis.call('ZADD', KEYS[2], ARGV[2], ARGV[3])
return 1
`)

func (r *Redis) Put(ctx context.Context, rec *Record) (bool, error) {
	data, err := json.Marshal(rec)
	if err != nil {
		return false, err
	}
	n, err := putScript.Run(ctx, r.rdb, []string{r.reqKey(rec.ID), r.pendingKey()},
		data, rec.Enqueued.UnixMicro(), rec.ID).Int()
	if err != nil {
		return false, fmt.Errorf("redis put: %w", err)
	}
	return n == 1, nil
}

func decodeEntry(id string, fields map[string]string) *Entry {
	e := &Entry{ID: id, State: State(fields["state"])}
	if v := fields["record"]; v != "" {
		var rec Record
		if json.Unmarshal([]byte(v), &rec) == nil {
			e.Record = &rec
		}
	}
	if v := fields["result"]; v != "" {
		var res Result
		if json.Unmarshal([]byte(v), &res) == nil {
			e.Result = &res
		}
	}
	return e
}

func (r *Redis) Get(ctx context.Context, id string) (*Entry, error) {
	fields, err := r.rdb.HGetAll(ctx, r.reqKey(id)).Result()
	if err != nil {
		return nil, fmt.Errorf("redis get: %w", err)
	}
	if len(fields) == 0 {
		return nil, nil
	}
	return decodeEntry(id, fields), nil
}

// setRunningScript leaves a finished or vanished request alone.
var setRunningScript = redis.NewScript(`
if redis.call('HGET', KEYS[1], 'state') == 'queued' then
  redis.call('HSET', KEYS[1], 'state', 'running')
end
return 1
`)

func (r *Redis) SetRunning(ctx context.Context, id string) error {
	if err := setRunningScript.Run(ctx, r.rdb, []string{r.reqKey(id)}).Err(); err != nil {
		return fmt.Errorf("redis set running: %w", err)
	}
	return nil
}

func (r *Redis) Complete(ctx context.Context, id string, res *Result) error {
	data, err := json.Marshal(res)
	if err != nil {
		return err
	}
	key := r.reqKey(id)
	_, err = r.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.HSet(ctx, key, "state", string(StateDone), "result", data)
		p.PExpire(ctx, key, r.ttl)
		p.ZRem(ctx, r.pendingKey(), id)
		return nil
	})
	if err != nil {
		return fmt.Errorf("redis complete: %w", err)
	}
	return nil
}

func (r *Redis) Unfinished(ctx context.Context) ([]*Entry, error) {
	ids, err := r.rdb.ZRange(ctx, r.pendingKey(), 0, -1).Result()
	if err != nil {
		return nil, fmt.Errorf("redis list pending: %w", err)
	}
	var out []*Entry
	const batch = 256
	for start := 0; start < len(ids); start += batch {
		chunk := ids[start:min(start+batch, len(ids))]
		cmds := make([]*redis.MapStringStringCmd, len(chunk))
		_, err := r.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
			for i, id := range chunk {
				cmds[i] = p.HGetAll(ctx, r.reqKey(id))
			}
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("redis read pending: %w", err)
		}
		for i, id := range chunk {
			fields := cmds[i].Val()
			if len(fields) == 0 || State(fields["state"]) == StateDone {
				// The index outlived its request; drop the stale member.
				r.rdb.ZRem(ctx, r.pendingKey(), id)
				continue
			}
			out = append(out, decodeEntry(id, fields))
		}
	}
	return out, nil
}

func (r *Redis) Close() error { return r.rdb.Close() }

const (
	leaderTTL   = 15 * time.Second
	leaderRenew = 5 * time.Second
)

var (
	renewScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return 0
`)
	releaseScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
`)
)

// Lead blocks until this process holds the store's leader lock, which keeps
// two instances from scheduling the same queue. The returned channel is
// closed if the lock is later lost; release gives the lock up.
func (r *Redis) Lead(ctx context.Context, log *slog.Logger) (lost <-chan struct{}, release func(), err error) {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return nil, nil, err
	}
	token := hex.EncodeToString(buf)
	key := r.leaderKey()

	announced := false
	for {
		ok, err := r.rdb.SetNX(ctx, key, token, leaderTTL).Result()
		if err != nil {
			return nil, nil, fmt.Errorf("redis leader lock: %w", err)
		}
		if ok {
			break
		}
		if !announced {
			log.Info("another instance holds the leader lock; standing by")
			announced = true
		}
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-time.After(leaderRenew / 2):
		}
	}

	lostCh := make(chan struct{})
	stop := make(chan struct{})
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		t := time.NewTicker(leaderRenew)
		defer t.Stop()
		lastOK := time.Now()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
			}
			rctx, cancel := context.WithTimeout(context.Background(), leaderRenew)
			n, err := renewScript.Run(rctx, r.rdb, []string{key}, token, leaderTTL.Milliseconds()).Int()
			cancel()
			switch {
			case err == nil && n == 1:
				lastOK = time.Now()
			case err == nil, time.Since(lastOK) >= leaderTTL:
				// Another instance has the lock, or ours expired unrenewed.
				close(lostCh)
				return
			default:
				log.Warn("renewing leader lock failed", "err", err)
			}
		}
	}()
	release = func() {
		close(stop)
		<-stopped
		rctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		releaseScript.Run(rctx, r.rdb, []string{key}, token)
	}
	return lostCh, release, nil
}
