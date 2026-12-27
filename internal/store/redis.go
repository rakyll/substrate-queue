// Package store keeps in Redis what must outlive the process: which actors
// atequeue has resumed, and which instance is the one that schedules.
package store

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"
)

// DefaultKeyPrefix carries a hash tag so that every key lands on one node of a
// Redis Cluster.
const DefaultKeyPrefix = "{atequeue}:"

// Redis is a connection to the Redis server.
type Redis struct {
	rdb    redis.UniversalClient
	prefix string
}

// RedisOptions says which Redis to use.
type RedisOptions struct {
	// URL is a redis:// or rediss:// URL.
	URL string
	// KeyPrefix namespaces the keys; empty uses DefaultKeyPrefix.
	KeyPrefix string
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
	r := &Redis{rdb: redis.NewClient(opts), prefix: o.KeyPrefix}
	if err := r.rdb.Ping(ctx).Err(); err != nil {
		r.rdb.Close()
		return nil, fmt.Errorf("redis: %w", err)
	}
	return r, nil
}

func (r *Redis) leaderKey() string { return r.prefix + "leader" }
func (r *Redis) activeKey() string { return r.prefix + "active" }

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

// Lead blocks until this process holds the leader lock, which keeps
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
