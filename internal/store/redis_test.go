package store

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
)

func newRedis(t *testing.T, mr *miniredis.Miniredis) *Redis {
	t.Helper()
	r, err := NewRedis(context.Background(), RedisOptions{URL: "redis://" + mr.Addr()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	return r
}

func TestRedisLeaderLock(t *testing.T) {
	mr := miniredis.RunT(t)
	a, b := newRedis(t, mr), newRedis(t, mr)
	log := slog.New(slog.DiscardHandler)

	_, releaseA, err := a.Lead(context.Background(), log)
	if err != nil {
		t.Fatal(err)
	}
	// b cannot lead while a does.
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	if _, _, err := b.Lead(ctx, log); err == nil {
		t.Fatal("two leaders at once")
	}
	cancel()

	releaseA()
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, releaseB, err := b.Lead(ctx, log)
	if err != nil {
		t.Fatalf("b could not lead after a released: %v", err)
	}
	releaseB()
}

func TestRedisUnreachable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := NewRedis(ctx, RedisOptions{URL: "redis://127.0.0.1:1"}); err == nil {
		t.Fatal("NewRedis succeeded against a closed port")
	}
}
