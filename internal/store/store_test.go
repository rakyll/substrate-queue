package store

import (
	"context"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"github.com/agent-substrate/substrate-queue/internal/sched"
)

func record(id string, enqueued time.Time) *Record {
	return &Record{
		ID:       id,
		Actor:    sched.ActorRef{Atespace: "ns", Name: "a"},
		Priority: 3,
		Timeout:  time.Minute,
		Enqueued: enqueued,
		Method:   "POST",
		URI:      "/run?x=1",
		Host:     "example",
		Header:   http.Header{"X-K": {"v"}},
		Body:     []byte{0, 1, 2, 255},
	}
}

func newRedis(t *testing.T, mr *miniredis.Miniredis, ttl time.Duration) *Redis {
	t.Helper()
	r, err := NewRedis(context.Background(), RedisOptions{URL: "redis://" + mr.Addr(), TTL: ttl})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	return r
}

func TestStoreLifecycle(t *testing.T) {
	mr := miniredis.RunT(t)
	stores := map[string]Store{
		"memory": NewMemory(time.Hour),
		"redis":  newRedis(t, mr, time.Hour),
	}
	for name, s := range stores {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			now := time.Now().Truncate(time.Microsecond)
			if e, err := s.Get(ctx, "r1"); err != nil || e != nil {
				t.Fatalf("Get of unknown = %v, %v", e, err)
			}
			if ok, err := s.Put(ctx, record("r1", now)); err != nil || !ok {
				t.Fatalf("Put = %v, %v", ok, err)
			}
			if ok, err := s.Put(ctx, record("r1", now)); err != nil || ok {
				t.Fatalf("second Put = %v, %v; want false", ok, err)
			}
			e, err := s.Get(ctx, "r1")
			if err != nil || e == nil || e.State != StateQueued {
				t.Fatalf("Get = %+v, %v", e, err)
			}
			rec := e.Record
			if rec.Actor.Name != "a" || rec.Priority != 3 || rec.Timeout != time.Minute || !rec.Enqueued.Equal(now) ||
				rec.URI != "/run?x=1" || rec.Header.Get("X-K") != "v" || string(rec.Body) != string([]byte{0, 1, 2, 255}) {
				t.Errorf("record did not round-trip: %+v", rec)
			}
			if err := s.SetRunning(ctx, "r1"); err != nil {
				t.Fatal(err)
			}
			if e, _ := s.Get(ctx, "r1"); e.State != StateRunning {
				t.Errorf("state = %s, want running", e.State)
			}
			res := &Result{Outcome: "delivered", Status: 201, Header: http.Header{"X-R": {"1"}}, Body: []byte("ok"), Completed: now}
			if err := s.Complete(ctx, "r1", res); err != nil {
				t.Fatal(err)
			}
			e, _ = s.Get(ctx, "r1")
			if e.State != StateDone || e.Result == nil || e.Result.Status != 201 || string(e.Result.Body) != "ok" {
				t.Errorf("after Complete: %+v / %+v", e, e.Result)
			}
			// A finished request stays finished.
			if err := s.SetRunning(ctx, "r1"); err != nil {
				t.Fatal(err)
			}
			if e, _ := s.Get(ctx, "r1"); e.State != StateDone {
				t.Errorf("state = %s after SetRunning on a finished request", e.State)
			}
		})
	}
}

func TestRedisUnfinishedInOrder(t *testing.T) {
	mr := miniredis.RunT(t)
	s := newRedis(t, mr, time.Hour)
	ctx := context.Background()
	base := time.Now()
	// Stored out of order; recovered oldest first.
	for _, r := range []struct {
		id  string
		age time.Duration
	}{{"new", 1}, {"old", 3}, {"mid", 2}, {"done", 4}} {
		if _, err := s.Put(ctx, record(r.id, base.Add(-r.age*time.Second))); err != nil {
			t.Fatal(err)
		}
	}
	s.SetRunning(ctx, "mid")
	s.Complete(ctx, "done", &Result{Outcome: "delivered", Status: 200})

	// A second client sees the same thing: nothing is held in process memory.
	s2 := newRedis(t, mr, time.Hour)
	entries, err := s2.Unfinished(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, e := range entries {
		got = append(got, e.ID+":"+string(e.State))
	}
	want := []string{"old:queued", "mid:running", "new:queued"}
	if len(got) != len(want) {
		t.Fatalf("unfinished = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("unfinished = %v, want %v", got, want)
		}
	}
}

func TestRedisResultExpires(t *testing.T) {
	mr := miniredis.RunT(t)
	s := newRedis(t, mr, time.Minute)
	ctx := context.Background()
	s.Put(ctx, record("r", time.Now()))
	if ttl := mr.TTL(s.reqKey("r")); ttl != 0 {
		t.Errorf("queued request has TTL %v; it must not expire while pending", ttl)
	}
	s.Complete(ctx, "r", &Result{Outcome: "delivered", Status: 200})
	mr.FastForward(2 * time.Minute)
	if e, _ := s.Get(ctx, "r"); e != nil {
		t.Errorf("result still present after its TTL: %+v", e)
	}
	// The ID is free again.
	if ok, _ := s.Put(ctx, record("r", time.Now())); !ok {
		t.Error("Put after expiry was refused")
	}
}

func TestRedisLeaderLock(t *testing.T) {
	mr := miniredis.RunT(t)
	a, b := newRedis(t, mr, time.Minute), newRedis(t, mr, time.Minute)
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
	if _, err := NewRedis(ctx, RedisOptions{URL: "redis://127.0.0.1:1", TTL: time.Minute}); err == nil {
		t.Fatal("NewRedis succeeded against a closed port")
	}
}
