package store

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"github.com/rakyll/substrate-queue/internal/sched"
)

type recLC struct {
	calls      []string
	resumeErr  error
	releaseErr error
}

func (l *recLC) Resume(_ context.Context, a sched.ActorRef, _ string, _ sched.ReleaseMode) error {
	l.calls = append(l.calls, "resume "+a.String())
	return l.resumeErr
}

func (l *recLC) Release(_ context.Context, a sched.ActorRef, m sched.ReleaseMode) error {
	l.calls = append(l.calls, string(m)+" "+a.String())
	return l.releaseErr
}

func TestJournal(t *testing.T) {
	mr := miniredis.RunT(t)
	r := newRedis(t, mr, time.Minute)
	ctx := context.Background()
	log := slog.New(slog.DiscardHandler)
	members := func() []string {
		m, _ := mr.HKeys(r.activeKey())
		return m
	}
	a, b := sched.ActorRef{Atespace: "ns", Name: "a"}, sched.ActorRef{Atespace: "ns", Name: "b"}

	lc := &recLC{}
	j := NewJournaled(lc, r, log)

	// Resumed actors are journaled until released.
	j.Resume(ctx, a, "p", sched.ReleaseSuspend)
	j.Resume(ctx, b, "p", sched.ReleasePause)
	if got := members(); len(got) != 2 {
		t.Fatalf("journal = %v, want both actors", got)
	}
	j.Release(ctx, a, sched.ReleaseSuspend)
	if got := members(); len(got) != 1 || got[0] != "ns/b" {
		t.Fatalf("journal = %v, want only ns/b", got)
	}

	// A resume that certainly did not start the actor leaves no entry; one
	// that may have, does.
	lc.resumeErr = fmt.Errorf("%w: full", sched.ErrCapacity)
	j.Resume(ctx, sched.ActorRef{Atespace: "ns", Name: "c"}, "p", sched.ReleaseSuspend)
	lc.resumeErr = errors.New("deadline exceeded")
	j.Resume(ctx, sched.ActorRef{Atespace: "ns", Name: "d"}, "p", sched.ReleaseSuspend)
	lc.resumeErr = nil
	// Actors that are never released are not tracked.
	j.Resume(ctx, sched.ActorRef{Atespace: "ns", Name: "k"}, "p", sched.ReleaseNone)
	if got := members(); len(got) != 2 {
		t.Fatalf("journal = %v, want ns/b and ns/d", got)
	}

	// A failed release keeps the entry.
	lc.releaseErr = errors.New("boom")
	if err := j.Release(ctx, b, sched.ReleasePause); err == nil {
		t.Fatal("Release swallowed the error")
	}
	if got := members(); len(got) != 2 {
		t.Fatalf("journal = %v after failed release", got)
	}

	// The process dies. Its successor releases what it left behind.
	next := &recLC{}
	n, err := NewJournaled(next, newRedis(t, mr, time.Minute), log).ReleaseLeftovers(ctx)
	if err != nil || n != 2 {
		t.Fatalf("ReleaseLeftovers = %d, %v; want 2", n, err)
	}
	sort.Strings(next.calls)
	// Each is released the way its queue asked for when it was resumed.
	if len(next.calls) != 2 || next.calls[0] != "pause ns/b" || next.calls[1] != "suspend ns/d" || len(members()) != 0 {
		t.Errorf("calls = %v, journal = %v", next.calls, members())
	}
}

func TestJournalUnavailableHoldsResumes(t *testing.T) {
	mr := miniredis.RunT(t)
	r := newRedis(t, mr, time.Minute)
	lc := &recLC{}
	j := NewJournaled(lc, r, slog.New(slog.DiscardHandler))
	mr.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := j.Resume(ctx, sched.ActorRef{Atespace: "ns", Name: "a"}, "p", sched.ReleaseSuspend)
	if !errors.Is(err, sched.ErrCapacity) {
		t.Fatalf("err = %v, want ErrCapacity", err)
	}
	if len(lc.calls) != 0 {
		t.Errorf("actor resumed without a journal entry: %v", lc.calls)
	}
}
