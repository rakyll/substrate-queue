package store

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/rakyll/substrate-queue/internal/sched"
)

// The hash <prefix>active maps every actor this queue has resumed and not yet
// released to the way it is to be released. A process that dies takes its
// in-memory bookkeeping with it; the hash is how its successor finds the
// actors left holding worker pods.

func (r *Redis) addActive(ctx context.Context, a sched.ActorRef, mode sched.ReleaseMode) error {
	return r.rdb.HSet(ctx, r.activeKey(), a.String(), string(mode)).Err()
}

func (r *Redis) removeActive(ctx context.Context, a sched.ActorRef) error {
	return r.rdb.HDel(ctx, r.activeKey(), a.String()).Err()
}

type activation struct {
	actor sched.ActorRef
	mode  sched.ReleaseMode
}

func (r *Redis) active(ctx context.Context) ([]activation, error) {
	fields, err := r.rdb.HGetAll(ctx, r.activeKey()).Result()
	if err != nil {
		return nil, err
	}
	out := make([]activation, 0, len(fields))
	for member, mode := range fields {
		atespace, name, ok := strings.Cut(member, "/")
		if !ok {
			continue
		}
		out = append(out, activation{sched.ActorRef{Atespace: atespace, Name: name}, sched.ReleaseMode(mode)})
	}
	return out, nil
}

// Journaled wraps a Lifecycle so that every activation is recorded in Redis
// for as long as the actor is resumed. Actors that are never released
// (sched.ReleaseNone) are not recorded.
type Journaled struct {
	inner sched.Lifecycle
	redis *Redis
	log   *slog.Logger
}

// NewJournaled returns inner with its activations journaled in r.
func NewJournaled(inner sched.Lifecycle, r *Redis, log *slog.Logger) *Journaled {
	return &Journaled{inner: inner, redis: r, log: log}
}

// Resume implements sched.Lifecycle. An actor is journaled before it is
// resumed: an entry for an actor that never started costs one needless
// release later, while a running actor with no entry would never be released.
func (j *Journaled) Resume(ctx context.Context, a sched.ActorRef, pool string, release sched.ReleaseMode) error {
	if release == sched.ReleaseNone {
		return j.inner.Resume(ctx, a, pool, release)
	}
	if err := j.redis.addActive(ctx, a, release); err != nil {
		// Hold the queue back like an exhausted pool until Redis answers.
		return fmt.Errorf("%w: journaling activation: %v", sched.ErrCapacity, err)
	}
	err := j.inner.Resume(ctx, a, pool, release)
	if errors.Is(err, sched.ErrCapacity) || errors.Is(err, sched.ErrRetry) {
		// Definitely not started. Any other failure may have left the actor
		// running, so its entry stays.
		if rerr := j.redis.removeActive(ctx, a); rerr != nil {
			j.log.Warn("removing journal entry failed", "actor", a.String(), "err", rerr)
		}
	}
	return err
}

// Release implements sched.Lifecycle.
func (j *Journaled) Release(ctx context.Context, a sched.ActorRef, mode sched.ReleaseMode) error {
	if err := j.inner.Release(ctx, a, mode); err != nil {
		return err
	}
	if err := j.redis.removeActive(ctx, a); err != nil {
		j.log.Warn("removing journal entry failed", "actor", a.String(), "err", err)
	}
	return nil
}

// ReleaseLeftovers releases the actors a previous process resumed and did not
// live to release. Call it before the scheduler starts resuming actors. It
// returns how many actors it released.
func (j *Journaled) ReleaseLeftovers(ctx context.Context) (int, error) {
	actors, err := j.redis.active(ctx)
	if err != nil {
		return 0, fmt.Errorf("redis read journal: %w", err)
	}
	released := 0
	for _, act := range actors {
		a := act.actor
		err := j.inner.Release(ctx, a, act.mode)
		switch {
		case err == nil:
			released++
		case errors.Is(err, sched.ErrRetry) || ctx.Err() != nil:
			// Left in the journal for the next start.
			j.log.Warn("releasing leftover actor failed; will retry at next start", "actor", a.String(), "err", err)
			continue
		default:
			j.log.Warn("leftover actor could not be released; forgetting it", "actor", a.String(), "err", err)
		}
		if err := j.redis.removeActive(ctx, a); err != nil {
			return released, fmt.Errorf("redis update journal: %w", err)
		}
	}
	return released, nil
}
