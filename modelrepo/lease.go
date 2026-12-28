package modelrepo

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// ErrLeaseLocked means another repository write owns the aggregate's lease.
// The operation did not run and may be retried by the caller.
var ErrLeaseLocked = errors.New("aggregate write lease is held")

// ErrLeaseLost means the repository could not confirm it still owned the
// lease. This prevents starting an insert but cannot undo an in-flight insert.
var ErrLeaseLost = errors.New("aggregate write lease lost")

const (
	renewInterval  = 2 * time.Second
	leaseIOTimeout = 2 * time.Second
)

func withLease(ctx context.Context, bucket jetstream.KeyValue, key string, work func(context.Context, func() error) error) (err error) {
	acquireCtx, cancelAcquire := context.WithTimeout(ctx, leaseIOTimeout)
	revision, err := bucket.Create(acquireCtx, key, nil)
	cancelAcquire()
	if errors.Is(err, jetstream.ErrKeyExists) {
		return fmt.Errorf("acquire %s: %w", key, ErrLeaseLocked)
	}
	if err != nil {
		return fmt.Errorf("acquire %s: %w", key, err)
	}

	workCtx, cancelWork := context.WithCancelCause(ctx)
	heartbeatCtx, stopHeartbeat := context.WithCancel(workCtx)
	done := make(chan struct{})
	// The heartbeat owns the revision until done is closed. A synchronous
	// check before Insert goes through that same goroutine, so updates never
	// race each other or release.
	verify := make(chan chan error)
	var leaseErr error
	go func() {
		defer close(done)
		ticker := time.NewTicker(renewInterval)
		defer ticker.Stop()
		renew := func() error {
			ctx, cancel := context.WithTimeout(heartbeatCtx, leaseIOTimeout)
			defer cancel()
			next, err := bucket.Update(ctx, key, nil, revision)
			if err == nil {
				revision = next
				return nil
			}
			if cause := context.Cause(heartbeatCtx); cause != nil {
				return cause
			}
			leaseErr = fmt.Errorf("renew %s: %w: %w", key, ErrLeaseLost, err)
			cancelWork(leaseErr)
			return leaseErr
		}
		for {
			select {
			case <-heartbeatCtx.Done():
				return
			case <-ticker.C:
				if renew() != nil {
					return
				}
			case reply := <-verify:
				err := renew()
				reply <- err
				if err != nil {
					return
				}
			}
		}
	}()
	defer func() {
		stopHeartbeat()
		<-done
		cancelWork(nil)
		if leaseErr != nil && !errors.Is(err, leaseErr) {
			err = errors.Join(err, leaseErr)
		}
		cleanupCtx, cancelCleanup := context.WithTimeout(context.WithoutCancel(ctx), leaseIOTimeout)
		defer cancelCleanup()
		if releaseErr := bucket.Delete(cleanupCtx, key, jetstream.LastRevision(revision)); releaseErr != nil && !errors.Is(releaseErr, jetstream.ErrKeyExists) {
			// Not a write failure: the insert may already have succeeded. The
			// bucket expires the key if cleanup cannot reach JetStream.
			slog.WarnContext(cleanupCtx, "could not release aggregate write lease", "key", key, "error", releaseErr)
		}
	}()
	guard := func() error {
		reply := make(chan error, 1)
		select {
		case verify <- reply:
		case <-workCtx.Done():
			return context.Cause(workCtx)
		}
		select {
		case err := <-reply:
			if err != nil {
				return err
			}
			return context.Cause(workCtx)
		case <-workCtx.Done():
			return context.Cause(workCtx)
		}
	}
	return work(workCtx, guard)
}
