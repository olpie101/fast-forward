package repository_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/modernice/goes/aggregate"
	"github.com/modernice/goes/event"
	"github.com/modernice/goes/event/eventstore"
	"github.com/modernice/goes/persistence/model"
	"github.com/olpie101/fast-forward/repository"
)

func TestUseRenewalAndWaitCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	t.Cleanup(cancel)
	store := eventstore.New()
	bucket := leaseBucket(t)
	r, err := repository.New(ctx, store, factory, bucket, repository.WithCreateIfNotFoundOnUse())
	if err != nil {
		t.Fatal(err)
	}
	other, err := repository.New(ctx, store, factory, bucket, repository.WithCreateIfNotFoundOnUse())
	if err != nil {
		t.Fatal(err)
	}
	id := uuid.New()
	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- r.Use(ctx, id, func(a *aggregate.Base) error {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
			return nil
		})
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	time.Sleep(5500 * time.Millisecond)
	waitCtx, stop := context.WithTimeout(ctx, 150*time.Millisecond)
	defer stop()
	called := false
	err = other.Use(waitCtx, id, func(*aggregate.Base) error { called = true; return nil })
	if !errors.Is(err, context.DeadlineExceeded) || called {
		t.Fatalf("contender = %v, callback = %v", err, called)
	}
	if err := other.Use(ctx, uuid.New(), func(*aggregate.Base) error { return nil }); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := other.Use(ctx, id, func(*aggregate.Base) error { return nil }); err != nil {
		t.Fatal(err)
	}
}

func TestUseLeaseLossDoesNotPersistOrReleaseSuccessor(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	bucket := leaseBucket(t)
	r, err := repository.New(ctx, eventstore.New(), factory, bucket, repository.WithCreateIfNotFoundOnUse())
	if err != nil {
		t.Fatal(err)
	}
	id := uuid.New()
	key := "counter." + id.String()
	err = r.Use(ctx, id, func(a *aggregate.Base) error {
		a.RecordChange(event.New[any]("increment", struct{}{}, event.Aggregate(id, "counter", 1)))
		// Fault injection: replace ownership while this callback is running.
		if _, err := bucket.Put(ctx, key, []byte("successor")); err != nil {
			return err
		}
		return nil
	})
	if !errors.Is(err, repository.ErrLeaseLost) {
		t.Fatalf("Use = %v", err)
	}
	if _, err := r.Fetch(ctx, id); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("lost owner persisted: %v", err)
	}
	waitCtx, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	defer stop()
	if err := r.Use(waitCtx, id, func(*aggregate.Base) error { t.Error("successor lease deleted"); return nil }); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wait = %v", err)
	}
}

func TestUseCancellationAndPanicRelease(t *testing.T) {
	r, err := repository.New(context.Background(), eventstore.New(), factory, leaseBucket(t), repository.WithCreateIfNotFoundOnUse())
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"cancel", "panic"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			id := uuid.New()
			if mode == "cancel" {
				err := r.Use(ctx, id, func(a *aggregate.Base) error {
					cancel()
					a.RecordChange(event.New[any]("increment", struct{}{}, event.Aggregate(id, "counter", 1)))
					return nil
				})
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("Use = %v", err)
				}
				if _, err := r.Fetch(context.Background(), id); !errors.Is(err, model.ErrNotFound) {
					t.Fatalf("cancelled callback persisted: %v", err)
				}
			} else {
				func() {
					defer func() {
						if recover() == nil {
							t.Error("panic swallowed")
						}
					}()
					err := r.Use(ctx, id, func(*aggregate.Base) error { panic("callback panic") })
					if err != nil {
						t.Error(err)
					}
				}()
			}
			retryCtx, stop := context.WithTimeout(context.Background(), time.Second)
			defer stop()
			if err := r.Use(retryCtx, id, func(*aggregate.Base) error { return nil }); err != nil {
				t.Fatalf("lease not released: %v", err)
			}
		})
	}
}
