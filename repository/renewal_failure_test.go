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

func TestUseRenewalLossDoesNotRerunCallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	t.Cleanup(cancel)
	bucket := leaseBucket(t)
	r, err := repository.New(ctx, eventstore.New(), factory, bucket, repository.WithCreateIfNotFoundOnUse())
	if err != nil {
		t.Fatal(err)
	}
	id := uuid.New()
	calls := 0
	err = r.Use(ctx, id, func(a *aggregate.Base) error {
		calls++
		a.RecordChange(event.New[any]("increment", struct{}{}, event.Aggregate(id, "counter", 1)))
		if _, err := bucket.Put(ctx, "counter."+id.String(), []byte("successor")); err != nil {
			return err
		}
		// Allow the two-second renewal to discover its rejected CAS.
		timer := time.NewTimer(2500 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if !errors.Is(err, repository.ErrLeaseLost) {
		t.Fatalf("Use = %v", err)
	}
	if calls != 1 {
		t.Fatalf("callback calls = %d", calls)
	}
	if _, err := r.Fetch(ctx, id); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("renewal failure persisted: %v", err)
	}
}
