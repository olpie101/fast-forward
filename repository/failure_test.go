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
	"github.com/nats-io/nats.go/jetstream"
	"github.com/olpie101/fast-forward/repository"
)

type failingStore struct {
	event.Store
	err error
}

func (s failingStore) Insert(context.Context, ...event.Event) error { return s.err }

func TestUsePersistenceFailureReleasesLease(t *testing.T) {
	ctx := context.Background()
	failure := errors.New("insert failed")
	r, err := repository.New(ctx, failingStore{eventstore.New(), failure}, factory, leaseBucket(t), repository.WithCreateIfNotFoundOnUse())
	if err != nil {
		t.Fatal(err)
	}
	id := uuid.New()
	calls := 0
	for i := 0; i < 2; i++ {
		opCtx, cancel := context.WithTimeout(ctx, time.Second)
		err := r.Use(opCtx, id, func(a *aggregate.Base) error {
			calls++
			a.RecordChange(event.New[any]("increment", struct{}{}, event.Aggregate(id, "counter", 1)))
			return nil
		})
		cancel()
		if !errors.Is(err, failure) {
			t.Fatalf("Use = %v", err)
		}
	}
	if calls != 2 {
		t.Fatalf("callback calls = %d", calls)
	}
	if _, err := r.Fetch(ctx, id); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("failed insert persisted: %v", err)
	}
}

func TestUseRecoversExpiredLease(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 9*time.Second)
	t.Cleanup(cancel)
	bucket := leaseBucket(t)
	id := uuid.New()
	if _, err := bucket.Create(ctx, "counter."+id.String(), []byte("crashed owner")); err != nil {
		t.Fatal(err)
	}
	r, err := repository.New(ctx, eventstore.New(), factory, bucket, repository.WithCreateIfNotFoundOnUse())
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	if err := r.Use(ctx, id, func(*aggregate.Base) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if time.Since(started) < 4500*time.Millisecond {
		t.Fatal("entered before crashed owner's lease expired")
	}
}

func TestNewRejectsIncorrectBucketPolicy(t *testing.T) {
	for _, tc := range []struct {
		name    string
		ttl     time.Duration
		storage jetstream.StorageType
	}{
		{"wrong TTL", time.Second, jetstream.MemoryStorage},
		{"file storage", 5 * time.Second, jetstream.FileStorage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := repository.New(context.Background(), eventstore.New(), factory, configuredBucket(t, tc.ttl, tc.storage)); err == nil {
				t.Fatal("accepted incompatible bucket")
			}
		})
	}
}
