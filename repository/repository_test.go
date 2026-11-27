package repository_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"time"

	goesrepo "github.com/modernice/goes/aggregate/repository"
	"github.com/modernice/goes/event"

	"github.com/google/uuid"
	"github.com/modernice/goes/aggregate"
	"github.com/modernice/goes/event/eventstore"
	"github.com/modernice/goes/persistence/model"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/olpie101/fast-forward/repository"
)

func factory(id uuid.UUID) *aggregate.Base { return aggregate.New("counter", id) }

func leaseBucket(t *testing.T) jetstream.KeyValue {
	t.Helper()
	return configuredBucket(t, 5*time.Second, jetstream.MemoryStorage)
}

func configuredBucket(t *testing.T, ttl time.Duration, storage jetstream.StorageType) jetstream.KeyValue {
	t.Helper()
	s, err := server.NewServer(&server.Options{JetStream: true, Port: -1, StoreDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	s.Start()
	t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })
	if !s.ReadyForConnections(5 * time.Second) {
		t.Fatal("NATS not ready")
	}
	nc, err := nats.Connect(s.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	bucket, err := js.CreateKeyValue(context.Background(), jetstream.KeyValueConfig{Bucket: "aggregate_use_leases", Storage: storage, TTL: ttl})
	if err != nil {
		t.Fatal(err)
	}
	return bucket
}

func TestUseSerializesFreshReads(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	store := eventstore.New()
	bucket := leaseBucket(t)
	r1, err := repository.New(ctx, store, factory, bucket)
	if err != nil {
		t.Fatal(err)
	}
	r2, err := repository.New(ctx, store, factory, bucket)
	if err != nil {
		t.Fatal(err)
	}
	id := uuid.New()
	seed := factory(id)
	seed.RecordChange(event.New[any]("increment", struct{}{}, event.Aggregate(id, "counter", 1)))
	if err := goesrepo.Typed(goesrepo.New(store), factory).Save(ctx, seed); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 20)
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			r := r1
			if i%2 == 0 {
				r = r2
			}
			errs <- r.Use(ctx, id, func(a *aggregate.Base) error {
				_, _, v := a.Aggregate()
				a.RecordChange(event.New[any]("increment", struct{}{}, event.Aggregate(id, "counter", v+1)))
				return nil
			})
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	a, err := r1.Fetch(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	_, _, v := a.Aggregate()
	if v != 21 {
		t.Fatalf("version = %d, want 21", v)
	}
}

func TestUseCreateAndCallbackFailure(t *testing.T) {
	ctx := context.Background()
	r, err := repository.New(ctx, eventstore.New(), factory, leaseBucket(t), repository.WithCreateIfNotFoundOnUse())
	if err != nil {
		t.Fatal(err)
	}
	id := uuid.New()
	rejected := errors.New("rejected")
	if err := r.Use(ctx, id, func(a *aggregate.Base) error {
		a.RecordChange(event.New[any]("increment", struct{}{}, event.Aggregate(id, "counter", 1)))
		return rejected
	}); !errors.Is(err, rejected) {
		t.Fatalf("callback error = %v", err)
	}
	if _, err := r.Fetch(ctx, id); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("failed callback persisted: %v", err)
	}
	if err := r.Use(ctx, id, func(a *aggregate.Base) error {
		a.RecordChange(event.New[any]("increment", struct{}{}, event.Aggregate(id, "counter", 1)))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Fetch(ctx, id); err != nil {
		t.Fatal(err)
	}
}

func TestRepositoryWriteContract(t *testing.T) {
	r, err := repository.New(context.Background(), eventstore.New(), factory, leaseBucket(t))
	if err != nil {
		t.Fatal(err)
	}
	var _ model.Repository[*aggregate.Base, uuid.UUID] = r
	ctx := context.Background()
	a := factory(uuid.New())
	for _, tc := range []struct {
		name string
		call func() error
		want error
	}{
		{"save", func() error { return r.Save(ctx, a) }, repository.ErrDirectSaveUnsupported},
		{"delete", func() error { return r.Delete(ctx, a) }, repository.ErrDirectDeleteUnsupported},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.call(); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
	if _, err := r.Fetch(ctx, a.ModelID()); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("Fetch missing = %v", err)
	}
}
