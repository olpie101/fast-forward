package repository_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/modernice/goes/aggregate"
	"github.com/modernice/goes/codec"
	"github.com/modernice/goes/event"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/olpie101/fast-forward/kv"
	"github.com/olpie101/fast-forward/repository"
	store "github.com/olpie101/fast-forward/store/nats"
)

func TestRepositoryWithNATSEventStore(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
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
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "events", Subjects: []string{"es.counter.>"}, Storage: jetstream.MemoryStorage}); err != nil {
		t.Fatal(err)
	}
	leases, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "aggregate_use_leases", Storage: jetstream.MemoryStorage, TTL: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	legacy, err := nc.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	writeKV, err := legacy.CreateKeyValue(&nats.KeyValueConfig{Bucket: "insert_leases", Storage: nats.MemoryStorage, TTL: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	versionKV, err := legacy.CreateKeyValue(&nats.KeyValueConfig{Bucket: "versions", Storage: nats.MemoryStorage})
	if err != nil {
		t.Fatal(err)
	}
	enc := codec.New()
	codec.Register[int](enc, "increment")
	es, err := store.New(nc, enc, store.WithWriteLeaseKV(kv.New[*kv.NilValue](writeKV)), store.WithVersionKV(kv.New[*kv.UInt64Value](versionKV)))
	if err != nil {
		t.Fatal(err)
	}
	r, err := repository.New(ctx, es, factory, leases, repository.WithCreateIfNotFoundOnUse())
	if err != nil {
		t.Fatal(err)
	}
	id := uuid.New()
	for i := 0; i < 3; i++ {
		if err := r.Use(ctx, id, func(a *aggregate.Base) error {
			_, _, v := a.Aggregate()
			a.RecordChange(event.New[any]("increment", 1, event.Aggregate(id, "counter", v+1)))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	a, err := r.Fetch(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	_, _, v := a.Aggregate()
	if v != 3 {
		t.Fatalf("version = %d, want 3", v)
	}
}
