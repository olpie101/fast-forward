package repository_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/modernice/goes/aggregate"
	"github.com/modernice/goes/event"
	"github.com/modernice/goes/event/eventstore"
	"github.com/modernice/goes/persistence/model"
	"github.com/olpie101/fast-forward/repository"
)

type deletion struct{}

func (deletion) SoftDelete() bool { return true }

func TestHistoricalAndBatchReads(t *testing.T) {
	ctx := context.Background()
	r, err := repository.New(ctx, eventstore.New(), factory, leaseBucket(t), repository.WithCreateIfNotFoundOnUse())
	if err != nil {
		t.Fatal(err)
	}
	id := uuid.New()
	for i := 0; i < 2; i++ {
		if err := r.Use(ctx, id, func(a *aggregate.Base) error {
			_, _, v := a.Aggregate()
			a.RecordChange(event.New[any]("increment", struct{}{}, event.Aggregate(id, "counter", v+1)))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	a, err := r.FetchVersion(ctx, id, 1)
	if err != nil {
		t.Fatal(err)
	}
	_, _, v := a.Aggregate()
	if v != 1 {
		t.Fatalf("historical version = %d", v)
	}
	a, err = r.FetchVersion(ctx, id, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, _, v = a.Aggregate()
	if v != 2 {
		t.Fatalf("latest version = %d", v)
	}
	if _, err := r.FetchVersion(ctx, id, 3); !errors.Is(err, repository.ErrVersionNotFound) {
		t.Fatalf("missing version = %v", err)
	}
	if _, err := r.FetchVersion(ctx, uuid.New(), 1); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("missing aggregate = %v", err)
	}
	many, err := r.FetchMany(ctx, []uuid.UUID{id, uuid.New(), id})
	if err != nil {
		t.Fatal(err)
	}
	if len(many) != 1 || many[0].ModelID() != id {
		t.Fatalf("batch = %v", many)
	}
	if err := r.Use(ctx, id, func(a *aggregate.Base) error {
		_, _, v := a.Aggregate()
		a.RecordChange(event.New[any]("deleted", deletion{}, event.Aggregate(id, "counter", v+1)))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Fetch(ctx, id); !errors.Is(err, repository.ErrAggregateDeleted) {
		t.Fatalf("deleted fetch = %v", err)
	}
	if err := r.Use(ctx, id, func(*aggregate.Base) error { t.Error("recreated deleted aggregate"); return nil }); !errors.Is(err, repository.ErrAggregateDeleted) {
		t.Fatalf("deleted use = %v", err)
	}
	many, err = r.FetchMany(ctx, []uuid.UUID{id})
	if err != nil || len(many) != 0 {
		t.Fatalf("deleted batch = %v, %v", many, err)
	}
}
