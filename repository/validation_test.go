package repository_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/modernice/goes/aggregate"
	"github.com/modernice/goes/event/eventstore"
	"github.com/modernice/goes/persistence/model"
	"github.com/olpie101/fast-forward/repository"
)

func TestInvalidIDsAndMissingAggregate(t *testing.T) {
	ctx := context.Background()
	r, err := repository.New(ctx, eventstore.New(), factory, leaseBucket(t))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Fetch(ctx, uuid.Nil); err == nil {
		t.Error("Fetch accepted nil UUID")
	}
	if _, err := r.FetchMany(ctx, []uuid.UUID{uuid.Nil}); err == nil {
		t.Error("FetchMany accepted nil UUID")
	}
	if _, err := r.FetchVersion(ctx, uuid.New(), -1); err == nil {
		t.Error("FetchVersion accepted negative version")
	}
	if err := r.Use(ctx, uuid.New(), func(*aggregate.Base) error { t.Error("callback invoked for missing aggregate"); return nil }); !errors.Is(err, model.ErrNotFound) {
		t.Errorf("Use missing = %v", err)
	}
	if err := r.Use(ctx, uuid.Nil, func(*aggregate.Base) error { t.Error("callback invoked for nil ID"); return nil }); err == nil {
		t.Error("Use accepted nil ID")
	}
	if err := r.Use(ctx, uuid.New(), nil); err == nil {
		t.Error("Use accepted nil callback")
	}
}
