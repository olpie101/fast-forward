package modelrepo

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/modernice/goes/event"
	"github.com/modernice/goes/event/query"
	"github.com/modernice/goes/helper/streams"
	"github.com/modernice/goes/persistence/model"
)

// ErrVersionNotFound means the aggregate exists but has no event at the
// requested version.
var ErrVersionNotFound = errors.New("aggregate version not found")

// MaxBatchSize is the maximum number of IDs passed to FetchMany.
const MaxBatchSize = 1000

// FetchVersion loads the specified version. Version zero loads the latest.
// It never creates an aggregate. A version prior to a soft deletion can still
// be fetched; a version whose history ends in a deletion cannot.
func (r *Repository[M]) FetchVersion(ctx context.Context, id uuid.UUID, version int) (M, error) {
	if version == 0 {
		return r.fetch(ctx, id)
	}
	var zero M
	if id == uuid.Nil || version < 0 {
		return zero, errors.New("fetch version: non-nil UUID and non-negative version are required")
	}
	// Replay only through the requested event. Filtering by version here
	// also makes no history distinct from a requested version that is absent.
	history, err := r.query(ctx, []uuid.UUID{id}, version)
	if err != nil {
		return zero, err
	}
	if len(history) == 0 {
		return zero, model.ErrNotFound
	}
	_, _, last := history[len(history)-1].Aggregate()
	if last != version {
		return zero, fmt.Errorf("fetch %s/%s at %d: %w", r.name, id, version, ErrVersionNotFound)
	}
	return r.replay(id, history)
}

// FetchMany loads the current state for up to MaxBatchSize IDs in one event
// query. Missing and soft-deleted aggregates are omitted, duplicate IDs are
// returned once, and results follow the order of the first occurrence of each
// ID. It ignores create-if-not-found settings.
func (r *Repository[M]) FetchMany(ctx context.Context, ids []uuid.UUID) ([]M, error) {
	if len(ids) > MaxBatchSize {
		return nil, fmt.Errorf("fetch many: %d IDs exceeds maximum %d", len(ids), MaxBatchSize)
	}
	out := make([]M, 0, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	unique := make([]uuid.UUID, 0, len(ids))
	histories := make(map[uuid.UUID][]event.Event, len(ids))
	for i, id := range ids {
		if id == uuid.Nil {
			return nil, fmt.Errorf("fetch many: nil UUID at index %d", i)
		}
		if _, seen := histories[id]; !seen {
			unique = append(unique, id)
			histories[id] = nil
		}
	}
	history, err := r.query(ctx, unique, 0)
	if err != nil {
		return nil, err
	}
	for _, e := range history {
		id, _, _ := e.Aggregate()
		histories[id] = append(histories[id], e)
	}
	for _, id := range unique {
		if err := context.Cause(ctx); err != nil {
			return nil, err
		}
		if len(histories[id]) == 0 {
			continue
		}
		m, err := r.replay(id, histories[id])
		if errors.Is(err, ErrAggregateDeleted) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, nil
}

func (r *Repository[M]) query(ctx context.Context, ids []uuid.UUID, maxVersion int) ([]event.Event, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	in, errs, err := r.store.Query(ctx, query.New(
		query.AggregateName(r.name), query.AggregateID(ids...), query.SortBy(event.SortAggregateVersion, event.SortAsc),
	))
	if err != nil {
		return nil, fmt.Errorf("query aggregate events: %w", err)
	}
	var history []event.Event
	if err := streams.Walk(ctx, func(e event.Event) error {
		_, _, version := e.Aggregate()
		if maxVersion == 0 || version <= maxVersion {
			history = append(history, e)
		}
		return nil
	}, in, errs); err != nil {
		return nil, fmt.Errorf("read aggregate events: %w", err)
	}
	if err := context.Cause(ctx); err != nil {
		return nil, fmt.Errorf("read aggregate events: %w", err)
	}
	return history, nil
}
