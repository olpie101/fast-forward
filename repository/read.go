package repository

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	goesrepo "github.com/modernice/goes/aggregate/repository"
	"github.com/modernice/goes/persistence/model"
)

var (
	// ErrAggregateDeleted identifies aggregates soft-deleted through events.
	ErrAggregateDeleted = goesrepo.ErrDeleted
	// ErrVersionNotFound identifies a version beyond the available history.
	ErrVersionNotFound = goesrepo.ErrVersionNotFound
)

// FetchVersion returns a fresh historical aggregate. Zero means latest. Creation
// options never apply to historical reads.
func (r *Repository[M]) FetchVersion(ctx context.Context, id uuid.UUID, version int) (M, error) {
	var zero M
	if version < 0 {
		return zero, errors.New("fetch version: negative version")
	}
	if version == 0 {
		return r.Fetch(ctx, id)
	}
	latest, err := r.Fetch(ctx, id)
	if err != nil {
		return zero, err
	}
	_, _, current := latest.Aggregate()
	if version > current {
		return zero, fmt.Errorf("fetch version %d: %w", version, ErrVersionNotFound)
	}
	a, err := r.repo.FetchVersion(ctx, id, version)
	if err != nil {
		return zero, fmt.Errorf("fetch version %d: %w", version, err)
	}
	return a, nil
}

// MaxBatchSize bounds batch reads. FetchMany performs no authorization; callers
// must validate access to every ID before calling it.
const MaxBatchSize = 1000

// FetchMany returns existing, non-deleted aggregates once each, in unspecified
// order. Missing/deleted aggregates are skipped; operational errors propagate.
func (r *Repository[M]) FetchMany(ctx context.Context, ids []uuid.UUID) ([]M, error) {
	if len(ids) > MaxBatchSize {
		return nil, fmt.Errorf("fetch many: maximum batch size is %d", MaxBatchSize)
	}
	for _, id := range ids {
		if id == uuid.Nil {
			return nil, errors.New("fetch many: nil UUID")
		}
	}
	out := make([]M, 0, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	seen := make(map[uuid.UUID]bool, len(ids))
	for _, id := range ids {
		if seen[id] {
			continue
		}
		seen[id] = true
		a, err := r.Fetch(ctx, id)
		if errors.Is(err, model.ErrNotFound) || errors.Is(err, ErrAggregateDeleted) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("fetch many: %w", err)
		}
		out = append(out, a)
	}
	return out, nil
}
