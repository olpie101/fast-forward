// Package modelrepo provides typed, event-sourced aggregate repositories with
// JetStream leases for writes made through the repository.
package modelrepo

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"regexp"

	"github.com/google/uuid"
	"github.com/modernice/goes/aggregate"
	"github.com/modernice/goes/event"
	"github.com/modernice/goes/persistence/model"
	"github.com/nats-io/nats.go/jetstream"
)

// ErrVersionConflict means the caller's committed version does not match the
// latest stored version. Pending events were not written or rebased.
var ErrVersionConflict = errors.New("aggregate version conflict")

// ErrInsertOutcomeUnknown means an insert returned an error and some or all
// pending events may already be persisted. Reload and inspect the history
// before retrying, rather than resubmitting the original batch.
var ErrInsertOutcomeUnknown = errors.New("aggregate insert outcome unknown")

// ErrAggregateDeleted means the aggregate was soft-deleted by its event history.
var ErrAggregateDeleted = errors.New("aggregate deleted")

var aggregateNamePattern = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

type eventAggregate interface {
	aggregate.TypedAggregate
	aggregate.Committer
}

// Repository loads and persists one type of event-sourced aggregate.
// Construct it with New. Reads are not cached.
type Repository[M eventAggregate] struct {
	store   event.Store
	leases  jetstream.KeyValue
	factory func(uuid.UUID) M
	name    string
	options options
}

// New creates a repository for a single aggregate type. The lease bucket must
// be provisioned separately from the event-store write lease bucket, with a
// five-second TTL (max age) and history 1. Share the repository lease bucket
// across processes that write to the same event store.
//
// The factory must return a new, empty aggregate for the requested ID. New
// calls it once with uuid.Nil to determine the aggregate name.
func New[M eventAggregate](store event.Store, leaseBucket jetstream.KeyValue, factory func(uuid.UUID) M, opts ...Option) (*Repository[M], error) {
	if isNil(store) || isNil(leaseBucket) || factory == nil {
		return nil, errors.New("modelrepo: event store, lease bucket, and factory are required")
	}
	sample := factory(uuid.Nil)
	if isNil(sample) {
		return nil, errors.New("modelrepo: factory returned a nil aggregate")
	}
	_, name, _ := sample.Aggregate()
	if !aggregateNamePattern.MatchString(name) {
		return nil, fmt.Errorf("modelrepo: invalid aggregate name %q", name)
	}
	r := &Repository[M]{store: store, leases: leaseBucket, factory: factory, name: name}
	for _, opt := range opts {
		if opt == nil {
			return nil, errors.New("modelrepo: nil option")
		}
		opt(&r.options)
	}
	return r, nil
}

// Fetch loads the latest version of an aggregate without acquiring a lease.
func (r *Repository[M]) Fetch(ctx context.Context, id uuid.UUID) (M, error) {
	return r.fetchOrCreate(ctx, id, r.options.createOnFetch)
}

// Save persists pending events under the repository's write lease. The
// caller's committed version must match the latest stored version (zero for a
// new aggregate). It does not retry or renumber the caller's pending events.
func (r *Repository[M]) Save(ctx context.Context, m M) error {
	if isNil(m) {
		return errors.New("save aggregate: nil aggregate")
	}
	id, name, base := m.Aggregate()
	if name != r.name || id == uuid.Nil || base < 0 {
		return fmt.Errorf("save aggregate: invalid identity or version for %q/%s at version %d", name, id, base)
	}
	return withLease(ctx, r.leases, r.leaseKey(id), func(ctx context.Context, guard func() error) error {
		var latest int
		stored, err := r.fetch(ctx, id)
		switch {
		case err == nil:
			_, _, latest = stored.Aggregate()
		case errors.Is(err, model.ErrNotFound):
			// No history yet; only a version-zero aggregate can be saved.
		default:
			return fmt.Errorf("load latest version for save: %w", err)
		}
		if base != latest {
			return fmt.Errorf("save %s/%s: %w: expected stored version %d, got %d", name, id, ErrVersionConflict, base, latest)
		}
		return r.save(ctx, id, base, m, guard)
	})
}

// Use takes the aggregate's write lease, loads fresh state, and calls fn.
// It saves pending events only if fn succeeds and the lease is still owned.
// Use does not retry fn. The callback should only modify the supplied aggregate;
// the lease cannot roll back external side effects or forcibly stop Go code.
func (r *Repository[M]) Use(ctx context.Context, id uuid.UUID, fn func(M) error) error {
	if id == uuid.Nil || fn == nil {
		return errors.New("use aggregate: non-nil UUID and callback are required")
	}
	return withLease(ctx, r.leases, r.leaseKey(id), func(ctx context.Context, guard func() error) error {
		m, err := r.fetchOrCreate(ctx, id, r.options.createOnUse)
		if err != nil {
			return fmt.Errorf("load aggregate for use: %w", err)
		}
		_, _, base := m.Aggregate()
		if err := guard(); err != nil {
			return err
		}
		if err := fn(m); err != nil {
			return fmt.Errorf("use callback: %w", err)
		}
		return r.save(ctx, id, base, m, guard)
	})
}

func (r *Repository[M]) leaseKey(id uuid.UUID) string {
	return "modelrepo." + r.name + "." + id.String()
}

func (r *Repository[M]) save(ctx context.Context, id uuid.UUID, base int, m M, guard func() error) error {
	if mid, name, version := m.Aggregate(); mid != id || name != r.name || version != base {
		return errors.New("save aggregate: identity or committed version changed")
	}
	changes := m.AggregateChanges()
	if len(changes) == 0 {
		return context.Cause(ctx)
	}
	ref := aggregate.Ref{Name: r.name, ID: id}
	for i, change := range changes {
		if isNil(change) {
			return fmt.Errorf("save %s/%s: nil pending event at index %d", r.name, id, i)
		}
		_, _, version := change.Aggregate()
		if want := base + i + 1; version != want {
			return fmt.Errorf("save %s/%s: expected pending version %d, got %d", r.name, id, want, version)
		}
	}
	if err := aggregate.ValidateConsistency(ref, base, changes); err != nil {
		return fmt.Errorf("validate pending events: %w", err)
	}
	if err := guard(); err != nil {
		return err
	}
	if err := r.store.Insert(ctx, changes...); err != nil {
		return fmt.Errorf("insert aggregate events: %w: %w", ErrInsertOutcomeUnknown, err)
	}
	m.Commit()
	return nil
}

func (r *Repository[M]) fetchOrCreate(ctx context.Context, id uuid.UUID, fallback bool) (M, error) {
	m, err := r.fetch(ctx, id)
	if errors.Is(err, model.ErrNotFound) && shouldCreate(ctx, fallback) {
		return r.empty(id)
	}
	return m, err
}

func (r *Repository[M]) fetch(ctx context.Context, id uuid.UUID) (M, error) {
	var zero M
	if id == uuid.Nil {
		return zero, errors.New("fetch aggregate: nil UUID")
	}
	history, err := r.query(ctx, []uuid.UUID{id}, 0)
	if err != nil {
		return zero, err
	}
	if len(history) == 0 {
		return zero, model.ErrNotFound
	}
	return r.replay(id, history)
}

func (r *Repository[M]) replay(id uuid.UUID, history []event.Event) (M, error) {
	var zero M
	var deleted bool
	for _, e := range history {
		data := e.Data()
		if d, ok := data.(aggregate.SoftDeleter); ok && d.SoftDelete() {
			deleted = true
		}
		if d, ok := data.(aggregate.SoftRestorer); ok && d.SoftRestore() {
			deleted = false
		}
	}
	if deleted {
		return zero, fmt.Errorf("%s/%s: %w", r.name, id, ErrAggregateDeleted)
	}
	m, err := r.empty(id)
	if err != nil {
		return zero, err
	}
	if err := aggregate.ApplyHistory(m, history); err != nil {
		return zero, fmt.Errorf("replay %s/%s: %w", r.name, id, err)
	}
	return m, nil
}

func (r *Repository[M]) empty(id uuid.UUID) (M, error) {
	var zero M
	m := r.factory(id)
	if isNil(m) {
		return zero, errors.New("modelrepo: factory returned a nil aggregate")
	}
	if mid, name, version := m.Aggregate(); mid != id || name != r.name || version != 0 || len(m.AggregateChanges()) != 0 {
		return zero, fmt.Errorf("modelrepo: factory must return a new %s/%s aggregate", r.name, id)
	}
	return m, nil
}

func isNil(value any) bool {
	if value == nil {
		return true
	}
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}
