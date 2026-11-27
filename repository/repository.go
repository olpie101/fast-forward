// Package repository provides lease-coordinated event-sourced model repositories.
package repository

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/modernice/goes/aggregate"
	goesrepo "github.com/modernice/goes/aggregate/repository"
	"github.com/modernice/goes/event"
	"github.com/modernice/goes/persistence/model"
	"github.com/nats-io/nats.go/jetstream"
)

var (
	ErrLeaseLost               = errors.New("aggregate lease ownership lost")
	ErrDirectSaveUnsupported   = errors.New("direct Save is unsupported; mutate through Use")
	ErrDirectDeleteUnsupported = errors.New("direct Delete is unsupported; emit soft-delete events through Use")
)

// LeaseTTL is the required bucket TTL. Provision a separate bucket from the
// event store's insertion leases, shared by all writers of the same aggregates.
const LeaseTTL = 5 * time.Second

type options struct{ createOnUse bool }

// Option configures a model repository.
type Option func(*options)

// WithCreateIfNotFoundOnUse permits Use to initialize a missing aggregate.
// It never recreates aggregates marked as soft-deleted by domain events.
func WithCreateIfNotFoundOnUse() Option { return func(o *options) { o.createOnUse = true } }

// Repository implements model.Repository for a single aggregate type. Direct
// Save and Delete are deliberately unsupported. Each fetch uses a fresh instance.
type Repository[M aggregate.TypedAggregate] struct {
	repo    *goesrepo.TypedRepository[M]
	leases  jetstream.KeyValue
	name    string
	options options
}

// New uses an existing memory-backed KV bucket with a five-second TTL. Bucket
// provisioning and replica count are deployment responsibilities.
func New[M aggregate.TypedAggregate](ctx context.Context, store event.Store, factory func(uuid.UUID) M, leases jetstream.KeyValue, opts ...Option) (*Repository[M], error) {
	if store == nil || factory == nil || leases == nil {
		return nil, errors.New("repository: store, factory and lease bucket are required")
	}
	status, err := leases.Status(ctx)
	if err != nil {
		return nil, fmt.Errorf("repository: inspect lease bucket: %w", err)
	}
	if status.TTL() != LeaseTTL {
		return nil, fmt.Errorf("repository: lease bucket TTL must be %s", LeaseTTL)
	}
	bucketStatus, ok := status.(*jetstream.KeyValueBucketStatus)
	if !ok || bucketStatus.StreamInfo().Config.Storage != jetstream.MemoryStorage {
		return nil, errors.New("repository: lease bucket must use memory storage")
	}
	_, name, _ := factory(uuid.Nil).Aggregate()
	if name == "" {
		return nil, errors.New("repository: aggregate name is required")
	}
	var config options
	for _, opt := range opts {
		if opt == nil {
			return nil, errors.New("repository: nil option")
		}
		opt(&config)
	}
	return &Repository[M]{repo: goesrepo.Typed(goesrepo.New(store), factory), leases: leases, name: name, options: config}, nil
}

// Save always rejects direct persistence; Use owns the write lifecycle.
func (r *Repository[M]) Save(context.Context, M) error { return ErrDirectSaveUnsupported }

// Delete always rejects direct deletion; use domain soft-delete events in Use.
func (r *Repository[M]) Delete(context.Context, M) error { return ErrDirectDeleteUnsupported }

// Use acquires the lease before fetching and never retries fn. The callback
// should only mutate aggregate state, not perform external side effects. Lease
// loss cancels persistence but cannot forcibly interrupt fn. This is cooperative
// coordination, not persistence fencing against paused or partitioned writers.
func (r *Repository[M]) Use(ctx context.Context, id uuid.UUID, fn func(M) error) (err error) {
	if id == uuid.Nil || fn == nil {
		return errors.New("use: non-nil ID and callback are required")
	}
	key := r.name + "." + id.String()
	owner := []byte(uuid.NewString())
	rev, validUntil, err := r.acquire(ctx, key, owner)
	if err != nil {
		return fmt.Errorf("acquire aggregate lease: %w", err)
	}
	opCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	type leaseState struct {
		revision   uint64
		validUntil time.Time
	}
	var state atomic.Pointer[leaseState]
	state.Store(&leaseState{revision: rev, validUntil: validUntil})
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-opCtx.Done():
				return
			case <-ticker.C:
				current := state.Load()
				deadline := current.validUntil
				if !time.Now().Before(deadline) {
					cancel(ErrLeaseLost)
					return
				}
				started := time.Now()
				renewCtx, renewCancel := context.WithTimeout(opCtx, time.Second)
				next, e := r.leases.Update(renewCtx, key, owner, current.revision)
				renewCancel()
				if e != nil {
					cancel(fmt.Errorf("%w: renew: %w", ErrLeaseLost, e))
					return
				}
				if !time.Now().Before(deadline) {
					cancel(ErrLeaseLost)
					return
				}
				state.Store(&leaseState{revision: next, validUntil: started.Add(LeaseTTL - time.Second)})
			}
		}
	}()
	defer func() {
		close(stop)
		<-done
		if cause := context.Cause(opCtx); cause != nil {
			err = errors.Join(err, cause)
		}
		cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cleanupCancel()
		if e := r.leases.Delete(cleanupCtx, key, jetstream.LastRevision(state.Load().revision)); e != nil {
			err = errors.Join(err, fmt.Errorf("release aggregate lease: %w", e))
		}
	}()
	a, err := r.Fetch(opCtx, id)
	if err != nil && !(errors.Is(err, model.ErrNotFound) && r.options.createOnUse) {
		return err
	}
	if cause := context.Cause(opCtx); cause != nil {
		return cause
	}
	if !time.Now().Before(state.Load().validUntil) {
		return ErrLeaseLost
	}
	if err = fn(a); err != nil {
		return fmt.Errorf("aggregate callback: %w", err)
	}
	if cause := context.Cause(opCtx); cause != nil {
		return cause
	}
	deadline := state.Load().validUntil
	if !time.Now().Before(deadline) {
		return ErrLeaseLost
	}
	entry, e := r.leases.Get(opCtx, key)
	if e != nil {
		return fmt.Errorf("%w: check ownership: %w", ErrLeaseLost, e)
	}
	if !time.Now().Before(state.Load().validUntil) {
		return ErrLeaseLost
	}
	if !bytes.Equal(entry.Value(), owner) {
		return ErrLeaseLost
	}
	if cause := context.Cause(opCtx); cause != nil {
		return cause
	}
	if err = r.repo.Save(opCtx, a); err != nil {
		return fmt.Errorf("persist aggregate: %w", err)
	}
	return nil
}

func (r *Repository[M]) acquire(ctx context.Context, key string, owner []byte) (uint64, time.Time, error) {
	for {
		if err := ctx.Err(); err != nil {
			return 0, time.Time{}, err
		}
		started := time.Now()
		attemptCtx, cancel := context.WithTimeout(ctx, time.Second)
		rev, err := r.leases.Create(attemptCtx, key, owner)
		cancel()
		if err == nil {
			return rev, started.Add(LeaseTTL - time.Second), nil
		}
		if !errors.Is(err, jetstream.ErrKeyExists) {
			return 0, time.Time{}, err
		}
		timer := time.NewTimer(time.Duration(10+rand.IntN(21)) * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return 0, time.Time{}, ctx.Err()
		case <-timer.C:
		}
	}
}

// Fetch reads fresh state without taking a write lease.
func (r *Repository[M]) Fetch(ctx context.Context, id uuid.UUID) (M, error) {
	a, err := r.repo.Fetch(ctx, id)
	if err != nil {
		return a, fmt.Errorf("fetch aggregate: %w", err)
	}
	_, _, version := a.Aggregate()
	if version == 0 {
		return a, model.ErrNotFound
	}
	return a, nil
}
