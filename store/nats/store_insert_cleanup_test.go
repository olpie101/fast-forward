package nats

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"github.com/olpie101/fast-forward/kv"
)

// lostLeaseKV loses each lease just before it is released, as if it had expired.
type lostLeaseKV struct {
	kv.KeyValuer[*kv.NilValue]
}

func (l lostLeaseKV) Delete(ctx context.Context, key string, opts ...nats.DeleteOpt) error {
	if err := l.KeyValuer.Delete(ctx, key); err != nil {
		return err
	}
	return l.KeyValuer.Delete(ctx, key, opts...)
}

var errVersionUpdate = errors.New("version update failed")

type failingUpdateKV struct {
	kv.KeyValuer[*kv.UInt64Value]
}

func (failingUpdateKV) Update(context.Context, string, *kv.UInt64Value, uint64) (uint64, error) {
	return 0, errVersionUpdate
}

func TestInsertSucceedsWhenCleanupFailsAfterPublish(t *testing.T) {
	tests := map[string]struct {
		breakCleanup func(*Store)
		wantLog      string
	}{
		"lease lost": {
			func(s *Store) { s.writeLeaseKV = lostLeaseKV{s.writeLeaseKV} },
			"release write lease",
		},
		"version not updated": {
			func(s *Store) { s.versionKV = failingUpdateKV{s.versionKV} },
			errVersionUpdate.Error(),
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, "order")
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			t.Cleanup(cancel)
			core, logs := observer.New(zap.ErrorLevel)
			h.store.logger = zap.New(core).Sugar()
			leaseKV, versionKV := h.store.writeLeaseKV, h.store.versionKV
			tt.breakCleanup(h.store)

			id := uuid.New()
			if err := h.store.Insert(ctx, newOrderEvent(t, id, "order.created", 1)); err != nil {
				t.Fatalf("Insert() error = %v, want nil because the event is stored", err)
			}
			entries := logs.FilterMessage("events inserted, but cleanup failed").All()
			if len(entries) != 1 {
				t.Fatalf("cleanup log entries = %d, want 1", len(entries))
			}
			if got, _ := entries[0].ContextMap()["err"].(string); !strings.Contains(got, tt.wantLog) {
				t.Errorf("logged err = %q, want substring %q", got, tt.wantLog)
			}

			// The failed cleanup doesn't get in the way of the next write, and that
			// write still sees the stored event.
			h.store.writeLeaseKV, h.store.versionKV = leaseKV, versionKV
			if err := h.store.Insert(ctx, newOrderEvent(t, id, "order.changed", 1)); !errors.Is(err, ErrValidationVersionMismatch) {
				t.Errorf("Insert() of a stored version: error = %v, want %v", err, ErrValidationVersionMismatch)
			}
			if err := h.store.Insert(ctx, newOrderEvent(t, id, "order.changed", 2)); err != nil {
				t.Errorf("Insert() of the next version: error = %v", err)
			}
		})
	}
}
