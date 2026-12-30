package modelrepo_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/modernice/goes/aggregate"
	"github.com/modernice/goes/codec"
	"github.com/modernice/goes/event"
	"github.com/modernice/goes/persistence/model"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/olpie101/fast-forward/kv"
	"github.com/olpie101/fast-forward/modelrepo"
	natsstore "github.com/olpie101/fast-forward/store/nats"
)

const (
	aggregateName = "document"
	renamedEvent  = "renamed"
)

type document struct {
	*aggregate.Base
	title string
}

type renamed struct{ Title string }
type deleted struct{}

func (deleted) SoftDelete() bool { return true }

func newDocument(id uuid.UUID) *document {
	d := &document{Base: aggregate.New(aggregateName, id)}
	event.ApplyWith(d, func(e event.Of[renamed]) { d.title = e.Data().Title }, renamedEvent)
	return d
}

func (d *document) rename(title string) {
	aggregate.Next(d, renamedEvent, renamed{Title: title})
}

func openStore(t *testing.T, ctx context.Context) (*natsstore.Store, jetstream.KeyValue) {
	t.Helper()
	return openStoreWithMessageLimit(t, ctx, 0)
}

func openStoreWithMessageLimit(t *testing.T, ctx context.Context, maxMsgSize int32, versionFaults ...*versionKVFaults) (*natsstore.Store, jetstream.KeyValue) {
	t.Helper()
	s, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	go s.Start()
	t.Cleanup(func() { s.Shutdown(); s.WaitForShutdown() })
	if !s.ReadyForConnections(5 * time.Second) {
		t.Fatal("NATS did not start")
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
	_, err = js.CreateStream(ctx, jetstream.StreamConfig{
		Name: "documents", Subjects: []string{"es.document.>"}, Storage: jetstream.MemoryStorage, MaxMsgSize: maxMsgSize,
	})
	if err != nil {
		t.Fatal(err)
	}
	leases, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket: "modelrepo_leases", TTL: 5 * time.Second, Storage: jetstream.MemoryStorage,
	})
	if err != nil {
		t.Fatal(err)
	}
	legacyJS, err := nc.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	bucket := func(name string, ttl time.Duration) nats.KeyValue {
		t.Helper()
		b, err := legacyJS.CreateKeyValue(&nats.KeyValueConfig{Bucket: name, TTL: ttl, Storage: nats.MemoryStorage})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	enc := codec.New()
	codec.Register[renamed](enc, renamedEvent)
	codec.Register[deleted](enc, "deleted")
	versions := kv.New[*kv.UInt64Value](bucket("aggregate_versions", 0))
	if len(versionFaults) != 0 {
		versionFaults[0].KeyValuer = versions
		versions = versionFaults[0]
	}
	store, err := natsstore.New(nc, enc,
		natsstore.WithWriteLeaseKV(kv.New[*kv.NilValue](bucket("event_write_leases", 5*time.Second))),
		natsstore.WithVersionKV(versions),
	)
	if err != nil {
		t.Fatal(err)
	}
	return store, leases
}

func TestSavePersistsEventsAndRejectsStaleState(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	store, leases := openStore(t, ctx)
	repo, err := modelrepo.New(store, leases, newDocument)
	if err != nil {
		t.Fatal(err)
	}
	id := uuid.New()
	current := newDocument(id)
	current.rename("first")
	if err := repo.Save(ctx, current); err != nil {
		t.Fatalf("save new document: %v", err)
	}
	if current.Version != 1 || len(current.AggregateChanges()) != 0 {
		t.Fatalf("successful save did not commit: version=%d, pending=%d", current.Version, len(current.AggregateChanges()))
	}
	stale, err := repo.Fetch(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	current.rename("second")
	if err := repo.Save(ctx, current); err != nil {
		t.Fatalf("save latest version: %v", err)
	}
	stale.rename("stale")
	if err := repo.Save(ctx, stale); !errors.Is(err, modelrepo.ErrVersionConflict) {
		t.Fatalf("save stale document: got %v, want ErrVersionConflict", err)
	}
	if stale.Version != 1 || len(stale.AggregateChanges()) != 1 {
		t.Fatalf("conflict changed caller state: version=%d, pending=%d", stale.Version, len(stale.AggregateChanges()))
	}
	got, err := repo.Fetch(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if got.title != "second" || got.Version != 2 {
		t.Fatalf("stored document: got title=%q version=%d, want second at version 2", got.title, got.Version)
	}
}

type versionKVFaults struct {
	kv.KeyValuer[*kv.UInt64Value]
	updateErr error
	deleteErr error
}

func (k *versionKVFaults) Update(ctx context.Context, key string, value *kv.UInt64Value, revision uint64) (uint64, error) {
	if k.updateErr != nil {
		return 0, k.updateErr
	}
	return k.KeyValuer.Update(ctx, key, value, revision)
}

func (k *versionKVFaults) Delete(ctx context.Context, key string, opts ...nats.DeleteOpt) error {
	if k.deleteErr != nil {
		return k.deleteErr
	}
	return k.KeyValuer.Delete(ctx, key, opts...)
}

func TestSaveRecoversFromPartiallyPublishedBatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	// Even if metadata deletion is unavailable, a stale baseline must not
	// make the accepted prefix block future writes.
	faults := &versionKVFaults{deleteErr: errors.New("version KV delete unavailable")}
	store, leases := openStoreWithMessageLimit(t, ctx, 1024, faults)
	repo, err := modelrepo.New(store, leases, newDocument)
	if err != nil {
		t.Fatal(err)
	}
	d := newDocument(uuid.New())
	d.rename("original")
	if err := repo.Save(ctx, d); err != nil {
		t.Fatal(err)
	}
	d.rename("accepted prefix")
	d.rename(strings.Repeat("x", 2048))
	if err := repo.Save(ctx, d); !errors.Is(err, modelrepo.ErrInsertOutcomeUnknown) {
		t.Fatalf("Save with oversized second event: got %v, want ErrInsertOutcomeUnknown", err)
	}
	if d.Version != 1 || len(d.AggregateChanges()) != 2 {
		t.Fatalf("failed insert changed caller state: version=%d, pending=%d", d.Version, len(d.AggregateChanges()))
	}
	latest, err := repo.Fetch(ctx, d.ID)
	if err != nil || latest.Version != 2 || latest.title != "accepted prefix" {
		t.Fatalf("expected v2 from stored prefix, got %v, %v", latest, err)
	}
	latest.rename("recovered")
	if err := repo.Save(ctx, latest); err != nil {
		t.Fatalf("save after reloading the stored prefix: %v", err)
	}
	got, err := repo.Fetch(ctx, d.ID)
	if err != nil || got.Version != 3 || got.title != "recovered" {
		t.Fatalf("expected recovered v3, got %v, %v", got, err)
	}
}

func TestSaveSucceedsDespiteFailedVersionUpdate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	faults := &versionKVFaults{}
	store, leases := openStoreWithMessageLimit(t, ctx, 0, faults)
	repo, err := modelrepo.New(store, leases, newDocument)
	if err != nil {
		t.Fatal(err)
	}
	d := newDocument(uuid.New())
	d.rename("original")
	if err := repo.Save(ctx, d); err != nil {
		t.Fatal(err)
	}
	faults.updateErr = errors.New("version KV update unavailable")
	d.rename("accepted, metadata failed")
	if err := repo.Save(ctx, d); err != nil {
		t.Fatalf("Save when only the metadata update fails: got %v, want nil", err)
	}
	if d.Version != 2 || len(d.AggregateChanges()) != 0 {
		t.Fatalf("stored insert not committed: version=%d, pending=%d", d.Version, len(d.AggregateChanges()))
	}
	faults.updateErr = nil
	latest, err := repo.Fetch(ctx, d.ID)
	if err != nil || latest.Version != 2 || latest.title != "accepted, metadata failed" {
		t.Fatalf("expected v2 from stored history, got %v, %v", latest, err)
	}
	latest.rename("recovered")
	if err := repo.Save(ctx, latest); err != nil {
		t.Fatalf("save after metadata update failure: %v", err)
	}
	got, err := repo.Fetch(ctx, d.ID)
	if err != nil || got.Version != 3 || got.title != "recovered" {
		t.Fatalf("expected recovered v3, got %v, %v", got, err)
	}
}

func TestUseRenewsAndExcludesBothWritePaths(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	store, leases := openStore(t, ctx)
	writer, err := modelrepo.New(store, leases, newDocument)
	if err != nil {
		t.Fatal(err)
	}
	other, err := modelrepo.New(store, leases, newDocument)
	if err != nil {
		t.Fatal(err)
	}
	id := uuid.New()
	d := newDocument(id)
	d.rename("initial")
	if err := writer.Save(ctx, d); err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- writer.Use(ctx, id, func(d *document) error {
			close(entered)
			select {
			case <-release:
				d.rename("updated")
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	t.Cleanup(func() { cancel() })
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("Use returned before calling callback: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// Wait past the stream's configured five-second TTL. Only renewal keeps
	// both competing entry points locked.
	select {
	case <-time.After(5500 * time.Millisecond):
	case err := <-done:
		t.Fatalf("Use returned before its callback was released: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := other.Use(ctx, id, func(*document) error {
		t.Fatal("contending Use ran its callback")
		return nil
	}); !errors.Is(err, modelrepo.ErrLeaseLocked) {
		t.Fatalf("contending Use: got %v, want ErrLeaseLocked", err)
	}
	d.rename("competing")
	if err := other.Save(ctx, d); !errors.Is(err, modelrepo.ErrLeaseLocked) {
		t.Fatalf("contending Save: got %v, want ErrLeaseLocked", err)
	}
	independent := newDocument(uuid.New())
	independent.rename("independent")
	if err := other.Save(ctx, independent); err != nil {
		t.Fatalf("different aggregate should be writable: %v", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := other.Use(ctx, id, func(d *document) error {
		if d.title != "updated" || d.Version != 2 {
			t.Fatalf("expected updated state; got title=%q version=%d", d.title, d.Version)
		}
		return nil
	}); err != nil {
		t.Fatalf("next Use could not acquire released lease: %v", err)
	}
}

func TestCreateIfNotFoundDefaultsAndOverrides(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	store, leases := openStore(t, ctx)
	callbackErr := errors.New("rename rejected")
	for _, tc := range []struct {
		name      string
		options   []modelrepo.Option
		override  func(context.Context) context.Context
		wantFetch bool
		wantUse   bool
	}{
		{name: "disabled by default"},
		{name: "fetch only", options: []modelrepo.Option{modelrepo.WithCreateIfNotFoundOnFetch()}, wantFetch: true},
		{name: "use only", options: []modelrepo.Option{modelrepo.WithCreateIfNotFoundOnUse()}, wantUse: true},
		{name: "override on", override: modelrepo.WithCreateIfNotFound, wantFetch: true, wantUse: true},
		{name: "override off", options: []modelrepo.Option{
			modelrepo.WithCreateIfNotFoundOnFetch(), modelrepo.WithCreateIfNotFoundOnUse(),
		}, override: modelrepo.WithoutCreateIfNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo, err := modelrepo.New(store, leases, newDocument, tc.options...)
			if err != nil {
				t.Fatal(err)
			}
			id := uuid.New()
			opCtx := ctx
			if tc.override != nil {
				opCtx = tc.override(ctx)
			}
			d, err := repo.Fetch(opCtx, id)
			if tc.wantFetch {
				if err != nil || d == nil || d.Version != 0 || d.ID != id {
					t.Fatalf("Fetch did not produce an empty document: %v, %v", d, err)
				}
			} else if !errors.Is(err, model.ErrNotFound) {
				t.Fatalf("Fetch: got %v, want ErrNotFound", err)
			}
			strict := modelrepo.WithoutCreateIfNotFound(ctx)
			if _, err := repo.Fetch(strict, id); !errors.Is(err, model.ErrNotFound) {
				t.Fatalf("Fetch should not persist: %v", err)
			}
			err = repo.Use(opCtx, id, func(d *document) error {
				d.rename("rejected")
				return callbackErr
			})
			wantErr := model.ErrNotFound
			if tc.wantUse {
				wantErr = callbackErr
			}
			if !errors.Is(err, wantErr) {
				t.Fatalf("Use: got %v, want %v", err, wantErr)
			}
			if _, err := repo.Fetch(strict, id); !errors.Is(err, model.ErrNotFound) {
				t.Fatalf("failed Use should not persist: %v", err)
			}
			if !tc.wantUse {
				return
			}
			if err := repo.Use(opCtx, id, func(d *document) error {
				d.rename("created")
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			d, err = repo.Fetch(strict, id)
			if err != nil || d.title != "created" || d.Version != 1 {
				t.Fatalf("successful Use did not persist: %v, %v", d, err)
			}
		})
	}
}

func TestHistoricalAndBatchReadsIgnoreCreateOptions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	store, leases := openStore(t, ctx)
	repo, err := modelrepo.New(store, leases, newDocument, modelrepo.WithCreateIfNotFoundOnFetch())
	if err != nil {
		t.Fatal(err)
	}
	d := newDocument(uuid.New())
	d.rename("first")
	d.rename("latest")
	if err := repo.Save(ctx, d); err != nil {
		t.Fatal(err)
	}
	removed := newDocument(uuid.New())
	removed.rename("before deletion")
	aggregate.Next(removed, "deleted", deleted{})
	if err := repo.Save(ctx, removed); err != nil {
		t.Fatal(err)
	}
	ctx = modelrepo.WithCreateIfNotFound(ctx)
	missing := uuid.New()
	for _, tc := range []struct {
		id      uuid.UUID
		version int
		title   string
		wantErr error
	}{
		{id: d.ID, version: 0, title: "latest"},
		{id: d.ID, version: 1, title: "first"},
		{id: d.ID, version: 3, wantErr: modelrepo.ErrVersionNotFound},
		{id: missing, version: 0, wantErr: model.ErrNotFound},
		{id: missing, version: 1, wantErr: model.ErrNotFound},
		{id: removed.ID, version: 0, wantErr: modelrepo.ErrAggregateDeleted},
		{id: removed.ID, version: 1, title: "before deletion"},
	} {
		got, err := repo.FetchVersion(ctx, tc.id, tc.version)
		if tc.wantErr != nil {
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("FetchVersion(%s, %d): got %v, want %v", tc.id, tc.version, err, tc.wantErr)
			}
		} else if err != nil || got.title != tc.title {
			t.Fatalf("FetchVersion(%s, %d): got %v, %v; want %q", tc.id, tc.version, got, err, tc.title)
		}
	}
	got, err := repo.FetchMany(ctx, []uuid.UUID{removed.ID, missing, d.ID, d.ID})
	if err != nil || len(got) != 1 || got[0].ID != d.ID || got[0].title != "latest" {
		t.Fatalf("FetchMany: got %v, %v; want only the live document", got, err)
	}
	if err := repo.Use(ctx, removed.ID, func(*document) error {
		t.Fatal("create option allowed Use on a deleted aggregate")
		return nil
	}); !errors.Is(err, modelrepo.ErrAggregateDeleted) {
		t.Fatalf("Use on deleted document: %v", err)
	}
}

// afterQueryStore injects a transport-side lease replacement immediately
// after a fetch starts, without depending on the heartbeat clock.
type afterQueryStore struct {
	event.Store
	afterQuery func(context.Context) error
}

func (s afterQueryStore) Query(ctx context.Context, q event.Query) (<-chan event.Event, <-chan error, error) {
	if err := s.afterQuery(ctx); err != nil {
		return nil, nil, err
	}
	return s.Store.Query(ctx, q)
}

func replaceLease(ctx context.Context, leases jetstream.KeyValue) (string, uint64, error) {
	keys, err := leases.ListKeys(ctx)
	if err != nil {
		return "", 0, err
	}
	defer keys.Stop()
	key, ok := <-keys.Keys()
	if !ok {
		return "", 0, errors.New("no lease to replace")
	}
	if err := leases.Delete(ctx, key); err != nil {
		return "", 0, err
	}
	revision, err := leases.Create(ctx, key, []byte("successor"))
	return key, revision, err
}

func TestUseDoesNotStartCallbackAfterLosingLeaseDuringFetch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	store, leases := openStore(t, ctx)
	var key string
	var revision uint64
	intercepted := afterQueryStore{Store: store, afterQuery: func(ctx context.Context) error {
		var err error
		key, revision, err = replaceLease(ctx, leases)
		return err
	}}
	repo, err := modelrepo.New(intercepted, leases, newDocument, modelrepo.WithCreateIfNotFoundOnUse())
	if err != nil {
		t.Fatal(err)
	}
	called := false
	err = repo.Use(ctx, uuid.New(), func(d *document) error {
		called = true
		d.rename("must not persist")
		return nil
	})
	if called || !errors.Is(err, modelrepo.ErrLeaseLost) {
		t.Fatalf("Use after lease replacement: callback=%v, error=%v", called, err)
	}
	entry, err := leases.Get(ctx, key)
	if err != nil || entry.Revision() != revision {
		t.Fatalf("old owner removed or replaced the successor's lease: %v, %v", entry, err)
	}
}

func TestUseDoesNotPersistAfterLeaseLossOrCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	for _, tc := range []struct {
		name string
		want error
	}{
		{name: "lease replaced", want: modelrepo.ErrLeaseLost},
		{name: "caller canceled", want: context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, leases := openStore(t, ctx)
			repo, err := modelrepo.New(store, leases, newDocument, modelrepo.WithCreateIfNotFoundOnUse())
			if err != nil {
				t.Fatal(err)
			}
			id := uuid.New()
			opCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			var key string
			var revision uint64
			err = repo.Use(opCtx, id, func(d *document) error {
				if tc.want == context.Canceled {
					cancel()
				} else {
					var err error
					key, revision, err = replaceLease(ctx, leases)
					if err != nil {
						return err
					}
				}
				d.rename("must not persist")
				return nil
			})
			if !errors.Is(err, tc.want) {
				t.Fatalf("Use: got %v, want %v", err, tc.want)
			}
			if _, err := repo.Fetch(ctx, id); !errors.Is(err, model.ErrNotFound) {
				t.Fatalf("Use wrote after interruption: %v", err)
			}
			if key != "" {
				entry, err := leases.Get(ctx, key)
				if err != nil || entry.Revision() != revision {
					t.Fatalf("old owner removed or replaced the successor's lease: %v, %v", entry, err)
				}
			} else if err := repo.Use(ctx, id, func(*document) error { return nil }); err != nil {
				t.Fatalf("canceled Use did not release its lease: %v", err)
			}
		})
	}
}
