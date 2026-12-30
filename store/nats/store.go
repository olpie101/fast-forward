//go:generate go-options -new=false -output=store_options.go -option=StoreOption -prefix=With -imports=github.com/olpie101/fast-forward/kv,go.uber.org/zap,time Store

package nats

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/modernice/goes/codec"
	"github.com/modernice/goes/event"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/olpie101/fast-forward/kv"
	"go.uber.org/zap"
)

// Error
var (
	ErrLeaseLocked                   = errors.New("lease is currently locked")
	ErrValidationVersionMismatch     = errors.New("validation version mismatch")
	ErrNonContiguousAggregateVersion = errors.New("non-contiguous aggregate version batch")
)

type Store struct {
	js                  jetstream.JetStream `options:"-"`
	enc                 codec.Encoding      `options:"-"`
	logger              *zap.SugaredLogger
	streamMapperMu      sync.RWMutex        `options:"-"`
	aggStreamMapper     map[string]string   `options:"-"`
	evtStreamMapper     map[string][]string `options:"-"`
	streamSubjectMu     sync.RWMutex        `options:"-"`
	streamSubjectMapper map[string]string   `options:"-"`
	retryCount          uint
	pullExpiry          time.Duration
	writeLeaseKV        kv.KeyValuer[*kv.NilValue]
	versionKV           kv.KeyValuer[*kv.UInt64Value]
	// queryAttempt and afterFn are package-internal test seams for the outer
	// (materialized-path) retry loop in Query. The options:"-" tag keeps
	// go-options from generating With* options for them; both default to the
	// real behavior (s.query and time.After) in New.
	queryAttempt func(ctx context.Context, q event.Query, subjects []string) (<-chan event.Event, <-chan error, error) `options:"-"`
	afterFn      func(time.Duration) <-chan time.Time                                                                  `options:"-"`
}

type versionInfo struct {
	current      uint64
	next         uint64
	rev          uint64
	finalVersion uint64
	leaseRev     uint64
}

func defaultStoreOptions() []StoreOption {
	return []StoreOption{
		WithLogger(zap.NewNop().Sugar()),
		WithRetryCount(3),
		WithPullExpiry(time.Second),
	}
}

func New(nc *nats.Conn, enc codec.Encoding, opts ...StoreOption) (*Store, error) {
	options := defaultStoreOptions()
	options = append(options, opts...)
	if err := checkServerVersion(nc.ConnectedServerVersion()); err != nil {
		return nil, fmt.Errorf("store: %w", err)
	}

	js, err := jetstream.New(nc)
	if err != nil {
		return nil, err
	}

	s := &Store{
		js:                  js,
		enc:                 enc,
		aggStreamMapper:     map[string]string{},
		evtStreamMapper:     map[string][]string{},
		streamSubjectMapper: map[string]string{},
	}
	s.queryAttempt = s.query
	s.afterFn = time.After

	err = applyStoreOptions(s, options...)
	if err != nil {
		return nil, err
	}

	err = validateStore(s)
	if err != nil {
		return nil, fmt.Errorf("store init: %w", err)
	}

	return s, nil
}

// Insert inserts events into the store. A publish error may leave a prefix of
// the batch persisted. Read the current history before retrying a failed write.
// Once every event is stored Insert succeeds, even if it can't release its leases
// or update the cached version; it logs that instead.
func (s *Store) Insert(ctx context.Context, evts ...event.Event) (err error) {
	// Validate within-batch aggregate-version contiguity before acquiring any
	// lease or version state, so a rejected batch leaves no side effects.
	if err := validateBatchVersionContiguity(evts); err != nil {
		return err
	}

	leases, err := s.obtainLeases(ctx, evts)
	if err != nil {
		return err
	}
	committed := false
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		releaseErr := s.releaseLeases(cleanupCtx, leases, committed)
		if releaseErr == nil {
			return
		}
		if committed {
			// The events are stored, so an error could make the caller write them
			// again. The next insert reads the version from the stream, and a
			// lease that is left behind expires.
			s.logger.Errorw("events inserted, but cleanup failed", "err", releaseErr)
			return
		}
		err = errors.Join(err, releaseErr)
	}()

	msgs, err := s.genPublishMsgs(evts, leases)
	if err != nil {
		return err
	}
	if len(evts) > 0 {
		s.logger.Debugw("inserting events", "count", len(evts))
	}
	for _, m := range msgs {
		opts := []jetstream.PublishOpt{
			jetstream.WithExpectLastSequencePerSubject(0),
		}

		_, err = s.js.PublishMsg(
			ctx,
			m,
			opts...,
		)

		if err != nil {
			return fmt.Errorf("publish %q: %w", m.Subject, err)
		}
	}
	committed = true
	if len(evts) > 0 {
		s.logger.Debug("inserted events")
	}
	return nil
}

// Find fetches the given event from the store.
func (s *Store) Find(_ context.Context, _ uuid.UUID) (event.Event, error) {
	panic("not implemented") // TODO: Implement
}

// Query queries the store for events and returns two channels – one for the
// returned events and one for any asynchronous errors that occur during the
// query.
func (s *Store) Query(ctx context.Context, q event.Query) (<-chan event.Event, <-chan error, error) {
	s.logger.Debugw("query",
		"ids", q.AggregateIDs(),
		"names", q.AggregateNames(),
		"aggregates", len(q.Aggregates()),
		"event_name", q.Names(),
		"version min", q.AggregateVersions().Min(),
		"version max", q.AggregateVersions().Max(),
	)

	subjects, err := s.buildQuery(q)
	if err != nil {
		return nil, nil, err
	}

	var evts <-chan event.Event = nil
	var errs <-chan error = nil

	// This loop owns ErrNoHeartbeat retry for the MATERIALIZED query path only.
	// The streaming fast path (canStreamReplay) returns a nil synchronous error
	// by design and self-retries inside streamReplay, so it is intentionally
	// invisible to this loop and is never retried here. See the streaming return
	// site and streamReplay in query.go for the streaming-path retry ownership.
	for i := 0; i < int(s.retryCount); i++ {
		evts, errs, err = s.queryAttempt(ctx, q, subjects)
		if err != nil {
			// retry if possible
			if errors.Is(err, jetstream.ErrNoHeartbeat) && i < int(s.retryCount)-1 {
				s.logger.Errorw("error consuming messages retrying...", "count", i+1)
				backoff := time.Duration(2 * math.Pow(2, float64(i)))
				<-s.afterFn(backoff * time.Second)
				continue
			} else {
				s.logger.Errorw("error executing query", "err", err)
				return nil, nil, err
			}
		}
		break
	}

	return evts, errs, nil
}

// Delete deletes events from the store.
func (s *Store) Delete(_ context.Context, _ ...event.Event) error {
	panic("not implemented") // TODO: Implement
}

func subjectFunc(aggregateName string, id uuid.UUID, version int, eventName string) (string, error) {
	eventName = normaliseEventName(eventName)

	return fmt.Sprintf("es.%s.%s.%d.%s", aggregateName, id.String(), version, eventName), nil
}

func normaliseEventName(name string) string {
	return strings.ReplaceAll(name, ".", "_")
}

// ErrUnsupportedServerVersion is returned by New when the connected NATS
// server is older than 2.10 or its version string cannot be parsed.
var ErrUnsupportedServerVersion = errors.New("unsupported nats server version")

func checkServerVersion(version string) error {
	parts := strings.Split(version, ".")
	if len(parts) < 2 {
		return fmt.Errorf("%w: %q", ErrUnsupportedServerVersion, version)
	}

	major, err := strconv.Atoi(parts[0])
	if err != nil {
		return fmt.Errorf("%w: %q: parsing major: %w", ErrUnsupportedServerVersion, version, err)
	}
	minor, err := strconv.Atoi(parts[1])
	if err != nil {
		return fmt.Errorf("%w: %q: parsing minor: %w", ErrUnsupportedServerVersion, version, err)
	}

	if major < 2 || (major == 2 && minor < 10) {
		return fmt.Errorf("%w: %q: requires >= 2.10", ErrUnsupportedServerVersion, version)
	}

	return nil
}

// validateBatchVersionContiguity enforces that, within a single Insert batch,
// each aggregate's events are contiguous and strictly ascending by version. It
// tracks the last-seen version per aggregate within THIS batch only; the
// SortAggregateVersion/Asc query fast path relies on same-aggregate events being
// published in contiguous, ascending order. Cross-call monotonicity is enforced
// separately by the lease/version path in genPublishMsgs. Interleaved
// multi-aggregate batches (e.g. A1,B1,A2,B2) remain valid. It is pure (no I/O,
// no state mutation) so callers can reject a batch before any side effect.
func validateBatchVersionContiguity(evts []event.Event) error {
	batchVersions := make(map[string]int, len(evts))
	for _, evt := range evts {
		u, name, version := evt.Aggregate()
		lKey := writeLeaseKey(name, u)
		if prev, seen := batchVersions[lKey]; seen && version != prev+1 {
			return fmt.Errorf("%w: aggregate %q expected version %d, got %d", ErrNonContiguousAggregateVersion, lKey, prev+1, version)
		}
		batchVersions[lKey] = version
	}
	return nil
}

func (s *Store) genPublishMsgs(evts []event.Event, leases map[string]versionInfo) ([]*nats.Msg, error) {
	out := make([]*nats.Msg, 0, len(evts))
	processed := make(map[string]struct{}, len(leases))
	for _, evt := range evts {
		u, name, version := evt.Aggregate()

		lKey := writeLeaseKey(name, u)
		if _, ok := processed[lKey]; !ok {
			if lease := leases[lKey]; lease.next-1 != lease.current {
				return nil, ErrValidationVersionMismatch
			}
			processed[lKey] = struct{}{}
		}

		b, err := s.enc.Marshal(evt.Data())
		if err != nil {
			return nil, err
		}
		header := genNatsHeader(evt)

		sub, err := subjectFunc(name, u, version, evt.Name())
		if err != nil {
			return nil, err
		}

		msg := &nats.Msg{
			Subject: sub,
			Header:  header,
			Data:    b,
		}
		out = append(out, msg)
	}
	return out, nil
}

func (s *Store) obtainLeases(ctx context.Context, evts []event.Event) (obtained map[string]versionInfo, err error) {
	found := make(map[string]versionInfo)
	for _, evt := range evts {
		id, name, ver := evt.Aggregate()

		key := writeLeaseKey(name, id)
		if vi, ok := found[key]; ok {
			// Update final version
			_, _, ver := evt.Aggregate()
			vi.finalVersion = uint64(ver)
			found[key] = vi
			continue
		}

		found[key] = versionInfo{
			next:         uint64(ver),
			finalVersion: uint64(ver),
		}
	}

	// Keep the acquired map available to cleanup even when returning nil.
	acquired := make(map[string]versionInfo, len(found))
	defer func() {
		if err == nil {
			return
		}
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		if releaseErr := s.releaseLeases(cleanupCtx, acquired, false); releaseErr != nil {
			err = errors.Join(err, releaseErr)
		}
	}()

	for k, v := range found {
		leaseRev, err := s.writeLeaseKV.Create(ctx, k, &kv.NilValue{})
		if err != nil {
			natsErr := &nats.APIError{}
			if ok := errors.As(err, &natsErr); ok && natsErr.ErrorCode == nats.JSErrCodeStreamWrongLastSequence {
				return nil, ErrLeaseLocked
			}
			return nil, err
		}
		v.leaseRev = leaseRev
		acquired[k] = v
		ver, rev, err := s.getOrCreateCurrentVersion(ctx, k)
		if err != nil {
			return nil, err
		}
		v.current = ver
		if ver == 0 {
			v.current = v.next - 1
		}
		v.rev = rev
		acquired[k] = v
	}

	return acquired, nil
}

func (s *Store) releaseLeases(ctx context.Context, leases map[string]versionInfo, updateVersion bool) error {
	var cleanupErr error
	for k, v := range leases {
		if updateVersion {
			if _, err := s.versionKV.Update(ctx, k, &kv.UInt64Value{Value: v.finalVersion}, v.rev); err != nil {
				cleanupErr = errors.Join(cleanupErr, fmt.Errorf("unable to update aggregate version for %s: %w", k, err))
			}
		}
		if err := s.writeLeaseKV.Delete(ctx, k, nats.LastRevision(v.leaseRev)); err != nil {
			cleanupErr = errors.Join(cleanupErr, fmt.Errorf("release write lease for %s: %w", k, err))
		}
	}
	return cleanupErr
}

func (s *Store) getOrCreateCurrentVersion(ctx context.Context, key string) (uint64, uint64, error) {
	v, rev, err := s.versionKV.Get(ctx, key)
	notFound := errors.Is(err, nats.ErrKeyNotFound)
	if err != nil && !notFound {
		return 0, 0, err
	}
	// Always check the stream while holding the event write lease. A crash,
	// failed publish, or failed update can leave an existing cache entry stale.
	stored, err := s.reconcileVersionFromStream(ctx, key)
	if err != nil {
		return 0, 0, err
	}
	if notFound {
		rev, err = s.versionKV.Create(ctx, key, &kv.UInt64Value{Value: stored})
		if err != nil {
			return 0, 0, err
		}
		return stored, rev, nil
	}
	// Retention can remove previously published events. Never move behind
	// the last version recorded in KV just because the stream was pruned.
	return max(stored, v.Value), rev, nil
}

// reconcileVersionFromStream derives the latest committed aggregate version for
// a write-lease key from the event stream. A missing last message yields zero;
// all other errors propagate rather than trusting a potentially stale KV entry.
func (s *Store) reconcileVersionFromStream(ctx context.Context, key string) (uint64, error) {
	name, id, ok := strings.Cut(key, ".")
	if !ok {
		return 0, fmt.Errorf("reconcile version: invalid write lease key %q", key)
	}

	streamName, err := s.streamNameForAggregate(ctx, name)
	if err != nil {
		return 0, fmt.Errorf("reconcile version: resolve stream: %w", err)
	}

	stream, err := s.js.Stream(ctx, streamName)
	if err != nil {
		return 0, fmt.Errorf("reconcile version: get stream: %w", err)
	}

	subject := fmt.Sprintf("es.%s.%s.>", name, id)
	msg, err := stream.GetLastMsgForSubject(ctx, subject)
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("reconcile version: get last msg: %w", err)
	}

	version, _, err := rawStreamMsgValues(msg)
	if err != nil {
		return 0, fmt.Errorf("reconcile version: parse msg: %w", err)
	}
	return uint64(version), nil
}

func validateStore(s *Store) error {
	if s.js == nil {
		return errors.New("jetstream cannot be nil")
	}

	if s.enc == nil {
		return errors.New("encoding cannot be nil")
	}

	if s.writeLeaseKV == nil {
		return errors.New("write lease kv cannot be nil")
	}

	if s.versionKV == nil {
		return errors.New("aggregate version kv cannot be nil")
	}
	return nil
}

func writeLeaseKey(aggregateName string, id uuid.UUID) string {
	return fmt.Sprintf("%s.%s", aggregateName, id)
}
