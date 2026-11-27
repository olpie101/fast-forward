# Aggregate model repository

`repository.Repository[M]` implements goes' `model.Repository[M, uuid.UUID]`
for event-sourced aggregates. It acquires a distributed NATS KV lease **before
fetching** in `Use`, holds it through the callback and persistence, and releases
it on return or callback panic. It does not cache aggregate instances.

Direct `Save` and `Delete` return `ErrDirectSaveUnsupported` and
`ErrDirectDeleteUnsupported`. Emit domain soft-delete events within `Use`.

## Construction

Provision a lease bucket separately from the event store's insertion leases:

```go
leases, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
    Bucket:  "aggregate_use_leases",
    Storage: jetstream.MemoryStorage,
    TTL:     repository.LeaseTTL, // five seconds
    Replicas: 3, // choose for your deployment
})
if err != nil {
    return fmt.Errorf("create aggregate leases: %w", err)
}

repo, err := repository.New(ctx, eventStore, ledger.New, leases,
    repository.WithCreateIfNotFoundOnUse(),
)
if err != nil {
    return fmt.Errorf("create ledger repository: %w", err)
}
```

Alternatively bind an already provisioned bucket with `js.KeyValue`. The
constructor validates memory storage and the five-second TTL. All processes
writing the same event-store namespace must share the bucket. Independent event
stores sharing a NATS account should use different bucket names. Lease keys are
`<aggregate-name>.<UUID>`. The factory must return a fresh aggregate with a stable
name and the requested ID; aggregate names must be valid NATS KV key components.

The fixed policy is a five-second TTL and two-second renewal, with one-second
KV request/cleanup budgets. Acquisition retries contention every 10–30ms with
jitter, bounded by the caller's context. Normal release is immediate; TTL only
controls recovery from abandoned leases. Replica count is a deployment choice.

## Behavior

- `Fetch` reads fresh state without a write lease. A version-zero aggregate
  returns `model.ErrNotFound`.
- `Use` rejects missing aggregates by default. `WithCreateIfNotFoundOnUse`
  allows creation, but never resurrection of a soft-deleted aggregate.
- `FetchVersion` uses zero for latest, rejects negative versions, and returns
  `ErrVersionNotFound` for unavailable versions. Currently deleted aggregates
  are rejected even when requesting history before their deletion.
- `FetchMany` deduplicates IDs, skips missing/deleted aggregates, and propagates
  operational errors. It is a bounded sequential convenience operation, not a
  single-query optimization. The maximum input size is 1,000 IDs. It provides
  no authorization checks or multi-aggregate snapshot isolation.
- Soft deletion/restoration uses goes' `aggregate.SoftDeleter`/`SoftRestorer`
  event payload contracts. `ErrAggregateDeleted` wraps the upstream identity
  through an alias, so `errors.Is` works with either package's sentinel.

## Ownership and failure guarantees

Each operation has a unique owner token. Renewal uses revision-checked updates;
release uses revision-checked deletion, so a stale holder cannot release its
successor. Renewal failures cancel the internal operation context. Cleanup uses
an independent bounded context even when the caller is cancelled. Ambiguous KV
failures can leave a lease until TTL expiry; cleanup errors are returned.

Callbacks run at most once per invocation and must only mutate aggregate state.
They cannot be forcibly interrupted: the goes-compatible callback has no context
parameter. Callback errors or known cancellation/lease loss prevent subsequent
persistence. A callback panic propagates after cleanup. Persistence receives the
internal cancellable context, but cancellation does not roll back events already
accepted by the store. Errors after persistence or during cleanup can therefore
mean events were committed; callers must not blindly retry commands.

This is **cooperative coordination, not persistence fencing**. Process pauses,
network partitions, or loss of memory-backed lease state can permit overlapping
callbacks. Owner checks before persistence are not atomic with event insertion.
Keep the store's insertion leases and version validation enabled. Writers that
bypass this repository are not serialized by its lease. There are no cross-
aggregate transactions; nested `Use` calls on the same aggregate wait until their
context ends and must be avoided.
