# Fast Forward
 As library using [goes](https://github.com/modernice/goes) as the base.

 This library implements many interfaces using [nats](https://nats.io/) as the backbone.

## Typed endpoint middleware

`micro.Chain` wraps a typed handler in middlewares that keep its request and
response types, so using one on a request it doesn't support fails to compile.
A middleware that needs settings is a generic method (Go 1.27) on a type that
holds them:

```go
type Captcha struct{ action string }

type HasToken interface{ GetToken() string }

func (c Captcha) Require[R HasToken, T any](next micro.HandlerTyped[R, T]) micro.HandlerTyped[R, T] {
    return func(ctx context.Context, req R) (T, error) {
        if err := check(ctx, c.action, req.GetToken()); err != nil {
            var zero T
            return zero, err
        }
        return next(ctx, req)
    }
}

h := micro.Chain(svc.register, Captcha{"signup"}.Require, Audit)
```

The first middleware runs first. All of them run inside the endpoint's and the
service's untyped middlewares, so the request logger also sees what they reject.

## Aggregate repository

Import `github.com/olpie101/fast-forward/modelrepo` to work with a typed,
event-sourced aggregate. Provision a dedicated JetStream KV bucket (history 1,
TTL 5 seconds) for repository leases, separate from the event store's write lease
bucket. All writers to the same event store should use the same repository bucket.

```go
leaseBucket, err := js.KeyValue(ctx, "modelrepo_leases")
if err != nil {
    return err
}

repo, err := modelrepo.New(eventStore, leaseBucket, document.New,
    modelrepo.WithCreateIfNotFoundOnUse(),
)
if err != nil {
    return err
}

// document.New and Rename are application code; Rename records an event.
return repo.Use(ctx, documentID, func(d *document.Document) error {
    return d.Rename("Revised title")
})
```

`Use` fetches under the lease and renews it every 2 seconds while the operation
runs. The stream controls expiry; the repository does not provision or change
its configuration. The callback is not retried and should only change the
aggregate. Direct `Save` takes the same lease and returns `ErrVersionConflict`
if the caller's committed version no longer matches stored history. Writes
that bypass the repository do not take this lease; the event store still needs
its own version checks.

An event batch is not atomic. If `Use` or `Save` returns
`ErrInsertOutcomeUnknown`, a prefix or the entire batch may already be stored.
The Fast Forward NATS store checks the latest stream version before publishing,
so a stale version entry left by a failed publish or metadata update does not
block a valid subsequent write. Discard the stale aggregate, reload with
`Fetch`, and decide which changes still need to be recorded. Do not resubmit the
original batch. Take the same precaution if the lease was lost while an insert
was in flight.

Creation is disabled by default. `WithCreateIfNotFoundOnFetch` separately allows
`Fetch` to return an empty, unpersisted aggregate. `WithCreateIfNotFound(ctx)` and
`WithoutCreateIfNotFound(ctx)` override either default for a call. These options
never recreate a soft-deleted aggregate and do not affect `FetchVersion` or
`FetchMany`.