package modelrepo

import "context"

// Option configures a repository created by New.
type Option func(*options)

type options struct {
	createOnFetch bool
	createOnUse   bool
}

// WithCreateIfNotFoundOnFetch makes Fetch return an empty, unpersisted
// aggregate when there is no history. By default Fetch returns ErrNotFound.
func WithCreateIfNotFoundOnFetch() Option {
	return func(o *options) { o.createOnFetch = true }
}

// WithCreateIfNotFoundOnUse lets Use pass an empty aggregate to its callback
// when there is no history. The aggregate is saved only if the callback
// succeeds and records events. By default Use returns ErrNotFound.
func WithCreateIfNotFoundOnUse() Option {
	return func(o *options) { o.createOnUse = true }
}

type createIfNotFoundKey struct{}

// WithCreateIfNotFound enables create-if-not-found for a Fetch or Use call,
// regardless of the repository default. It never recreates a deleted aggregate.
func WithCreateIfNotFound(ctx context.Context) context.Context {
	return context.WithValue(ctx, createIfNotFoundKey{}, true)
}

// WithoutCreateIfNotFound disables create-if-not-found for a Fetch or Use call,
// regardless of the repository default.
func WithoutCreateIfNotFound(ctx context.Context) context.Context {
	return context.WithValue(ctx, createIfNotFoundKey{}, false)
}

func shouldCreate(ctx context.Context, fallback bool) bool {
	if create, ok := ctx.Value(createIfNotFoundKey{}).(bool); ok {
		return create
	}
	return fallback
}
