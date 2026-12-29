package micro

import (
	"context"
)

type Handler func(ctx context.Context, req any) (any, error)
type HandlerTyped[R any, T any] func(ctx context.Context, req R) (T, error)
type Middleware func(Handler) Handler

// MiddlewareTyped is a Middleware that keeps the request and response types of
// the handler it wraps. Write it as a generic function, with constraints on R or
// T for what it needs from them. One that also needs settings can be a generic
// method on a type that holds them:
//
//	func (l Limiter) Limit[R HasUser, T any](next HandlerTyped[R, T]) HandlerTyped[R, T]
//
// A function that takes the settings and returns the middleware doesn't work as
// well: Go can't infer R and T for it, so every use has to spell them out.
type MiddlewareTyped[R any, T any] func(HandlerTyped[R, T]) HandlerTyped[R, T]

// Chain wraps h in mws. The first middleware is the outermost, so it runs first.
//
//	Chain(svc.register, limiter.Limit, Audit)
//
// The middlewares become part of the handler: they run inside every Middleware of
// the endpoint and the service, including the request logger, whatever the order
// of the endpoint's options.
func Chain[R any, T any](h HandlerTyped[R, T], mws ...MiddlewareTyped[R, T]) HandlerTyped[R, T] {
	for i := len(mws) - 1; i >= 0; i-- {
		h = mws[i](h)
	}
	return h
}
