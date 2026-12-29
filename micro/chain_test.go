package micro

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

type tokenRequest interface{ Token() string }

type chainReq struct{ token string }

func (r chainReq) Token() string { return r.token }

type chainRes struct{ steps []string }

// recorder is a middleware with settings: a generic method on the type holding them.
type recorder struct {
	name  string
	steps *[]string
}

func (r recorder) Record[R tokenRequest, T any](next HandlerTyped[R, T]) HandlerTyped[R, T] {
	return func(ctx context.Context, req R) (T, error) {
		*r.steps = append(*r.steps, r.name+" before "+req.Token())
		res, err := next(ctx, req)
		*r.steps = append(*r.steps, r.name+" after")
		return res, err
	}
}

var errNoToken = errors.New("no token")

// requireToken is a middleware without settings: a generic function.
func requireToken[R tokenRequest, T any](next HandlerTyped[R, T]) HandlerTyped[R, T] {
	return func(ctx context.Context, req R) (T, error) {
		if req.Token() == "" {
			var zero T
			return zero, errNoToken
		}
		return next(ctx, req)
	}
}

func TestChainRunsFirstMiddlewareOutermost(t *testing.T) {
	var steps []string
	h := func(context.Context, chainReq) (*chainRes, error) {
		steps = append(steps, "handler")
		return &chainRes{}, nil
	}

	_, err := Chain(h, recorder{"a", &steps}.Record, requireToken, recorder{"b", &steps}.Record)(context.Background(), chainReq{"tok"})
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	want := []string{"a before tok", "b before tok", "handler", "b after", "a after"}
	if !reflect.DeepEqual(steps, want) {
		t.Errorf("steps: want %v, got %v", want, steps)
	}
}

func TestChainMiddlewareCanReject(t *testing.T) {
	h := func(context.Context, chainReq) (*chainRes, error) {
		t.Error("handler called")
		return nil, nil
	}

	res, err := Chain(h, requireToken)(context.Background(), chainReq{})
	if !errors.Is(err, errNoToken) || res != nil {
		t.Errorf("want nil, %v; got %v, %v", errNoToken, res, err)
	}
}

func TestChainWithoutMiddlewares(t *testing.T) {
	want := &chainRes{}
	h := func(context.Context, chainReq) (*chainRes, error) { return want, nil }

	got, err := Chain(h)(context.Background(), chainReq{})
	if err != nil || got != want {
		t.Errorf("want %p, nil; got %p, %v", want, got, err)
	}
}

// Endpoint middlewares, such as the request logger, see what a chained one rejects.
func TestChainRunsInsideEndpointMiddlewares(t *testing.T) {
	var seen error
	outer := func(next Handler) Handler {
		return func(ctx context.Context, req any) (any, error) {
			res, err := next(ctx, req)
			seen = err
			return res, err
		}
	}
	h := func(context.Context, chainReq) (*chainRes, error) { return &chainRes{}, nil }

	_, err := outer(WrapTypedEndpoint(Chain(h, requireToken)))(context.Background(), chainReq{})
	if !errors.Is(err, errNoToken) || !errors.Is(seen, errNoToken) {
		t.Errorf("want %v from both; got %v and %v", errNoToken, err, seen)
	}
}
