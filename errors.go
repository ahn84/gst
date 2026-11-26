package stream

import (
	"context"
	"iter"
)

// OnErrorResume returns a stream that yields elements until the first error,
// then, instead of yielding that error, yields the elements of f(err). The
// original upstream is not resumed.
//
// f is called at most once, and only if an error occurs; stopping before an
// error never calls it. Errors from the replacement stream are yielded and
// end the stream. OnErrorResume panics if f returns an uninitialized Stream.
//
// Cancellation cannot be recovered: if the traversal's context is done when
// the error arrives, f is not called and the error is yielded as is. Errors
// that merely wrap a context error, such as a callback's own timeout, are
// still recoverable.
func (s Stream[T]) OnErrorResume(f func(error) Stream[T]) Stream[T] {
	up := s.runner()
	return newStream(func(ctx context.Context) iter.Seq2[T, error] {
		return func(yield func(T, error) bool) {
			for v, err := range up(ctx) {
				if err != nil {
					if ctx.Err() != nil {
						var zero T
						yield(zero, err)
						return
					}
					for rv, rerr := range f(err).runner()(ctx) {
						if rerr != nil {
							var zero T
							yield(zero, rerr)
							return
						}
						if !yield(rv, nil) {
							return
						}
					}
					return
				}
				if !yield(v, nil) {
					return
				}
			}
		}
	})
}
