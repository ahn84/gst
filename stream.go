// Package stream provides lazy, synchronous, error-aware generic streams
// built on [iter.Seq2].
//
// A [Stream] carries successful elements as (value, nil) and a failure as
// (zero, err). All built-in operators are fail-fast: the first error ends the
// traversal, it is delivered exactly once, and no user callback or source read
// happens after it. Returning false from yield (for example by breaking out of
// a range loop) stops every upstream stage immediately.
//
// # Laziness and reuse
//
// A Stream is a recipe for traversal, not storage. Nothing runs until a
// terminal operation (Collect, Count, First, ForEach, Reduce, GroupBy) or a
// range over [Stream.Seq] starts. Each traversal re-runs the whole pipeline,
// including side effects in Peek callbacks. Whether a stream can be traversed
// more than once depends on its source: a slice-backed stream can, but a
// stream backed by a database cursor, channel, file scanner or stateful
// generator may be one-shot.
//
// # Contexts and cancellation
//
// A [context.Context] belongs to a traversal, not to a stream: every terminal
// and [Stream.Seq] takes one, and it is passed to every stage of that
// traversal. Callbacks that can fail (Map, Filter, TakeWhile, Peek, ForEach,
// Reduce) receive it as their first argument; callbacks that cannot fail do
// not.
//
// Cancellation is observed between elements. A traversal started with an
// already-done context yields ctx.Err() without starting the pipeline. During
// a traversal, every point where an element enters the pipeline (a source,
// the output of [Stream.Sorted], a [Stream.FlatMapValue] child) checks the
// context first; once it is done, ctx.Err() is yielded through the normal
// fail-fast path and no further element is delivered. A callback that runs
// for a long time must watch the context itself.
//
// # Concurrency
//
// Pipelines run on the goroutine of the traversal. The exceptions are
// [Stream.MapConcurrent], [Stream.MapConcurrentUnordered] and
// [Stream.ForEachConcurrent], which run their callbacks on up to n goroutines
// and read their upstream on another one. All of those goroutines have exited
// before the traversal returns, however it ends.
//
// Concurrent traversals of one stream are safe only if the source and every
// user callback support concurrent use.
//
// # Generic methods
//
// Type-changing operators such as Map, FlatMap, Reduce and GroupBy are
// generic methods, which Go 1.27 supports on concrete types only. Stream is
// therefore a struct; there is no fluent stream interface.
package stream

import (
	"context"
	"iter"
)

// Stream is a lazy, error-aware sequence of T values.
//
// The zero Stream is invalid; use a constructor such as [From], [Of],
// [FromSeq], [FromSeq2] or [Generate]. Operating on a zero Stream panics.
type Stream[T any] struct {
	run runFunc[T]
}

// runFunc binds a pipeline to the context of one traversal.
type runFunc[T any] func(ctx context.Context) iter.Seq2[T, error]

// newStream wraps a pipeline produced by this package. Built-in operators
// already honor the fail-fast contract, so they skip FromSeq2 normalization.
func newStream[T any](run runFunc[T]) Stream[T] {
	return Stream[T]{run: run}
}

// runner returns the underlying pipeline, panicking on an uninitialized
// Stream.
func (s Stream[T]) runner() runFunc[T] {
	if s.run == nil {
		panic("stream: uninitialized Stream (use a constructor such as From or FromSeq2)")
	}
	return s.run
}

// Cancellation checks
//
// Every point where an element enters a pipeline fetches done := ctx.Done()
// once per traversal and then tests "done != nil && ctx.Err() != nil" before
// each element. done is nil for a context that can never be cancelled, so the
// common Background case costs one comparison; otherwise the cost is one
// ctx.Err() call, an atomic load per context in the chain for the standard
// library's contexts. The test is written out at each site rather than in a
// helper because the compiler does not inline such a helper into the
// generic closures, and a call per element is measurable.

// From returns a stream over values in order.
//
// The slice is not copied; it is read on each traversal, so changes to it
// before or during traversal are visible. A nil or empty slice yields an
// empty stream.
func From[T any](values []T) Stream[T] {
	return newStream(func(ctx context.Context) iter.Seq2[T, error] {
		return func(yield func(T, error) bool) {
			done := ctx.Done()
			for _, v := range values {
				if done != nil && ctx.Err() != nil {
					var zero T
					yield(zero, ctx.Err())
					return
				}
				if !yield(v, nil) {
					return
				}
			}
		}
	})
}

// Of returns a stream over the given values in order.
func Of[T any](values ...T) Stream[T] {
	return From(values)
}

// FromSeq returns a stream that yields each value of src as (v, nil).
//
// FromSeq panics if src is nil.
func FromSeq[T any](src iter.Seq[T]) Stream[T] {
	if src == nil {
		panic("stream: nil iterator")
	}
	return newStream(func(ctx context.Context) iter.Seq2[T, error] {
		return func(yield func(T, error) bool) {
			done := ctx.Done()
			for v := range src {
				if done != nil && ctx.Err() != nil {
					var zero T
					yield(zero, ctx.Err())
					return
				}
				if !yield(v, nil) {
					return
				}
			}
		}
	})
}

// FromSeq2 returns a stream over src, normalizing it to the fail-fast
// contract: values up to the first non-nil error are forwarded, the error is
// forwarded once as (zero, err), and src is then stopped. Any value src pairs
// with an error is discarded.
//
// src cannot see the traversal's context. If the context is done when src
// produces a value, the value is dropped, ctx.Err() is yielded instead and
// src is stopped. Use [Generate] for a source that needs the context.
//
// FromSeq2 panics if src is nil.
func FromSeq2[T any](src iter.Seq2[T, error]) Stream[T] {
	if src == nil {
		panic("stream: nil iterator")
	}
	return newStream(func(ctx context.Context) iter.Seq2[T, error] {
		return func(yield func(T, error) bool) {
			done := ctx.Done()
			for v, err := range src {
				if err == nil && done != nil {
					err = ctx.Err()
				}
				if err != nil {
					var zero T
					yield(zero, err)
					return
				}
				if !yield(v, nil) {
					return
				}
			}
		}
	})
}

// Generate returns a stream whose elements are produced by f, which receives
// the traversal's context. It suits sources that do I/O, such as database
// cursors or paginated APIs.
//
// f is called once per traversal. It passes each element to yield and must
// return as soon as yield returns false. yield returns false when the
// consumer has stopped or when ctx is done; in either case later calls to
// yield are ignored and also return false.
//
// The error f returns ends the stream:
//   - If the consumer stopped, it is discarded.
//   - If ctx was done, ctx.Err() is yielded instead of it, so cancellation is
//     always reported as such. This includes f returning nil after ctx is
//     done, so a generator that stops early on cancellation cannot be
//     mistaken for one that finished.
//   - Otherwise a non-nil error is yielded as (zero, err).
//
// Generate panics if f is nil.
func Generate[T any](f func(ctx context.Context, yield func(T) bool) error) Stream[T] {
	if f == nil {
		panic("stream: nil generator")
	}
	return newStream(func(ctx context.Context) iter.Seq2[T, error] {
		return func(yield func(T, error) bool) {
			done := ctx.Done()
			var consumerStopped, cancelled bool
			err := f(ctx, func(v T) bool {
				if consumerStopped || cancelled {
					return false
				}
				if done != nil && ctx.Err() != nil {
					cancelled = true
					return false
				}
				if !yield(v, nil) {
					consumerStopped = true
					return false
				}
				return true
			})
			if consumerStopped {
				return
			}
			if cerr := ctx.Err(); cerr != nil {
				err = cerr
			}
			if err != nil {
				var zero T
				yield(zero, err)
			}
		}
	})
}

// Seq returns a traversal of the stream bound to ctx, for use with range:
//
//	for v, err := range s.Seq(ctx) {
//		if err != nil {
//			return err
//		}
//		...
//	}
//
// At most one non-nil error is yielded, and it is always the last event.
// If ctx is already done when the range starts, the only event is
// (zero, ctx.Err()). Seq panics if ctx is nil.
func (s Stream[T]) Seq(ctx context.Context) iter.Seq2[T, error] {
	if ctx == nil {
		panic("stream: nil Context")
	}
	run := s.runner()
	return func(yield func(T, error) bool) {
		if err := ctx.Err(); err != nil {
			var zero T
			yield(zero, err)
			return
		}
		run(ctx)(yield)
	}
}
