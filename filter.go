package stream

import (
	"context"
	"iter"
)

// Filter returns a stream of the elements for which predicate returns true.
// predicate receives the traversal's context. A predicate error is yielded as
// (zero, err) and ends the stream.
func (s Stream[T]) Filter(predicate func(context.Context, T) (bool, error)) Stream[T] {
	up := s.runner()
	return newStream(func(ctx context.Context) iter.Seq2[T, error] {
		return func(yield func(T, error) bool) {
			for v, err := range up(ctx) {
				keep := false
				if err == nil {
					keep, err = predicate(ctx, v)
				}
				if err != nil {
					var zero T
					yield(zero, err)
					return
				}
				if keep && !yield(v, nil) {
					return
				}
			}
		}
	})
}

// FilterValue is like [Stream.Filter] for a predicate that cannot fail.
func (s Stream[T]) FilterValue(predicate func(T) bool) Stream[T] {
	up := s.runner()
	return newStream(func(ctx context.Context) iter.Seq2[T, error] {
		return func(yield func(T, error) bool) {
			for v, err := range up(ctx) {
				if err != nil {
					var zero T
					yield(zero, err)
					return
				}
				if predicate(v) && !yield(v, nil) {
					return
				}
			}
		}
	})
}

// Limit returns a stream of at most n elements. Upstream is stopped as soon
// as the nth element has been delivered, so later elements and errors are
// never read. If n <= 0, upstream is not started at all.
func (s Stream[T]) Limit(n int) Stream[T] {
	up := s.runner()
	return newStream(func(ctx context.Context) iter.Seq2[T, error] {
		return func(yield func(T, error) bool) {
			if n <= 0 {
				return
			}
			remaining := n
			for v, err := range up(ctx) {
				if err != nil {
					var zero T
					yield(zero, err)
					return
				}
				if !yield(v, nil) {
					return
				}
				remaining--
				if remaining == 0 {
					return
				}
			}
		}
	})
}

// Skip returns a stream that discards the first n elements (none if
// n <= 0). An upstream error while skipping is still yielded.
func (s Stream[T]) Skip(n int) Stream[T] {
	up := s.runner()
	return newStream(func(ctx context.Context) iter.Seq2[T, error] {
		return func(yield func(T, error) bool) {
			skipped := 0
			for v, err := range up(ctx) {
				if err != nil {
					var zero T
					yield(zero, err)
					return
				}
				if skipped < n {
					skipped++
					continue
				}
				if !yield(v, nil) {
					return
				}
			}
		}
	})
}

// TakeWhile returns a stream of the leading elements for which predicate
// returns true. predicate receives the traversal's context. At the first
// false it stops without yielding that element or reading further. A
// predicate error is yielded and ends the stream.
func (s Stream[T]) TakeWhile(predicate func(context.Context, T) (bool, error)) Stream[T] {
	up := s.runner()
	return newStream(func(ctx context.Context) iter.Seq2[T, error] {
		return func(yield func(T, error) bool) {
			for v, err := range up(ctx) {
				keep := false
				if err == nil {
					keep, err = predicate(ctx, v)
				}
				if err != nil {
					var zero T
					yield(zero, err)
					return
				}
				if !keep || !yield(v, nil) {
					return
				}
			}
		}
	})
}
