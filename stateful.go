package stream

import (
	"context"
	"iter"
	"slices"
)

// DistinctBy returns a stream that keeps the first element for each key and
// drops later elements with the same key, preserving encounter order.
//
// A fresh key set is created for each traversal. Memory is O(number of
// distinct keys) per traversal. T itself need not be comparable.
func (s Stream[T]) DistinctBy[K comparable](key func(T) K) Stream[T] {
	up := s.runner()
	return newStream(func(ctx context.Context) iter.Seq2[T, error] {
		return func(yield func(T, error) bool) {
			seen := make(map[K]struct{})
			for v, err := range up(ctx) {
				if err != nil {
					var zero T
					yield(zero, err)
					return
				}
				k := key(v)
				if _, dup := seen[k]; dup {
					continue
				}
				seen[k] = struct{}{}
				if !yield(v, nil) {
					return
				}
			}
		}
	})
}

// Sorted returns a stream of the elements ordered by compare, as with
// [slices.SortFunc]. The sort is not guaranteed to be stable.
//
// Sorted is lazy to start, but on traversal it reads and buffers the whole
// upstream before yielding anything: O(N) memory and O(N log N) time, and it
// never completes on an infinite stream. A downstream Limit does not reduce
// that cost. On an upstream error the buffer is discarded and only the error
// is yielded. The context is checked before each buffered element is
// delivered, as for a source.
func (s Stream[T]) Sorted(compare func(T, T) int) Stream[T] {
	up := s.runner()
	return newStream(func(ctx context.Context) iter.Seq2[T, error] {
		return func(yield func(T, error) bool) {
			var values []T
			for v, err := range up(ctx) {
				if err != nil {
					var zero T
					yield(zero, err)
					return
				}
				values = append(values, v)
			}
			slices.SortFunc(values, compare)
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
