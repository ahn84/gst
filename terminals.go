package stream

import "context"

// All terminals run the pipeline through [Stream.Seq], so they share its
// handling of ctx: a nil ctx panics, and an already-done ctx returns
// ctx.Err() without starting the pipeline.

// Collect returns all elements in order. On error it returns (nil, err) and
// discards any elements already read. Memory is O(N).
func (s Stream[T]) Collect(ctx context.Context) ([]T, error) {
	var out []T
	for v, err := range s.Seq(ctx) {
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, nil
}

// Count returns the number of elements, or (0, err) on error.
func (s Stream[T]) Count(ctx context.Context) (int, error) {
	n := 0
	for _, err := range s.Seq(ctx) {
		if err != nil {
			return 0, err
		}
		n++
	}
	return n, nil
}

// First returns the first element and stops the stream without reading
// further. It returns (zero, false, nil) for an empty stream and
// (zero, false, err) if the first event is an error.
func (s Stream[T]) First(ctx context.Context) (value T, ok bool, err error) {
	for v, err := range s.Seq(ctx) {
		if err != nil {
			var zero T
			return zero, false, err
		}
		return v, true, nil
	}
	var zero T
	return zero, false, nil
}

// ForEach calls action for each element in order, passing it ctx. It stops
// at the first upstream or action error and returns it. Effects of actions
// already run are not undone.
func (s Stream[T]) ForEach(ctx context.Context, action func(context.Context, T) error) error {
	for v, err := range s.Seq(ctx) {
		if err == nil {
			err = action(ctx, v)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// Reduce folds the elements into an accumulator, starting from seed and
// passing ctx to f. On any upstream or f error it returns (zero R, err),
// discarding the partial accumulator.
//
// seed is passed by value. If R is a pointer, map or slice, mutations made by
// f before an error remain visible through the caller's reference.
func (s Stream[T]) Reduce[R any](ctx context.Context, seed R, f func(context.Context, R, T) (R, error)) (R, error) {
	acc := seed
	for v, err := range s.Seq(ctx) {
		if err == nil {
			acc, err = f(ctx, acc, v)
		}
		if err != nil {
			var zero R
			return zero, err
		}
	}
	return acc, nil
}

// GroupBy groups elements by key, preserving encounter order within each
// group. On error it returns (nil, err). Memory is O(N). Map iteration order
// is unspecified.
func (s Stream[T]) GroupBy[K comparable](ctx context.Context, key func(T) K) (map[K][]T, error) {
	groups := make(map[K][]T)
	for v, err := range s.Seq(ctx) {
		if err != nil {
			return nil, err
		}
		k := key(v)
		groups[k] = append(groups[k], v)
	}
	return groups, nil
}
