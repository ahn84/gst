package stream

import (
	"context"
	"iter"
	"sync"
	"sync/atomic"
)

// The concurrent operators are the only part of the package that creates
// goroutines. Each traversal of such a stage starts one feeder goroutine,
// which reads upstream, and n worker goroutines, which call f. Results are
// delivered downstream on the traversal's own goroutine. Every goroutine has
// exited, and upstream has been stopped and cleaned up, before the traversal
// returns, whether it completes, fails, is cancelled, panics, or is stopped
// by the consumer.

// MapConcurrent is like [Stream.Map] but calls f on up to n elements at once.
// Results are delivered in upstream order. It panics if n <= 0.
//
// # Read-ahead
//
// Upstream is read on a separate goroutine, at most 2n elements ahead of the
// last element delivered downstream; a slow element therefore holds back at
// most 2n others. Upstream stages and their callbacks run on that goroutine,
// concurrently with downstream stages and with each other's later
// invocations, so callbacks on both sides that share state must synchronize.
// A source that is not safe to read from another goroutine cannot be used
// upstream of a concurrent stage.
//
// # Errors
//
// The first error in time, from upstream or from any call to f, ends the
// stream. It cancels the context passed to calls of f that are still running
// and no further call of f starts. The error is yielded once; results that
// were finished but not yet delivered are discarded, as are the results and
// errors of the calls it interrupted. If the traversal's context is done
// before then, ctx.Err() is reported instead.
//
// A panic in f or upstream also stops the stage. Once every goroutine has
// exited, it is re-raised on the goroutine of the traversal with the original
// value, so it can be recovered there like a panic in [Stream.Map]. The stack
// trace of the original panic is not preserved.
//
// f receives a context derived from the traversal's, carrying its values.
// The traversal waits for every running call of f and for the upstream read
// in progress to return, so a callback or source that ignores cancellation
// delays it.
func (s Stream[T]) MapConcurrent[R any](n int, f func(context.Context, T) (R, error)) Stream[R] {
	return newStream(mapConcurrent(s.runner(), n, true, f))
}

// MapConcurrentUnordered is like [Stream.MapConcurrent] but delivers results
// as calls of f finish rather than in upstream order, so one slow element
// does not hold back the others. Like MapConcurrent it reads at most 2n
// elements ahead of delivery. It panics if n <= 0.
func (s Stream[T]) MapConcurrentUnordered[R any](n int, f func(context.Context, T) (R, error)) Stream[R] {
	return newStream(mapConcurrent(s.runner(), n, false, f))
}

// ForEachConcurrent calls action for each element, running up to n calls at
// once, in no particular order. It returns the first error in time, from
// upstream or from an action, after cancelling the context of the actions
// still running and waiting for them to return. Effects of actions already
// run are not undone. It panics if n <= 0.
//
// It runs the stream as [Stream.MapConcurrentUnordered] does, and shares its
// rules for read-ahead, errors and panics.
func (s Stream[T]) ForEachConcurrent(ctx context.Context, n int, action func(context.Context, T) error) error {
	each := s.MapConcurrentUnordered(n, func(ctx context.Context, v T) (struct{}, error) {
		return struct{}{}, action(ctx, v)
	})
	for _, err := range each.Seq(ctx) {
		if err != nil {
			return err
		}
	}
	return nil
}

type job[T any] struct {
	seq int
	v   T
}

type result[R any] struct {
	seq int
	v   R
}

// concurrentRun is the state shared by the goroutines of one traversal of a
// concurrent stage. The first failure, an error or a panic, wins; later ones
// are consequences of the cancellation it causes.
type concurrentRun struct {
	cancel context.CancelFunc

	mu       sync.Mutex
	err      error
	panicked bool
	panicVal any
}

func (r *concurrentRun) fail(err error) {
	r.mu.Lock()
	if r.err == nil && !r.panicked {
		r.err = err
	}
	r.mu.Unlock()
	r.cancel()
}

// recoverPanic must be deferred directly so that recover sees the panic.
func (r *concurrentRun) recoverPanic() {
	v := recover()
	if v == nil {
		return
	}
	r.mu.Lock()
	if r.err == nil && !r.panicked {
		r.panicked, r.panicVal = true, v
	}
	r.mu.Unlock()
	r.cancel()
}

func mapConcurrent[T, R any](up runFunc[T], n int, ordered bool, f func(context.Context, T) (R, error)) runFunc[R] {
	if n <= 0 {
		panic("stream: concurrency limit must be positive")
	}
	window := 2 * n
	return func(parent context.Context) iter.Seq2[R, error] {
		return func(yield func(R, error) bool) {
			ctx, cancel := context.WithCancel(parent)
			run := &concurrentRun{cancel: cancel}

			// slots bounds how far the feeder may read ahead of delivery: it
			// takes a slot before handing out an element, and the consumer
			// returns it when the element is delivered.
			slots := make(chan struct{}, window)
			jobs := make(chan job[T], n)
			results := make(chan result[R], window)
			var wg sync.WaitGroup

			wg.Go(func() {
				defer close(jobs)
				defer run.recoverPanic()
				seq := 0
				for v, err := range up(ctx) {
					if err != nil {
						run.fail(err)
						return
					}
					select {
					case slots <- struct{}{}:
					case <-ctx.Done():
						return
					}
					select {
					case jobs <- job[T]{seq, v}:
					case <-ctx.Done():
						return
					}
					seq++
				}
			})

			var active atomic.Int32
			active.Store(int32(n))
			for range n {
				wg.Go(func() {
					defer func() {
						if active.Add(-1) == 0 {
							close(results)
						}
					}()
					defer run.recoverPanic()
					for j := range jobs {
						if ctx.Err() != nil {
							return
						}
						v, err := f(ctx, j.v)
						if err != nil {
							run.fail(err)
							return
						}
						select {
						case results <- result[R]{j.seq, v}:
						case <-ctx.Done():
							return
						}
					}
				})
			}

			// Stop everything, then wait: workers exit once cancelled and
			// the last one closes results; the feeder exits after upstream
			// has returned. Deferred as well, so that a panic downstream,
			// inside yield, still waits for every goroutine.
			cleaned := false
			cleanup := func() {
				if cleaned {
					return
				}
				cleaned = true
				cancel()
				for range results {
				}
				wg.Wait()
			}
			defer cleanup()

			var stopped bool
			if ordered {
				stopped = deliverOrdered(ctx, results, slots, window, yield)
			} else {
				stopped = deliverUnordered(ctx, results, slots, yield)
			}
			interrupted := ctx.Err() != nil
			cleanup()

			run.mu.Lock()
			err, panicked, panicVal := run.err, run.panicked, run.panicVal
			run.mu.Unlock()
			if panicked {
				panic(panicVal)
			}
			if stopped {
				return
			}
			if err == nil && interrupted {
				// Nothing failed, so the parent context was cancelled.
				err = parent.Err()
			}
			if err != nil {
				var zero R
				yield(zero, err)
			}
		}
	}
}

// deliverOrdered yields results in sequence order until results is closed,
// ctx is done, or the consumer stops, and reports whether the consumer
// stopped. Because the feeder holds a slot for every element not yet
// delivered, every pending sequence number is within window of the next one
// to deliver, so a ring of that size holds them all.
func deliverOrdered[R any](ctx context.Context, results <-chan result[R], slots <-chan struct{}, window int, yield func(R, error) bool) bool {
	type slot struct {
		v     R
		ready bool
	}
	ring := make([]slot, window)
	next := 0
	for r := range results {
		ring[r.seq%window] = slot{r.v, true}
		for {
			s := &ring[next%window]
			if !s.ready {
				break
			}
			v := s.v
			*s = slot{}
			next++
			<-slots
			if ctx.Err() != nil {
				return false
			}
			if !yield(v, nil) {
				return true
			}
		}
	}
	return false
}

// deliverUnordered yields results as they arrive, with the same stopping
// rules as deliverOrdered.
func deliverUnordered[R any](ctx context.Context, results <-chan result[R], slots <-chan struct{}, yield func(R, error) bool) bool {
	for r := range results {
		<-slots
		if ctx.Err() != nil {
			return false
		}
		if !yield(r.v, nil) {
			return true
		}
	}
	return false
}
