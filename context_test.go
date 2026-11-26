package stream

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"slices"
	"testing"
	"time"
)

// cancelled returns a context that is already cancelled.
func cancelled() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

// drainCtx is drain bound to ctx.
func drainCtx[T any](ctx context.Context, s Stream[T]) (vals []T, errs []error) {
	for v, err := range s.Seq(ctx) {
		if err != nil {
			errs = append(errs, err)
			continue
		}
		vals = append(vals, v)
	}
	return vals, errs
}

func TestDoneContextNeverStartsPipeline(t *testing.T) {
	ctx := cancelled()
	identity := func(_ context.Context, v int) (int, error) { return v, nil }
	terminals := map[string]func(Stream[int]) error{
		"Seq": func(s Stream[int]) error {
			_, errs := drainCtx(ctx, s)
			if len(errs) != 1 {
				return fmt.Errorf("errs = %v, want exactly one", errs)
			}
			return errs[0]
		},
		"Collect": func(s Stream[int]) error { _, err := s.Collect(ctx); return err },
		"Count":   func(s Stream[int]) error { _, err := s.Count(ctx); return err },
		"First":   func(s Stream[int]) error { _, _, err := s.First(ctx); return err },
		"ForEach": func(s Stream[int]) error {
			return s.ForEach(ctx, func(context.Context, int) error { return nil })
		},
		"Reduce": func(s Stream[int]) error {
			_, err := s.Reduce(ctx, 0, func(_ context.Context, a, v int) (int, error) { return a + v, nil })
			return err
		},
		"GroupBy": func(s Stream[int]) error { _, err := s.GroupBy(ctx, func(v int) int { return v }); return err },
	}
	for name, run := range terminals {
		t.Run(name, func(t *testing.T) {
			p := newProbe(ok(1, 2)...)
			// Limit(0) never starts its upstream either; the context check
			// must still win so an empty traversal reports cancellation.
			for _, s := range []Stream[int]{p.stream().Map(identity), p.stream().Limit(0)} {
				if err := run(s); !errors.Is(err, context.Canceled) {
					t.Fatalf("err = %v, want context.Canceled", err)
				}
			}
			if p.started != 0 {
				t.Fatalf("source started %d times", p.started)
			}
		})
	}
}

func TestDeadlineExceededIsReported(t *testing.T) {
	ctx, cancel := context.WithDeadline(context.Background(), time.Unix(0, 0))
	defer cancel()
	if _, err := Of(1).Collect(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
}

func TestNilContextPanics(t *testing.T) {
	var nilCtx context.Context
	mustPanic(t, "stream: nil Context", func() { Of(1).Seq(nilCtx) })
	mustPanic(t, "stream: nil Context", func() { _, _ = Of(1).Collect(nilCtx) })
}

// cancelAfter returns a stage that cancels the traversal once n elements
// have passed through it. Placed upstream of an operator, it simulates
// cancellation arriving mid-stream from the operator's point of view.
func cancelAfter(n int, cancel context.CancelFunc) func(Stream[int]) Stream[int] {
	return func(s Stream[int]) Stream[int] {
		seen := 0
		return s.PeekValue(func(int) {
			seen++
			if seen == n {
				cancel()
			}
		})
	}
}

// checkCancelled asserts the cancellation contract for one traversal of op
// over in, cancelled after pos elements have entered op.
func checkCancelled(t *testing.T, tc opCase, in []int, pos int) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p := newProbe(ok(in...)...)
	vals, errs := drainCtx(ctx, tc.op(cancelAfter(pos, cancel)(p.stream())))

	if len(errs) > 1 || (len(errs) == 1 && !errors.Is(errs[0], context.Canceled)) {
		t.Fatalf("%s: errs = %v, want at most one context.Canceled", tc.name, errs)
	}
	if pos < len(in) && len(errs) == 0 {
		t.Fatalf("%s: cancellation after %d of %d elements was not reported", tc.name, pos, len(in))
	}
	// The element that triggered cancellation is already in flight and may
	// be delivered; nothing after it may be.
	delivered := isSubsequence(vals, in[:pos])
	if tc.unordered {
		delivered = isSubMultiset(vals, in[:pos])
	}
	if !delivered {
		t.Fatalf("%s: delivered %v after cancelling at %d of %v", tc.name, vals, pos, in)
	}
	if p.reads > pos+1 {
		t.Fatalf("%s: source read %d elements after cancelling at %d", tc.name, p.reads, pos)
	}
	if p.closed != 1 {
		t.Fatalf("%s: source closed %d times", tc.name, p.closed)
	}
}

func TestAllOpsStopOnUpstreamCancellation(t *testing.T) {
	in := []int{1, 2, 3, 4, 5}
	for _, tc := range allOps {
		for pos := 1; pos <= len(in); pos++ {
			checkCancelled(t, tc, in, pos)
		}
	}
}

func FuzzCancelAt(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4}, uint8(2))
	f.Add([]byte{7}, uint8(0))
	f.Fuzz(func(t *testing.T, data []byte, at uint8) {
		in := bytesToInts(data)
		if len(in) == 0 {
			return
		}
		pos := 1 + int(at)%len(in)
		for _, tc := range allOps {
			checkCancelled(t, tc, in, pos)
		}
	})
}

// Cancelling from the consumer, between elements, must end every operator
// with exactly one context.Canceled and no further values. Sorted and
// FlatMapValue produce elements of their own, so this also exercises their
// checks.
func TestAllOpsStopOnDownstreamCancellation(t *testing.T) {
	for _, tc := range allOps {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var after []event
			cancelledYet := false
			for v, err := range tc.op(From([]int{5, 4, 3, 2, 1})).Seq(ctx) {
				if cancelledYet {
					after = append(after, event{v, err})
					continue
				}
				if err != nil {
					t.Fatal(err)
				}
				cancel()
				cancelledYet = true
			}
			if len(after) != 1 || !errors.Is(after[0].err, context.Canceled) {
				t.Fatalf("events after cancel = %v, want one context.Canceled", after)
			}
		})
	}
}

func TestFlatMapValueChecksBetweenChildElements(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reads := 0
	s := Of(1).FlatMapValue(func(int) iter.Seq[int] {
		return countingSeq(1_000_000, &reads)
	})
	vals, errs := drainCtx(ctx, s.PeekValue(func(v int) {
		if v == 2 {
			cancel()
		}
	}))
	if !slices.Equal(vals, []int{0, 1, 2}) || len(errs) != 1 || !errors.Is(errs[0], context.Canceled) {
		t.Fatalf("vals=%v errs=%v", vals, errs)
	}
	if reads != 4 {
		t.Fatalf("child reads = %d, want 4", reads)
	}
}

func TestCancellationFromAnotherGoroutine(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	naturals := func(yield func(int) bool) {
		for i := 0; ; i++ {
			if !yield(i) {
				return
			}
		}
	}
	n, err := FromSeq(naturals).MapValue(func(v int) int { return v + 1 }).Count(ctx)
	if n != 0 || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %d, %v", n, err)
	}
}

type ctxKey struct{}

func TestCallbacksReceiveTraversalContext(t *testing.T) {
	ctx := context.WithValue(context.Background(), ctxKey{}, "traversal")
	var got []string
	record := func(name string, c context.Context) {
		if c.Value(ctxKey{}) != "traversal" {
			t.Errorf("%s got a context without the traversal's value", name)
		}
		got = append(got, name)
	}
	s := Of(1).
		Map(func(c context.Context, v int) (int, error) { record("Map", c); return v, nil }).
		Filter(func(c context.Context, _ int) (bool, error) { record("Filter", c); return true, nil }).
		TakeWhile(func(c context.Context, _ int) (bool, error) { record("TakeWhile", c); return true, nil }).
		Peek(func(c context.Context, _ int) error { record("Peek", c); return nil })
	if err := s.ForEach(ctx, func(c context.Context, _ int) error { record("ForEach", c); return nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Reduce(ctx, 0, func(c context.Context, a, _ int) (int, error) { record("Reduce", c); return a, nil }); err != nil {
		t.Fatal(err)
	}
	want := []string{"Map", "Filter", "TakeWhile", "Peek", "ForEach", "Map", "Filter", "TakeWhile", "Peek", "Reduce"}
	if !slices.Equal(got, want) {
		t.Fatalf("callbacks = %v, want %v", got, want)
	}
}

func TestOnErrorResumeDoesNotRecoverCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	s := Of(1, 2, 3).
		PeekValue(func(v int) {
			if v == 1 {
				cancel()
			}
		}).
		OnErrorResume(func(error) Stream[int] { calls++; return Of[int]() })
	vals, errs := drainCtx(ctx, s)
	if !slices.Equal(vals, []int{1}) || len(errs) != 1 || !errors.Is(errs[0], context.Canceled) || calls != 0 {
		t.Fatalf("vals=%v errs=%v calls=%d", vals, errs, calls)
	}
}

func TestOnErrorResumeRecoversCallbackTimeout(t *testing.T) {
	// A callback's own timeout is an ordinary error while the traversal's
	// context is still live.
	timeout := fmt.Errorf("fetch: %w", context.DeadlineExceeded)
	got, err := Of(1, 2).
		Map(func(_ context.Context, v int) (int, error) {
			if v == 2 {
				return 0, timeout
			}
			return v, nil
		}).
		OnErrorResume(func(error) Stream[int] { return Of(-1) }).
		Collect(t.Context())
	if err != nil || !slices.Equal(got, []int{1, -1}) {
		t.Fatalf("got %v, %v", got, err)
	}
}

func TestGenerate(t *testing.T) {
	gen := func(n int, end error) Stream[int] {
		return Generate(func(_ context.Context, yield func(int) bool) error {
			for i := range n {
				if !yield(i) {
					return nil
				}
			}
			return end
		})
	}

	t.Run("values", func(t *testing.T) {
		s := gen(3, nil)
		for range 2 { // f runs once per traversal
			got, err := s.Collect(t.Context())
			if err != nil || !slices.Equal(got, []int{0, 1, 2}) {
				t.Fatalf("got %v, %v", got, err)
			}
		}
	})
	t.Run("error", func(t *testing.T) {
		vals, errs := drainCtx(t.Context(), gen(2, errX))
		if !slices.Equal(vals, []int{0, 1}) || len(errs) != 1 || !errors.Is(errs[0], errX) {
			t.Fatalf("vals=%v errs=%v", vals, errs)
		}
	})
	t.Run("consumer stop discards error", func(t *testing.T) {
		s := Generate(func(_ context.Context, yield func(int) bool) error {
			yield(1)
			yield(2) // ignores yield's false: must be swallowed
			return errX
		})
		got, err := s.Limit(1).Collect(t.Context())
		if err != nil || !slices.Equal(got, []int{1}) {
			t.Fatalf("got %v, %v", got, err)
		}
	})
	t.Run("cancellation wins over returned error", func(t *testing.T) {
		for _, end := range []error{nil, errX} {
			ctx, cancel := context.WithCancel(context.Background())
			var yieldResults []bool
			s := Generate(func(_ context.Context, yield func(int) bool) error {
				yieldResults = append(yieldResults, yield(1))
				cancel()
				yieldResults = append(yieldResults, yield(2), yield(3))
				return end
			})
			vals, errs := drainCtx(ctx, s)
			if !slices.Equal(vals, []int{1}) || len(errs) != 1 || !errors.Is(errs[0], context.Canceled) {
				t.Fatalf("end=%v: vals=%v errs=%v", end, vals, errs)
			}
			if !slices.Equal(yieldResults, []bool{true, false, false}) {
				t.Fatalf("yield returned %v", yieldResults)
			}
		}
	})
	t.Run("generator sees traversal context", func(t *testing.T) {
		ctx := context.WithValue(context.Background(), ctxKey{}, "traversal")
		s := Generate(func(c context.Context, yield func(string) bool) error {
			v, _ := c.Value(ctxKey{}).(string)
			yield(v)
			return nil
		})
		if v, _, _ := s.First(ctx); v != "traversal" {
			t.Fatalf("got %q", v)
		}
	})
	t.Run("nil", func(t *testing.T) {
		mustPanic(t, "stream: nil generator", func() { Generate[int](nil) })
	})
}
