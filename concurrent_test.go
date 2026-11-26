package stream

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func init() {
	identity := func(_ context.Context, v int) (int, error) { return v, nil }
	// The shared operator invariants (error forwarding, early stop, laziness,
	// cancellation, fuzzing) also cover the concurrent stages.
	allOps = append(allOps,
		opCase{
			name:      "MapConcurrent",
			op:        func(s Stream[int]) Stream[int] { return s.MapConcurrent(3, identity) },
			readAhead: 1 << 30,
		},
		opCase{
			name:      "MapConcurrentUnordered",
			op:        func(s Stream[int]) Stream[int] { return s.MapConcurrentUnordered(3, identity) },
			readAhead: 1 << 30,
			unordered: true,
		},
	)
}

// isSubMultiset reports whether every element of sub occurs in full at least
// as many times.
func isSubMultiset(sub, full []int) bool {
	counts := map[int]int{}
	for _, v := range full {
		counts[v]++
	}
	for _, v := range sub {
		if counts[v]--; counts[v] < 0 {
			return false
		}
	}
	return true
}

// noLeaks fails t if goroutines started after it was called are still running
// shortly after the returned function is called. Exiting goroutines may be
// counted for a moment after wg.Wait returns, hence the polling.
func noLeaks(t *testing.T) func() {
	t.Helper()
	before := runtime.NumGoroutine()
	return func() {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for runtime.NumGoroutine() > before {
			if time.Now().After(deadline) {
				buf := make([]byte, 1<<16)
				t.Fatalf("goroutines: %d before, %d after\n%s",
					before, runtime.NumGoroutine(), buf[:runtime.Stack(buf, true)])
			}
			time.Sleep(time.Millisecond)
		}
	}
}

// naturals is an infinite source that counts reads and records whether its
// cleanup ran. Both are read from the test goroutine while the feeder may be
// writing, so they are atomic.
type naturals struct {
	reads  atomic.Int64
	closed atomic.Bool
}

func (n *naturals) stream() Stream[int] {
	return FromSeq(func(yield func(int) bool) {
		defer n.closed.Store(true)
		for i := 0; ; i++ {
			n.reads.Add(1)
			if !yield(i) {
				return
			}
		}
	})
}

// eventually polls cond for up to a second.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(100 * time.Microsecond)
	}
}

func jitter(v int) {
	time.Sleep(time.Duration(v*7919%13) * 10 * time.Microsecond)
}

func TestMapConcurrentMatchesMap(t *testing.T) {
	defer noLeaks(t)()
	in := ints(200)
	square := func(_ context.Context, v int) (int, error) { jitter(v); return v * v, nil }
	want, err := From(in).Map(square).Collect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{1, 2, 3, 8, 500} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			got, err := From(in).MapConcurrent(n, square).Collect(t.Context())
			if err != nil || !slices.Equal(got, want) {
				t.Fatalf("ordered: got %v, %v", got, err)
			}
			got, err = From(in).MapConcurrentUnordered(n, square).Collect(t.Context())
			slices.Sort(got)
			if err != nil || !slices.Equal(got, want) {
				t.Fatalf("unordered: got %v, %v", got, err)
			}
		})
	}
}

func FuzzMapConcurrent(f *testing.F) {
	f.Add([]byte{1, 2, 3, 4, 5, 6}, uint8(3))
	f.Fuzz(func(t *testing.T, data []byte, n uint8) {
		in := bytesToInts(data)
		limit := 1 + int(n%8)
		g := func(_ context.Context, v int) (int, error) {
			if v%3 == 0 {
				runtime.Gosched()
			}
			return v*3 + 1, nil
		}
		want, _ := From(in).Map(g).Collect(t.Context())
		got, err := From(in).MapConcurrent(limit, g).Collect(t.Context())
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("ordered n=%d: got %v, %v; want %v", limit, got, err, want)
		}
		got, err = From(in).MapConcurrentUnordered(limit, g).Collect(t.Context())
		if err != nil || len(got) != len(want) || !isSubMultiset(got, want) {
			t.Fatalf("unordered n=%d: got %v, %v; want %v", limit, got, err, want)
		}
	})
}

func TestMapConcurrentRunsUpToNAtOnce(t *testing.T) {
	defer noLeaks(t)()
	const n = 4
	for _, ordered := range []bool{true, false} {
		var inFlight, peak atomic.Int32
		var reached sync.WaitGroup
		reached.Add(n)
		f := func(ctx context.Context, v int) (int, error) {
			now := inFlight.Add(1)
			defer inFlight.Add(-1)
			for p := peak.Load(); now > p && !peak.CompareAndSwap(p, now); p = peak.Load() {
			}
			if v < n {
				// The first n calls wait for each other: this only finishes
				// if they really run at the same time.
				reached.Done()
				waited := make(chan struct{})
				go func() { reached.Wait(); close(waited) }()
				select {
				case <-waited:
				case <-time.After(5 * time.Second):
					return 0, errors.New("calls did not overlap")
				}
			}
			time.Sleep(50 * time.Microsecond)
			return v, nil
		}
		s := From(ints(40))
		var err error
		if ordered {
			_, err = s.MapConcurrent(n, f).Collect(t.Context())
		} else {
			_, err = s.MapConcurrentUnordered(n, f).Collect(t.Context())
		}
		if err != nil {
			t.Fatalf("ordered=%v: %v", ordered, err)
		}
		if got := peak.Load(); got != n {
			t.Fatalf("ordered=%v: peak concurrency %d, want %d", ordered, got, n)
		}
	}
}

func TestMapConcurrentOrderedReadAheadIsBounded(t *testing.T) {
	defer noLeaks(t)()
	const n = 2
	src := &naturals{}
	release := make(chan struct{})
	s := src.stream().MapConcurrent(n, func(_ context.Context, v int) (int, error) {
		if v == 0 {
			<-release // the head of the line is slow
		}
		return v, nil
	}).Limit(20)

	done := make(chan []int)
	go func() {
		got, _ := s.Collect(context.Background())
		done <- got
	}()
	// 2n elements may be in flight or waiting behind element 0, and the
	// feeder may hold one more that it cannot hand out yet.
	const bound = 2*n + 1
	eventually(t, "read-ahead to fill", func() bool { return src.reads.Load() == bound })
	time.Sleep(20 * time.Millisecond)
	if r := src.reads.Load(); r != bound {
		t.Fatalf("reads = %d while the head was blocked, want %d", r, bound)
	}
	close(release)
	if got := <-done; !slices.Equal(got, ints(20)) {
		t.Fatalf("got %v", got)
	}
}

func TestMapConcurrentUnorderedDoesNotWaitForSlowElement(t *testing.T) {
	defer noLeaks(t)()
	release := make(chan struct{})
	s := From(ints(10)).MapConcurrentUnordered(2, func(_ context.Context, v int) (int, error) {
		if v == 0 {
			<-release
		}
		return v, nil
	})
	var got []int
	for v, err := range s.Seq(t.Context()) {
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, v)
		if len(got) == 9 {
			close(release) // everything but element 0 arrived first
		}
	}
	if len(got) != 10 || !isSubMultiset(got[:9], ints(10)[1:]) {
		t.Fatalf("got %v", got)
	}
	if got[9] != 0 {
		t.Fatalf("slow element delivered at %v", got)
	}
}

func TestMapConcurrentErrorCancelsCallsInFlight(t *testing.T) {
	const n = 4
	for _, ordered := range []bool{true, false} {
		t.Run(fmt.Sprint("ordered=", ordered), func(t *testing.T) {
			defer noLeaks(t)()
			src := &naturals{}
			var started, sawCancel atomic.Int32
			f := func(ctx context.Context, v int) (int, error) {
				started.Add(1)
				if v == 0 {
					// Fail once every worker is busy.
					for started.Load() < n {
						runtime.Gosched()
					}
					return 0, errX
				}
				<-ctx.Done()
				sawCancel.Add(1)
				return 0, fmt.Errorf("interrupted: %w", ctx.Err())
			}
			s := src.stream()
			var err error
			if ordered {
				_, err = s.MapConcurrent(n, f).Collect(t.Context())
			} else {
				_, err = s.MapConcurrentUnordered(n, f).Collect(t.Context())
			}
			if !errors.Is(err, errX) {
				t.Fatalf("err = %v, want the first error, not a consequence of it", err)
			}
			if got := started.Load(); got != n {
				t.Fatalf("%d calls started, want %d: none may start after the error", got, n)
			}
			if got := sawCancel.Load(); got != n-1 {
				t.Fatalf("%d calls saw cancellation, want %d", got, n-1)
			}
			if !src.closed.Load() {
				t.Fatal("upstream not cleaned up before the traversal returned")
			}
		})
	}
}

func TestMapConcurrentUpstreamError(t *testing.T) {
	defer noLeaks(t)()
	p := newProbe(event{v: 1}, event{v: 2}, event{v: 3}, event{err: errX}, event{v: 4})
	calls := atomic.Int32{}
	vals, errs := drain(p.stream().MapConcurrent(2, func(_ context.Context, v int) (int, error) {
		calls.Add(1)
		return v, nil
	}))
	if len(errs) != 1 || !errors.Is(errs[0], errX) || !isSubsequence(vals, []int{1, 2, 3}) {
		t.Fatalf("vals=%v errs=%v", vals, errs)
	}
	if p.reads != 4 || p.closed != 1 || calls.Load() > 3 {
		t.Fatalf("reads=%d closed=%d calls=%d", p.reads, p.closed, calls.Load())
	}
}

func TestMapConcurrentParentCancellation(t *testing.T) {
	defer noLeaks(t)()
	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), ctxKey{}, "traversal"))
	defer cancel()
	src := &naturals{}
	s := src.stream().MapConcurrent(3, func(c context.Context, v int) (int, error) {
		if c.Value(ctxKey{}) != "traversal" {
			return 0, errors.New("callback context lost the traversal's values")
		}
		if v == 50 {
			cancel()
		}
		return v, nil
	})
	vals, errs := drainCtx(ctx, s)
	if len(errs) != 1 || !errors.Is(errs[0], context.Canceled) {
		t.Fatalf("errs = %v", errs)
	}
	if !slices.Equal(vals, ints(len(vals))) || len(vals) > 51 {
		t.Fatalf("delivered %d values after cancelling at 50: %v", len(vals), vals)
	}
	if !src.closed.Load() {
		t.Fatal("upstream not cleaned up")
	}
}

func TestMapConcurrentEarlyStop(t *testing.T) {
	// Calls past the first few block until cancelled, so the traversal can
	// only return if stopping the consumer cancels and waits for them.
	blockLate := func(ctx context.Context, v int) (int, error) {
		if v >= 3 {
			<-ctx.Done()
			return 0, ctx.Err()
		}
		return v, nil
	}
	stops := map[string]func(Stream[int]) ([]int, error){
		"First": func(s Stream[int]) ([]int, error) {
			v, _, err := s.First(t.Context())
			return []int{v}, err
		},
		"Limit": func(s Stream[int]) ([]int, error) { return s.Limit(3).Collect(t.Context()) },
		"break": func(s Stream[int]) ([]int, error) {
			var out []int
			for v, err := range s.Seq(t.Context()) {
				if err != nil {
					return nil, err
				}
				if out = append(out, v); len(out) == 2 {
					break
				}
			}
			return out, nil
		},
	}
	for name, stop := range stops {
		for _, ordered := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/ordered=%v", name, ordered), func(t *testing.T) {
				defer noLeaks(t)()
				src := &naturals{}
				s := src.stream().MapConcurrent(4, blockLate)
				if !ordered {
					s = src.stream().MapConcurrentUnordered(4, blockLate)
				}
				got, err := stop(s)
				if err != nil || !isSubMultiset(got, []int{0, 1, 2}) {
					t.Fatalf("got %v, %v", got, err)
				}
				if ordered && !slices.Equal(got, ints(len(got))) {
					t.Fatalf("out of order: %v", got)
				}
				if !src.closed.Load() {
					t.Fatal("upstream not cleaned up before the traversal returned")
				}
			})
		}
	}
}

func TestMapConcurrentPanics(t *testing.T) {
	for _, ordered := range []bool{true, false} {
		conc := func(s Stream[int], f func(context.Context, int) (int, error)) Stream[int] {
			if ordered {
				return s.MapConcurrent(3, f)
			}
			return s.MapConcurrentUnordered(3, f)
		}
		identity := func(_ context.Context, v int) (int, error) { return v, nil }
		cases := map[string]Stream[int]{
			"in callback": conc(From(ints(100)), func(_ context.Context, v int) (int, error) {
				if v == 7 {
					panic("boom")
				}
				return v, nil
			}),
			"upstream": conc(From(ints(100)).PeekValue(func(v int) {
				if v == 7 {
					panic("boom")
				}
			}), identity),
			"downstream": conc(From(ints(100)), identity).PeekValue(func(v int) {
				if v == 7 {
					panic("boom")
				}
			}),
		}
		for name, s := range cases {
			t.Run(fmt.Sprintf("%s/ordered=%v", name, ordered), func(t *testing.T) {
				defer noLeaks(t)()
				mustPanic(t, "boom", func() { _, _ = s.Collect(t.Context()) })
			})
		}
	}
}

func TestConcurrencyLimitMustBePositive(t *testing.T) {
	const msg = "stream: concurrency limit must be positive"
	identity := func(_ context.Context, v int) (int, error) { return v, nil }
	mustPanic(t, msg, func() { Of(1).MapConcurrent(0, identity) })
	mustPanic(t, msg, func() { Of(1).MapConcurrentUnordered(-1, identity) })
	mustPanic(t, msg, func() {
		_ = Of(1).ForEachConcurrent(t.Context(), 0, func(context.Context, int) error { return nil })
	})
}

func TestMapConcurrentChainedAndRetraversed(t *testing.T) {
	defer noLeaks(t)()
	s := From(ints(100)).
		MapConcurrent(3, func(_ context.Context, v int) (int, error) { jitter(v); return v + 1, nil }).
		FilterValue(isEven).
		MapConcurrentUnordered(5, func(_ context.Context, v int) (int, error) { jitter(v); return v * 10, nil }).
		Sorted(cmp.Compare[int])
	want, _ := From(ints(100)).
		MapValue(func(v int) int { return v + 1 }).
		FilterValue(isEven).
		MapValue(func(v int) int { return v * 10 }).
		Collect(t.Context())
	for range 3 {
		got, err := s.Collect(t.Context())
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("got %v, %v", got, err)
		}
	}
}

func TestForEachConcurrent(t *testing.T) {
	defer noLeaks(t)()
	var sum atomic.Int64
	err := From(ints(1000)).ForEachConcurrent(t.Context(), 8, func(_ context.Context, v int) error {
		sum.Add(int64(v))
		return nil
	})
	if err != nil || sum.Load() != 999*1000/2 {
		t.Fatalf("sum=%d err=%v", sum.Load(), err)
	}

	src := &naturals{}
	err = src.stream().ForEachConcurrent(t.Context(), 4, func(_ context.Context, v int) error {
		if v == 10 {
			return errX
		}
		return nil
	})
	if !errors.Is(err, errX) || !src.closed.Load() {
		t.Fatalf("err=%v closed=%v", err, src.closed.Load())
	}

	if err := Of(1).ForEachConcurrent(cancelled(), 2, func(context.Context, int) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("done context: %v", err)
	}
}
