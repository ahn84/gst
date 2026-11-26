package stream

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

var (
	sinkInt   int
	sinkInts  []int
	sinkBytes [][64]byte
	sinkErr   error
)

func ints(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = i
	}
	return out
}

func randomInts(n, cardinality int) []int {
	r := rand.New(rand.NewPCG(1, 2))
	out := make([]int, n)
	for i := range out {
		out[i] = r.IntN(cardinality)
	}
	return out
}

var sizes = []int{100, 10_000, 1_000_000}

// Each benchmark reports elements/s so the stream and direct-loop variants
// can be compared as throughput ratios.
func reportItems(b *testing.B, n int) {
	b.ReportMetric(float64(n)*float64(b.N)/b.Elapsed().Seconds(), "items/s")
}

func BenchmarkFilterMapCount(b *testing.B) {
	for _, n := range sizes {
		in := ints(n)
		b.Run(fmt.Sprintf("stream/n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				sinkInt, sinkErr = From(in).
					FilterValue(isEven).
					MapValue(func(v int) int { return v * 3 }).
					Count(context.Background())
			}
			reportItems(b, n)
		})
		b.Run(fmt.Sprintf("loop/n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				c := 0
				for _, v := range in {
					if isEven(v) {
						sinkInt = v * 3
						c++
					}
				}
				sinkInt = c
			}
			reportItems(b, n)
		})
	}
}

func BenchmarkFilterMapCollect(b *testing.B) {
	const n = 10_000
	in := ints(n)
	b.Run("int/stream", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			sinkInts, sinkErr = From(in).FilterValue(isEven).MapValue(func(v int) int { return v * 3 }).Collect(context.Background())
		}
		reportItems(b, n)
	})
	b.Run("int/loop", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var out []int
			for _, v := range in {
				if isEven(v) {
					out = append(out, v*3)
				}
			}
			sinkInts = out
		}
		reportItems(b, n)
	})
	toBlock := func(v int) [64]byte { return [64]byte{byte(v)} }
	b.Run("64B/stream", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			sinkBytes, sinkErr = From(in).FilterValue(isEven).MapValue(toBlock).Collect(context.Background())
		}
		reportItems(b, n)
	})
	b.Run("64B/loop", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var out [][64]byte
			for _, v := range in {
				if isEven(v) {
					out = append(out, toBlock(v))
				}
			}
			sinkBytes = out
		}
		reportItems(b, n)
	})
}

func BenchmarkLimitEarlyTermination(b *testing.B) {
	in := ints(1_000_000)
	b.ReportAllocs()
	for b.Loop() {
		sinkInts, sinkErr = From(in).Limit(10).Collect(context.Background())
	}
	if len(sinkInts) != 10 {
		b.Fatal(len(sinkInts))
	}
}

func BenchmarkDistinctBy(b *testing.B) {
	const n = 100_000
	for _, card := range []int{16, n} {
		in := randomInts(n, card)
		b.Run(fmt.Sprintf("cardinality=%d", card), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				sinkInt, sinkErr = From(in).DistinctBy(func(v int) int { return v }).Count(context.Background())
			}
			reportItems(b, n)
		})
	}
}

func BenchmarkSorted(b *testing.B) {
	const n = 100_000
	for name, in := range map[string][]int{"random": randomInts(n, n), "presorted": ints(n)} {
		b.Run(name+"/stream", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				sinkInt, sinkErr = From(in).Sorted(cmp.Compare[int]).Count(context.Background())
			}
			reportItems(b, n)
		})
		b.Run(name+"/loop", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				buf := slices.Clone(in)
				slices.SortFunc(buf, cmp.Compare[int])
				sinkInt = len(buf)
			}
			reportItems(b, n)
		})
	}
}

func BenchmarkFlatMap(b *testing.B) {
	const total = 100_000
	for _, child := range []int{4, 10_000} {
		outer := ints(total / child)
		inner := ints(child)
		b.Run(fmt.Sprintf("child=%d", child), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				sinkInt, sinkErr = From(outer).FlatMap(func(int) Stream[int] { return From(inner) }).Count(context.Background())
			}
			reportItems(b, total)
		})
	}
}

func BenchmarkEarlyError(b *testing.B) {
	const n = 100_000
	in := ints(n)
	errBench := errors.New("bench")
	for name, at := range map[string]int{"first": 0, "middle": n / 2, "last": n - 1} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				sinkInts, sinkErr = From(in).Map(func(_ context.Context, v int) (int, error) {
					if v == at {
						return 0, errBench
					}
					return v, nil
				}).Collect(context.Background())
			}
		})
	}
}

// BenchmarkContextKind measures the per-element cancellation check. A
// Background context has a nil Done channel; a cancellable one does not.
func BenchmarkContextKind(b *testing.B) {
	const n = 10_000
	in := ints(n)
	cancellable, cancel := context.WithCancel(context.Background())
	defer cancel()
	for name, ctx := range map[string]context.Context{"background": context.Background(), "cancellable": cancellable} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				sinkInt, sinkErr = From(in).FilterValue(isEven).MapValue(func(v int) int { return v * 3 }).Count(ctx)
			}
			reportItems(b, n)
		})
	}
}

// BenchmarkMapConcurrent compares Map with the concurrent stages for three
// kinds of callback: one that waits (I/O-like), one that computes, and one
// that does nothing, which measures the per-element cost of the machinery.
func BenchmarkMapConcurrent(b *testing.B) {
	ctx := context.Background()
	callbacks := []struct {
		name string
		n    int
		f    func(context.Context, int) (int, error)
	}{
		{"wait100us", 200, func(_ context.Context, v int) (int, error) { time.Sleep(100 * time.Microsecond); return v, nil }},
		{"cpu", 2000, func(_ context.Context, v int) (int, error) {
			h := uint64(v)
			for range 20_000 {
				h = h*6364136223846793005 + 1442695040888963407
			}
			return int(h), nil
		}},
		{"noop", 100_000, func(_ context.Context, v int) (int, error) { return v, nil }},
	}
	for _, cb := range callbacks {
		in := ints(cb.n)
		b.Run(cb.name+"/Map", func(b *testing.B) {
			for b.Loop() {
				sinkInt, sinkErr = From(in).Map(cb.f).Count(ctx)
			}
			reportItems(b, cb.n)
		})
		for _, n := range []int{1, 8, 64} {
			b.Run(fmt.Sprintf("%s/MapConcurrent/n=%d", cb.name, n), func(b *testing.B) {
				for b.Loop() {
					sinkInt, sinkErr = From(in).MapConcurrent(n, cb.f).Count(ctx)
				}
				reportItems(b, cb.n)
			})
			b.Run(fmt.Sprintf("%s/MapConcurrentUnordered/n=%d", cb.name, n), func(b *testing.B) {
				for b.Loop() {
					sinkInt, sinkErr = From(in).MapConcurrentUnordered(n, cb.f).Count(ctx)
				}
				reportItems(b, cb.n)
			})
		}
	}
}
