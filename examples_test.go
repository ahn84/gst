package stream_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"iter"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	stream "github.com/ahn84/gst"
)

type User struct {
	Name   string
	Active bool
}

func loadUser(ctx context.Context, path string) (User, error) {
	if err := ctx.Err(); err != nil {
		return User{}, err
	}
	if path == "missing" {
		return User{}, fmt.Errorf("missing user: %s", path)
	}
	return User{Name: path, Active: path != "carol"}, nil
}

// atoi adapts strconv.Atoi to the callback shape Map expects.
func atoi(_ context.Context, s string) (int, error) { return strconv.Atoi(s) }

func Example() {
	ctx := context.Background()
	paths := []string{"bob", "alice", "carol", "bob"}

	names, err := stream.From(paths).
		Map(loadUser).
		FilterValue(func(u User) bool { return u.Active }).
		MapValue(func(u User) string { return u.Name }).
		DistinctBy(func(name string) string { return name }).
		Sorted(cmp.Compare[string]).
		Collect(ctx)
	fmt.Println(names, err)
	// Output: [alice bob] <nil>
}

func Example_failFast() {
	names, err := stream.Of("alice", "missing", "bob").
		Map(loadUser).
		MapValue(func(u User) string { return u.Name }).
		Collect(context.Background())
	fmt.Println(names == nil, err)
	// Output: true missing user: missing
}

func Example_cancellation() {
	ctx, cancel := context.WithCancel(context.Background())
	var seen []int
	err := stream.Of(1, 2, 3, 4).ForEach(ctx, func(_ context.Context, n int) error {
		seen = append(seen, n)
		if n == 2 {
			cancel() // e.g. the caller gave up
		}
		return nil
	})
	fmt.Println(seen, err)
	// Output: [1 2] context canceled
}

func ExampleStream_Seq() {
	for n, err := range stream.Of("1", "2", "x", "4").Map(atoi).Seq(context.Background()) {
		if err != nil {
			fmt.Println("error:", err)
			break
		}
		fmt.Println(n)
	}
	// Output:
	// 1
	// 2
	// error: strconv.Atoi: parsing "x": invalid syntax
}

func ExampleGenerate() {
	// fetchPage stands in for a paginated API call that honors ctx.
	fetchPage := func(ctx context.Context, page int) ([]string, error) {
		pages := [][]string{{"a", "b"}, {"c"}}
		if page >= len(pages) {
			return nil, ctx.Err()
		}
		return pages[page], ctx.Err()
	}
	items := stream.Generate(func(ctx context.Context, yield func(string) bool) error {
		for page := 0; ; page++ {
			batch, err := fetchPage(ctx, page)
			if err != nil || len(batch) == 0 {
				return err
			}
			for _, item := range batch {
				if !yield(item) {
					return nil
				}
			}
		}
	})
	all, err := items.Collect(context.Background())
	fmt.Println(all, err)
	// Output: [a b c] <nil>
}

func ExampleFromSeq() {
	keys := stream.FromSeq(maps.Keys(map[string]int{"b": 2, "a": 1}))
	sorted, _ := keys.Sorted(strings.Compare).Collect(context.Background())
	fmt.Println(sorted)
	// Output: [a b]
}

func ExampleFromSeq2() {
	errStop := errors.New("stop")
	src := func(yield func(int, error) bool) {
		_ = yield(1, nil) && yield(2, nil) && yield(0, errStop) && yield(3, nil)
	}
	for v, err := range stream.FromSeq2(src).Seq(context.Background()) {
		fmt.Println(v, err)
	}
	// Output:
	// 1 <nil>
	// 2 <nil>
	// 0 stop
}

func ExampleStream_FlatMapValue() {
	words, _ := stream.Of("a b", "c").
		FlatMapValue(func(line string) iter.Seq[string] { return strings.FieldsSeq(line) }).
		Collect(context.Background())
	fmt.Println(words)
	// Output: [a b c]
}

func ExampleStream_Limit() {
	naturals := func(yield func(int) bool) {
		for i := 0; ; i++ {
			if !yield(i) {
				return
			}
		}
	}
	firstSquares, _ := stream.FromSeq(naturals).
		MapValue(func(n int) int { return n * n }).
		Limit(4).
		Collect(context.Background())
	fmt.Println(firstSquares)
	// Output: [0 1 4 9]
}

func ExampleStream_Reduce() {
	csv, _ := stream.Of(1, 2, 3).Reduce(context.Background(), "", func(_ context.Context, acc string, n int) (string, error) {
		if acc != "" {
			acc += ","
		}
		return acc + strconv.Itoa(n), nil
	})
	fmt.Println(csv)
	// Output: 1,2,3
}

func ExampleStream_GroupBy() {
	byLen, _ := stream.Of("go", "rust", "c", "zig", "java").GroupBy(context.Background(), func(s string) int { return len(s) })
	for _, k := range slices.Sorted(maps.Keys(byLen)) {
		fmt.Println(k, byLen[k])
	}
	// Output:
	// 1 [c]
	// 2 [go]
	// 3 [zig]
	// 4 [rust java]
}

func ExampleStream_First() {
	v, ok, err := stream.Of(3, 8, 10).FilterValue(func(n int) bool { return n%2 == 0 }).First(context.Background())
	fmt.Println(v, ok, err)
	// Output: 8 true <nil>
}

func ExampleStream_OnErrorResume() {
	vals, err := stream.Of("1", "x", "3").
		Map(atoi).
		OnErrorResume(func(error) stream.Stream[int] { return stream.Of(-1) }).
		Collect(context.Background())
	fmt.Println(vals, err)
	// Output: [1 -1] <nil>
}

func ExampleStream_MapConcurrent() {
	// fetchLen stands in for a slow call, such as an HTTP request.
	fetchLen := func(ctx context.Context, url string) (int, error) {
		select {
		case <-time.After(10 * time.Millisecond):
			return len(url), nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	urls := []string{"a.example", "bb.example", "ccc.example", "dddd.example"}
	// The four calls overlap, and results keep the order of urls.
	lens, err := stream.From(urls).MapConcurrent(4, fetchLen).Collect(context.Background())
	fmt.Println(lens, err)
	// Output: [9 10 11 12] <nil>
}
