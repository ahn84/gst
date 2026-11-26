# stream

Lazy, synchronous, error-aware generic streams for Go 1.27+.

```go
import stream "github.com/ahn84/gst"
```

A `Stream[T]` is a recipe for an `iter.Seq2[T, error]`, run with a
`context.Context` supplied by the terminal. Successful elements flow as
`(value, nil)`; a failure flows as `(zero, err)` and ends the stream. Pipelines
are lazy, run on the caller's goroutine, and stop upstream the moment the
consumer stops. The library uses only the standard library. Only the
`...Concurrent` operators create goroutines, and they all exit before the
traversal returns.

## Quick start

```go
names, err := stream.From(paths).
    Map(loadUser).                                       // func(context.Context, string) (User, error)
    FilterValue(func(u User) bool { return u.Active }).
    MapValue(func(u User) string { return u.Name }).
    DistinctBy(func(name string) string { return name }).
    Sorted(cmp.Compare[string]).
    Limit(10).
    Collect(ctx)
if err != nil {
    return err // the first error from loadUser or the source, or ctx.Err()
}
```

Type-changing operators (`Map`, `MapValue`, `FlatMap`, `FlatMapValue`,
`Reduce`, `GroupBy`, `DistinctBy`) are Go 1.27 generic methods. Go allows
generic methods only on concrete types, not in interfaces, so `Stream` is a
struct and there is no fluent stream interface.

Range over a stream directly with `Seq`:

```go
atoi := func(_ context.Context, s string) (int, error) { return strconv.Atoi(s) }
for n, err := range stream.Of("1", "2", "x").Map(atoi).Seq(ctx) {
    if err != nil {
        return err
    }
    fmt.Println(n)
}
```

## API

| Kind | Operations |
| --- | --- |
| Constructors | `From(slice)`, `Of(values...)`, `FromSeq(iter.Seq[T])`, `FromSeq2(iter.Seq2[T, error])`, `Generate(func(ctx, yield) error)` |
| Transform | `Map`, `MapValue`, `FlatMap`, `FlatMapValue`, `Peek`, `PeekValue` |
| Concurrent | `MapConcurrent(n, f)`, `MapConcurrentUnordered(n, f)`, `ForEachConcurrent(ctx, n, f)` |
| Select | `Filter`, `FilterValue`, `Limit`, `Skip`, `TakeWhile` |
| Stateful | `DistinctBy`, `Sorted` |
| Recover | `OnErrorResume` |
| Terminal | `Collect(ctx)`, `Count(ctx)`, `First(ctx)`, `ForEach(ctx, …)`, `Reduce(ctx, …)`, `GroupBy(ctx, …)`, or range over `Seq(ctx)` |

The `...Value` variants take callbacks that cannot fail.

## Context and cancellation

A context belongs to a traversal, not to a stream: you build a pipeline
without one and pass it to the terminal (or `Seq`) that runs it. Every stage
of that traversal sees the same context.

- Callbacks that can fail receive it as their first argument: `Map`,
  `Filter`, `TakeWhile`, `Peek`, `ForEach` and `Reduce`. Callbacks that cannot
  fail (the `...Value` variants, `DistinctBy`, `Sorted`, `GroupBy` keys) do
  not. `FlatMap` and `OnErrorResume` callbacks return streams, which run with
  the traversal's context.
- A terminal called with a context that is already done returns `ctx.Err()`
  without starting the pipeline.
- Cancellation is checked between elements, wherever an element enters the
  pipeline: in each source, in `Sorted` as it emits its buffer, and in
  `FlatMapValue` children. Once the context is done, `ctx.Err()` is delivered
  through the normal fail-fast path and no further element is delivered. A
  callback that runs for a long time must watch the context itself.
- `OnErrorResume` cannot swallow cancellation: if the traversal's context is
  done, the error is passed through without calling the fallback.
- Use `Generate` for a source that needs the context, such as a database
  cursor or a paginated API:

```go
rows := stream.Generate(func(ctx context.Context, yield func(Row) bool) error {
    for page := 0; ; page++ {
        batch, err := client.Fetch(ctx, page)
        if err != nil || len(batch) == 0 {
            return err
        }
        for _, r := range batch {
            if !yield(r) {
                return nil
            }
        }
    }
})
```

With a context that can never be cancelled, such as `context.Background()`,
the check costs one comparison per element. With a cancellable context it is
one `ctx.Err()` call per element, about 2–3 ns. That matters only when the
callbacks themselves are trivial.

## Errors are fail-fast

- The first error, whether from the source, a callback or cancellation, is delivered
  exactly once and ends the traversal. No callback runs and no source element
  is read after it.
- Errors are passed through unwrapped, so `errors.Is` and `errors.As` work.
- `FromSeq2` normalizes sources that misbehave by emitting more after an
  error: everything after the first error is ignored.
- Terminals do not return partial results on failure:

| Terminal | On error returns |
| --- | --- |
| `Collect` | `nil, err` |
| `Count` | `0, err` |
| `First` | `zero, false, err` |
| `ForEach` | `err` (effects of actions already run remain) |
| `Reduce` | `zero R, err`. If the seed is a pointer, map or slice, mutations made before the error remain visible through it. |
| `GroupBy` | `nil, err` |

Panics in callbacks or sources are not recovered.

`OnErrorResume(f)` replaces the rest of the stream with `f(err)` at the
first error. It does not resume the original source.

## Concurrency

`MapConcurrent(n, f)` calls `f` on up to `n` elements at once and delivers
results in upstream order. `MapConcurrentUnordered(n, f)` delivers them as
they finish, so one slow element does not hold back the rest.
`ForEachConcurrent(ctx, n, f)` is the terminal form, with no ordering.

```go
pages, err := stream.From(urls).
    MapConcurrent(16, fetch).        // func(context.Context, string) (Page, error)
    FilterValue(func(p Page) bool { return p.Status == 200 }).
    Collect(ctx)
```

- **Goroutines:** each traversal starts one goroutine that reads upstream and
  `n` that call `f`. All of them have exited, and upstream has been cleaned
  up, before the traversal returns: on completion, error, cancellation,
  panic, or when the consumer stops (`break`, `First`, `Limit`).
- **Read-ahead:** upstream is read at most `2n` elements ahead of what has
  been delivered, so memory stays bounded even when one element is slow.
- **Errors:** the first error in time, from upstream or from any call to `f`,
  wins. It cancels the context of the calls still running, no new call
  starts, and the error is delivered once. Results that were finished but
  not yet delivered are discarded. This replaces the sequential guarantee
  that no callback *runs* after an error with "no callback *starts* after
  it".
- **Panics:** a panic in `f` or upstream is recovered, every goroutine is
  stopped, and the panic is re-raised on the traversal's goroutine with the
  original value, so the process does not crash out of reach of `recover`.
  The original stack trace is lost.
- **Which goroutine:** stages upstream of a concurrent operator run on its
  feeder goroutine, concurrently with the stages downstream. Callbacks on
  both sides that share state must synchronize, and the source must tolerate
  being read from another goroutine.
- **Cost:** about 0.5 µs of overhead per element, so concurrency pays off for
  I/O or for callbacks that take several microseconds or more, not for cheap
  transformations.
- The traversal waits for running calls of `f` to return, so `f` should
  honor its context.

## Streams may be one-shot

A `Stream` is a recipe, not a container. Every terminal operation re-runs
the whole pipeline from the source, including `Peek` side effects.

- `From(slice)` can be traversed repeatedly. The slice is not copied, so
  changes to it are visible.
- Streams over cursors, channels, scanners or stateful generators are usually
  one-shot. A second traversal may yield nothing or fail.
- `DistinctBy` and `Sorted` keep fresh state for each traversal.
- Traversing concurrently is safe only when the source and every callback
  support it.

## Early termination and cleanup

Breaking out of a `range`, `First`, `Limit`, `TakeWhile` and errors all
return through every stage, so `defer` cleanup in your source iterator runs.
`Limit(n)` with `n <= 0` never starts the source. A source that ignores
`yield`'s `false` return breaks the Go iterator protocol, and the library
cannot stop it.

## Memory

| Operation | Memory per traversal |
| --- | --- |
| stateless operators | O(1) |
| `DistinctBy` | O(distinct keys) |
| `Sorted` | O(N), plus O(N log N) time. It reads the entire upstream before yielding anything, so it cannot handle infinite streams, and a later `Limit` saves no work. |
| `Collect`, `GroupBy` | O(N) |

## Development

Requires Go 1.27+. With `GOTOOLCHAIN=auto` (the default), an older `go`
downloads 1.27 automatically.

```sh
go vet ./...
go test -race -cover ./...
go test -run TestLimit ./...                       # a single test
go test -run '^$' -fuzz '^FuzzLimit$' -fuzztime 10s .
go test -run '^$' -bench . -benchmem ./...
```
