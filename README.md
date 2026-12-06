# json-streaming

Streaming read/write for JSON arrays with constant memory usage.

- **Writer** emits an array element-by-element into an `io.Writer` through a fixed-size buffer.
- **Reader** pulls elements one at a time from an `io.Reader` into a caller-owned destination.
- Neither side accumulates elements internally — memory is bounded by the writer's flush buffer and the size of a single JSON element.
- Backed by [`encoding/json/v2`](https://pkg.go.dev/encoding/json/v2) and `encoding/json/jsontext` — zero third-party dependencies.

Comparison of standard library and this library streams.

![](pics/benchmark.png)

## Install

```sh
go get github.com/ValeryVerkhoturov/json-streaming/v2
```

Requires Go 1.27+.

## Writing

Drain rows from a channel into the writer:

```go
// source <-chan Row
sw, err := jsonstreaming.NewStreamWriter(w)
if err != nil {
    return err
}
var row Row
for r := range source {
    row = r
    if err := sw.SetRow(&row); err != nil {
        return err
    }
}
return sw.Flush()
```

Options:

- `WithBufferSize(n int)` — override the flush buffer (default 1 MiB).
- `WithFields(names ...string)` — project each row to only the named top-level JSON fields. Given `{"id":1,"name":"a","secret":"x"}` and `WithFields("id","name")`, emits `{"id":1,"name":"a"}`. Zero steady-state allocs (the scratch buffer and JSON decoder are reused across rows) at ~2-3× the CPU of an unprojected row (see `BenchmarkWriteProjected`).

### With cancellation

`select` lets cancellation preempt a blocked channel receive:

```go
sw, err := jsonstreaming.NewStreamWriter(w)
if err != nil {
    return err
}
var row Row
for {
    select {
    case <-ctx.Done():
        return ctx.Err()
    case r, ok := <-source:
        if !ok {
            return sw.Flush()
        }
        row = r
        if err := sw.SetRow(&row); err != nil {
            return err
        }
    }
}
```

## Reading

Fan decoded rows out to a channel:

```go
// sink chan<- Row
sr, err := jsonstreaming.NewStreamReader(r)
if err != nil {
    return err
}
defer sr.Close()

var row Row
for sr.Next() {
    if err := sr.Decode(&row); err != nil {
        return err
    }
    sink <- row // reusing &row keeps allocations bounded
}
return sr.Err()
```

### With cancellation

`select` on the send preempts a slow consumer:

```go
sr, err := jsonstreaming.NewStreamReader(r)
if err != nil {
    return err
}
defer sr.Close()

var row Row
for sr.Next() {
    if err := sr.Decode(&row); err != nil {
        return err
    }
    select {
    case <-ctx.Done():
        return ctx.Err()
    case sink <- row:
    }
}
return sr.Err()
```

## Memory model

Reusing the same destination pointer across `SetRow` / `Decode` calls keeps per-row work in already-owned memory. The writer never buffers more than `bufSize` bytes before flushing; the reader's internal buffer grows only to the size of the largest single element.
