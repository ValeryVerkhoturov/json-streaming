package jsonstreaming_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	jsonstreaming "github.com/ValeryVerkhoturov/json-streaming/v2"
)

// row is the shared test fixture used across writer, reader, and marshal
// stream tests (all in package jsonstreaming_test).
type row struct {
	ID   int    `json:"id"`
	Name string `json:"name"`
}

// failingWriter fails after `after` bytes have been written.
type failingWriter struct {
	after   int
	written int
}

var errBoom = errors.New("boom")

func (fw *failingWriter) Write(p []byte) (int, error) {
	if fw.written >= fw.after {
		return 0, errBoom
	}
	room := fw.after - fw.written
	if room > len(p) {
		room = len(p)
	}
	fw.written += room
	if room < len(p) {
		return room, errBoom
	}
	return room, nil
}

// discardWriter is an io.Writer that swallows bytes without allocating, so the
// benchmark measures allocations from the library, not from the sink.
type discardWriter struct{}

func (discardWriter) Write(p []byte) (int, error) { return len(p), nil }

func TestRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	sw, err := jsonstreaming.NewStreamWriter(&buf)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		if err := sw.SetRow(row{ID: i, Name: "x"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := sw.Flush(); err != nil {
		t.Fatal(err)
	}

	sr, err := jsonstreaming.NewStreamReader(&buf)
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()

	var got row
	n := 0
	for sr.Next() {
		if err := sr.Decode(&got); err != nil {
			t.Fatal(err)
		}
		if got.ID != n || got.Name != "x" {
			t.Fatalf("row %d: got %+v", n, got)
		}
		n++
	}
	if err := sr.Err(); err != nil {
		t.Fatal(err)
	}
	if n != 100 {
		t.Fatalf("expected 100 rows, got %d", n)
	}
}

func TestWithFieldsProjection(t *testing.T) {
	type wide struct {
		ID     int    `json:"id"`
		Name   string `json:"name"`
		Secret string `json:"secret"`
	}
	var buf bytes.Buffer
	sw, err := jsonstreaming.NewStreamWriter(&buf, jsonstreaming.WithFields("id", "name"))
	if err != nil {
		t.Fatal(err)
	}
	if err := sw.SetRow(wide{ID: 1, Name: "a", Secret: "hidden"}); err != nil {
		t.Fatal(err)
	}
	if err := sw.SetRow(wide{ID: 2, Name: "b", Secret: "nope"}); err != nil {
		t.Fatal(err)
	}
	if err := sw.Flush(); err != nil {
		t.Fatal(err)
	}

	var out []map[string]any
	if err := json.Unmarshal(buf.Bytes(), &out); err != nil {
		t.Fatalf("unmarshal: %v (payload=%q)", err, buf.String())
	}
	if len(out) != 2 {
		t.Fatalf("expected 2 rows, got %d", len(out))
	}
	for i, row := range out {
		if _, ok := row["secret"]; ok {
			t.Errorf("row %d: secret leaked: %v", i, row)
		}
		if _, ok := row["id"]; !ok {
			t.Errorf("row %d: missing id: %v", i, row)
		}
		if _, ok := row["name"]; !ok {
			t.Errorf("row %d: missing name: %v", i, row)
		}
	}
}

func TestWithFieldsNonObjectRows(t *testing.T) {
	var buf bytes.Buffer
	sw, err := jsonstreaming.NewStreamWriter(&buf, jsonstreaming.WithFields("id"))
	if err != nil {
		t.Fatal(err)
	}
	// Non-object rows have no top-level keys to filter and pass through as-is.
	if err := sw.SetRow(42); err != nil {
		t.Fatal(err)
	}
	if err := sw.SetRow("plain"); err != nil {
		t.Fatal(err)
	}
	if err := sw.Flush(); err != nil {
		t.Fatal(err)
	}
	if got, want := buf.String(), `[42,"plain"]`; got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}

// customObjectRow marshals to a JSON object via a custom marshaler.
type customObjectRow struct {
	Public  int
	Private string
}

func (r customObjectRow) MarshalJSON() ([]byte, error) {
	return []byte(fmt.Sprintf(`{"public":%d,"private":%q}`, r.Public, r.Private)), nil
}

// customScalarRow marshals to a JSON string via a custom marshaler.
type customScalarRow struct{ V int }

func (r customScalarRow) MarshalJSON() ([]byte, error) {
	return []byte(fmt.Sprintf(`"scalar-%d"`, r.V)), nil
}

func TestWithFieldsCustomMarshaler(t *testing.T) {
	var buf bytes.Buffer
	sw, err := jsonstreaming.NewStreamWriter(&buf, jsonstreaming.WithFields("public"))
	if err != nil {
		t.Fatal(err)
	}
	// Custom marshaler returning an object: top-level keys are filtered.
	if err := sw.SetRow(customObjectRow{Public: 7, Private: "secret"}); err != nil {
		t.Fatal(err)
	}
	// Custom marshaler returning a non-object: passes through unchanged.
	if err := sw.SetRow(customScalarRow{V: 3}); err != nil {
		t.Fatal(err)
	}
	if err := sw.Flush(); err != nil {
		t.Fatal(err)
	}
	if got, want := buf.String(), `[{"public":7},"scalar-3"]`; got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}

// escapedKeyRow has a key that json.Marshal always escapes in output
// (control characters are escaped even with HTML escaping off).
type escapedKeyRow struct {
	A int `json:"a\x01b"`
	B int `json:"b"`
}

func TestWithFieldsEscapedKey(t *testing.T) {
	var buf bytes.Buffer
	sw, err := jsonstreaming.NewStreamWriter(&buf, jsonstreaming.WithFields("a\x01b"))
	if err != nil {
		t.Fatal(err)
	}
	if err := sw.SetRow(escapedKeyRow{A: 1, B: 2}); err != nil {
		t.Fatal(err)
	}
	if err := sw.Flush(); err != nil {
		t.Fatal(err)
	}
	if got, want := buf.String(), `[{"a\u0001b":1}]`; got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}
func TestCountAndIndex(t *testing.T) {
	var buf bytes.Buffer
	sw, err := jsonstreaming.NewStreamWriter(&buf)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := sw.SetRow(row{ID: i}); err != nil {
			t.Fatal(err)
		}
	}
	if got := sw.Count(); got != 3 {
		t.Fatalf("Count: expected 3, got %d", got)
	}
	if err := sw.Flush(); err != nil {
		t.Fatal(err)
	}

	sr, err := jsonstreaming.NewStreamReader(&buf)
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()

	var got row
	for sr.Next() {
		if err := sr.Decode(&got); err != nil {
			t.Fatal(err)
		}
	}
	if got := sr.Index(); got != 3 {
		t.Fatalf("Index: expected 3, got %d", got)
	}
}

func TestWithBufferSize(t *testing.T) {
	var buf bytes.Buffer
	// Tiny buffer forces multiple flushes to the underlying writer.
	sw, err := jsonstreaming.NewStreamWriter(&buf, jsonstreaming.WithBufferSize(8))
	if err != nil {
		t.Fatal(err)
	}
	// Also verify the "invalid size" branch is a no-op (default preserved).
	sw2, err := jsonstreaming.NewStreamWriter(io.Discard, jsonstreaming.WithBufferSize(0))
	if err != nil {
		t.Fatal(err)
	}
	_ = sw2.Flush()

	for i := 0; i < 10; i++ {
		if err := sw.SetRow(row{ID: i, Name: "abcdefghij"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := sw.Flush(); err != nil {
		t.Fatal(err)
	}

	var out []row
	if err := json.Unmarshal(buf.Bytes(), &out); err != nil {
		t.Fatalf("unmarshal: %v (payload=%q)", err, buf.String())
	}
	if len(out) != 10 {
		t.Fatalf("expected 10 rows, got %d", len(out))
	}
}

func TestSetRowAfterFlush(t *testing.T) {
	var buf bytes.Buffer
	sw, err := jsonstreaming.NewStreamWriter(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if err := sw.Flush(); err != nil {
		t.Fatal(err)
	}
	// Flush is idempotent.
	if err := sw.Flush(); err != nil {
		t.Fatalf("second Flush should be no-op, got %v", err)
	}
	if err := sw.SetRow(row{ID: 1}); err == nil {
		t.Fatal("expected error writing after Flush")
	}
}

func TestSetRowAfterError(t *testing.T) {
	// bufSize:1 forces the '[' write to reach the sink immediately, so a
	// subsequent SetRow will trigger a flush that fails.
	fw := &failingWriter{after: 1}
	sw, err := jsonstreaming.NewStreamWriter(fw, jsonstreaming.WithBufferSize(1))
	if err != nil {
		t.Fatalf("expected NewStreamWriter to succeed, got %v", err)
	}
	// First SetRow should fail because the sink refuses further writes.
	firstErr := sw.SetRow(row{ID: 1, Name: strings.Repeat("x", 32)})
	if firstErr == nil {
		t.Fatal("expected first SetRow to fail")
	}
	// A subsequent SetRow returns the sticky error.
	if err := sw.SetRow(row{ID: 2}); err == nil {
		t.Fatal("expected sticky error on second SetRow")
	}
	// Flush also returns the sticky error.
	if err := sw.Flush(); err == nil {
		t.Fatal("expected sticky error on Flush")
	}
}

func TestAbortAppendsMarker(t *testing.T) {
	var buf bytes.Buffer
	sw, err := jsonstreaming.NewStreamWriter(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if err := sw.SetRow(row{ID: 1, Name: "a"}); err != nil {
		t.Fatal(err)
	}
	if err := sw.SetRow(row{ID: 2, Name: "b"}); err != nil {
		t.Fatal(err)
	}
	if err := sw.Abort("Timeout"); err != nil {
		t.Fatal(err)
	}
	got := buf.String()
	if !strings.HasSuffix(strings.TrimRight(got, "\n"), "Timeout") {
		t.Fatalf("expected trailing Timeout marker, got %q", got)
	}
	if !strings.HasPrefix(got, "[") {
		t.Fatalf("expected leading '[', got %q", got)
	}
	// Abort is idempotent; a second call is a no-op.
	if err := sw.Abort("Timeout"); err != nil {
		t.Fatalf("expected idempotent Abort, got %v", err)
	}
	// After Abort, SetRow errors and Flush is a no-op.
	if err := sw.SetRow(row{ID: 3}); err == nil {
		t.Fatal("expected error on SetRow after Abort")
	}
	if err := sw.Flush(); err != nil {
		t.Fatalf("expected no-op Flush after Abort, got %v", err)
	}
}

func TestAbortAfterCtxCancel(t *testing.T) {
	// Demonstrates the intended usage: caller watches ctx and calls Abort
	// when the context is done.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var buf bytes.Buffer
	sw, err := jsonstreaming.NewStreamWriter(&buf)
	if err != nil {
		t.Fatal(err)
	}
	source := []row{{ID: 1}, {ID: 2}, {ID: 3}, {ID: 4}, {ID: 5}}
	for i, r := range source {
		if i == 2 {
			cancel() // simulate a signal arriving mid-stream
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			if err := sw.Abort("Timeout"); err != nil {
				t.Fatal(err)
			}
			break
		}
		if err := sw.SetRow(r); err != nil {
			t.Fatal(err)
		}
	}
	got := buf.String()
	if !strings.HasSuffix(strings.TrimRight(got, "\n"), "Timeout") {
		t.Fatalf("expected trailing Timeout marker, got %q", got)
	}
	if sw.Count() != 2 {
		t.Fatalf("expected 2 rows written, got %d (%q)", sw.Count(), got)
	}
}

// tagRow exercises tag-driven omission under projection.
type tagRow struct {
	ID    int    `json:"id"`
	Name  string `json:"name,omitempty"`
	Empty string `json:"empty,omitzero"`
}

func TestWithFieldsRespectsTags(t *testing.T) {
	var buf bytes.Buffer
	sw, err := jsonstreaming.NewStreamWriter(&buf, jsonstreaming.WithFields("id", "name", "empty"))
	if err != nil {
		t.Fatal(err)
	}
	if err := sw.SetRow(tagRow{ID: 1}); err != nil {
		t.Fatal(err)
	}
	if err := sw.SetRow(tagRow{ID: 2, Name: "x", Empty: "y"}); err != nil {
		t.Fatal(err)
	}
	if err := sw.Flush(); err != nil {
		t.Fatal(err)
	}
	if got, want := buf.String(), `[{"id":1},{"id":2,"name":"x","empty":"y"}]`; got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}

func TestOutputContainsNoNewlines(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []jsonstreaming.WriterOption
	}{
		{"plain", nil},
		{"projected", []jsonstreaming.WriterOption{jsonstreaming.WithFields("id")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			sw, err := jsonstreaming.NewStreamWriter(&buf, tc.opts...)
			if err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 3; i++ {
				if err := sw.SetRow(row{ID: i, Name: "x"}); err != nil {
					t.Fatal(err)
				}
			}
			if err := sw.Flush(); err != nil {
				t.Fatal(err)
			}
			if bytes.ContainsRune(buf.Bytes(), '\n') {
				t.Fatalf("output contains a newline: %q", buf.String())
			}
		})
	}
}

func TestOutputIsValidJSONArray(t *testing.T) {
	var buf bytes.Buffer
	sw, _ := jsonstreaming.NewStreamWriter(&buf)
	for i := 0; i < 3; i++ {
		_ = sw.SetRow(row{ID: i, Name: "n"})
	}
	_ = sw.Flush()

	var out []row
	if err := json.Unmarshal(buf.Bytes(), &out); err != nil {
		t.Fatalf("unmarshal: %v (payload=%q)", err, buf.String())
	}
	if len(out) != 3 {
		t.Fatalf("expected 3, got %d", len(out))
	}
}

// wideRow gives the projection real work: ten fields, kept down to two.
type wideRow struct {
	F0 string `json:"f0"`
	F1 int    `json:"f1"`
	F2 string `json:"f2"`
	F3 int    `json:"f3"`
	F4 string `json:"f4"`
	F5 int    `json:"f5"`
	F6 string `json:"f6"`
	F7 int    `json:"f7"`
	F8 string `json:"f8"`
	F9 int    `json:"f9"`
}

// benchSetRow measures the write path with and without field projection.
func benchSetRow(b *testing.B, v any, opts ...jsonstreaming.WriterOption) {
	sw, err := jsonstreaming.NewStreamWriter(discardWriter{}, opts...)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := sw.SetRow(v); err != nil {
			b.Fatal(err)
		}
	}
	_ = sw.Flush()
}

func BenchmarkWriteProjected(b *testing.B) {
	narrow := row{ID: 1, Name: "item"}
	wide := wideRow{F0: "x", F1: 1, F2: "x", F3: 2, F4: "x", F5: 3, F6: "x", F7: 4, F8: "x", F9: 5}
	big := row{ID: 1, Name: strings.Repeat("x", 4096)}

	b.Run("narrow/plain", func(b *testing.B) { benchSetRow(b, &narrow) })
	b.Run("narrow/projected", func(b *testing.B) {
		benchSetRow(b, &narrow, jsonstreaming.WithFields("id"))
	})
	b.Run("wide/plain", func(b *testing.B) { benchSetRow(b, &wide) })
	b.Run("wide/projected", func(b *testing.B) {
		benchSetRow(b, &wide, jsonstreaming.WithFields("f0", "f1"))
	})
	b.Run("big/plain", func(b *testing.B) { benchSetRow(b, &big) })
	b.Run("big/projected", func(b *testing.B) {
		benchSetRow(b, &big, jsonstreaming.WithFields("name"))
	})
}

func BenchmarkWriteConstantAlloc(b *testing.B) {
	sw, err := jsonstreaming.NewStreamWriter(discardWriter{})
	if err != nil {
		b.Fatal(err)
	}
	r := row{Name: "item"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.ID = i
		if err := sw.SetRow(&r); err != nil {
			b.Fatal(err)
		}
	}
	_ = sw.Flush()
}
