package jsonstreaming_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"runtime"
	"testing"
	"time"

	jsonstreaming "github.com/ValeryVerkhoturov/json-streaming/v2"
)

func TestMarshalStream(t *testing.T) {
	type resp struct {
		Status string     `json:"status"`
		Rows   <-chan row `json:"rows"`
		Total  int        `json:"total"`
	}
	ch := make(chan row, 3)
	ch <- row{ID: 1, Name: "a"}
	ch <- row{ID: 2, Name: "b"}
	ch <- row{ID: 3, Name: "c"}
	close(ch)

	var buf bytes.Buffer
	if err := jsonstreaming.NewMarshaler().MarshalStream(t.Context(), &buf, resp{Status: "ok", Rows: ch, Total: 3}); err != nil {
		t.Fatal(err)
	}

	var out struct {
		Status string `json:"status"`
		Rows   []row  `json:"rows"`
		Total  int    `json:"total"`
	}
	if err := json.Unmarshal(buf.Bytes(), &out); err != nil {
		t.Fatalf("unmarshal: %v (payload=%q)", err, buf.String())
	}
	if out.Status != "ok" || out.Total != 3 || len(out.Rows) != 3 {
		t.Fatalf("unexpected: %+v", out)
	}
	if out.Rows[0] != (row{ID: 1, Name: "a"}) || out.Rows[2] != (row{ID: 3, Name: "c"}) {
		t.Fatalf("rows mismatch: %+v", out.Rows)
	}
}

func TestMarshalStreamMultipleChannels(t *testing.T) {
	type resp struct {
		Users <-chan row `json:"users"`
		Meta  string     `json:"meta"`
		Logs  <-chan row `json:"logs"`
	}
	users := make(chan row, 2)
	users <- row{ID: 1, Name: "u1"}
	users <- row{ID: 2, Name: "u2"}
	close(users)

	logs := make(chan row, 2)
	logs <- row{ID: 10, Name: "l1"}
	logs <- row{ID: 20, Name: "l2"}
	close(logs)

	var buf bytes.Buffer
	if err := jsonstreaming.NewMarshaler().MarshalStream(t.Context(), &buf, resp{
		Users: users,
		Meta:  "hi",
		Logs:  logs,
	}); err != nil {
		t.Fatal(err)
	}

	var out struct {
		Users []row  `json:"users"`
		Meta  string `json:"meta"`
		Logs  []row  `json:"logs"`
	}
	if err := json.Unmarshal(buf.Bytes(), &out); err != nil {
		t.Fatalf("unmarshal: %v (payload=%q)", err, buf.String())
	}
	if len(out.Users) != 2 || out.Users[1].Name != "u2" {
		t.Fatalf("users: %+v", out.Users)
	}
	if out.Meta != "hi" {
		t.Fatalf("meta: %q", out.Meta)
	}
	if len(out.Logs) != 2 || out.Logs[0].ID != 10 {
		t.Fatalf("logs: %+v", out.Logs)
	}
}

func TestMarshalStreamNilChannel(t *testing.T) {
	type resp struct {
		Rows <-chan row `json:"rows"`
	}
	var buf bytes.Buffer
	if err := jsonstreaming.NewMarshaler().MarshalStream(t.Context(), &buf, resp{Rows: nil}); err != nil {
		t.Fatal(err)
	}
	if got := buf.String(); got != `{"rows":[]}` {
		t.Fatalf("expected empty array, got %q", got)
	}
}

func TestMarshalStreamTagOptions(t *testing.T) {
	type resp struct {
		Keep    string `json:"keep"`
		Rename  string `json:"renamed"`
		Skip    string `json:"-"`
		Omit    string `json:"omit,omitempty"`
		Present string `json:"present,omitempty"`
	}
	var buf bytes.Buffer
	if err := jsonstreaming.NewMarshaler().MarshalStream(t.Context(), &buf, resp{Keep: "k", Rename: "r", Skip: "s", Present: "p"}); err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err := json.Unmarshal(buf.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if _, ok := out["Skip"]; ok {
		t.Error(`"-" tag should skip field`)
	}
	if _, ok := out["omit"]; ok {
		t.Error("omitempty on zero value should skip")
	}
	if out["keep"] != "k" || out["renamed"] != "r" || out["present"] != "p" {
		t.Fatalf("unexpected: %+v", out)
	}
}

func TestMarshalStreamRejectsNonStruct(t *testing.T) {
	if err := jsonstreaming.NewMarshaler().MarshalStream(t.Context(), io.Discard, 42); err == nil {
		t.Fatal("expected error for non-struct")
	}
}

// TestMarshalerWithBufferSize exercises the struct/method form and its
// buffer-size option: a tiny buffer forces multiple flushes to the sink.
func TestMarshalerWithBufferSize(t *testing.T) {
	type resp struct {
		Rows <-chan row `json:"rows"`
	}
	ch := make(chan row, 8)
	for i := 0; i < 8; i++ {
		ch <- row{ID: i, Name: "abcdefghij"}
	}
	close(ch)

	m := jsonstreaming.NewMarshaler(jsonstreaming.WithMarshalerBufferSize(8))
	var buf bytes.Buffer
	if err := m.MarshalStream(t.Context(), &buf, resp{Rows: ch}); err != nil {
		t.Fatal(err)
	}

	var out struct {
		Rows []row `json:"rows"`
	}
	if err := json.Unmarshal(buf.Bytes(), &out); err != nil {
		t.Fatalf("unmarshal: %v (payload=%q)", err, buf.String())
	}
	if len(out.Rows) != 8 {
		t.Fatalf("expected 8 rows, got %d (%q)", len(out.Rows), buf.String())
	}
}

// TestMarshalStreamCancelsStalledProducer verifies that a stalled producer
// (channel never receives, never closes) is preempted when ctx is cancelled.
// Without ctx wiring this would hang forever.
func TestMarshalStreamCancelsStalledProducer(t *testing.T) {
	type resp struct {
		Rows <-chan row `json:"rows"`
	}
	ch := make(chan row) // no sender, no close — reflect.Recv would block forever
	ctx, cancel := context.WithCancel(t.Context())

	done := make(chan error, 1)
	go func() {
		done <- jsonstreaming.NewMarshaler().MarshalStream(ctx, io.Discard, resp{Rows: ch})
	}()

	// Give the goroutine a beat to reach the receive.
	time.Sleep(20 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("MarshalStream did not return after cancel")
	}
}

// TestMarshalStreamNoGoroutineLeak drives MarshalStream through many happy-path
// cycles and asserts the goroutine count returns to baseline. Catches leaks
// caused by the library spawning workers it forgets to reap.
func TestMarshalStreamNoGoroutineLeak(t *testing.T) {
	type resp struct {
		Rows <-chan row `json:"rows"`
	}
	baseline := runtime.NumGoroutine()

	for i := 0; i < 200; i++ {
		ch := make(chan row, 4)
		for j := 0; j < 4; j++ {
			ch <- row{ID: j}
		}
		close(ch)
		if err := jsonstreaming.NewMarshaler().MarshalStream(t.Context(), io.Discard, resp{Rows: ch}); err != nil {
			t.Fatal(err)
		}
	}

	// Give the runtime a moment to reap anything transient.
	for i := 0; i < 20; i++ {
		if runtime.NumGoroutine() <= baseline {
			break
		}
		runtime.Gosched()
		time.Sleep(5 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > baseline {
		t.Fatalf("goroutine leak: baseline=%d after=%d", baseline, got)
	}
}

// TestMarshalStreamCancelStopsProducer verifies the pattern the README
// recommends: producer watches ctx.Done() so cancelling MarshalStream
// unblocks and reaps the producer goroutine. If MarshalStream itself retained
// the channel or held a goroutine, the count would drift up.
func TestMarshalStreamCancelStopsProducer(t *testing.T) {
	type resp struct {
		Rows <-chan row `json:"rows"`
	}
	baseline := runtime.NumGoroutine()

	for i := 0; i < 50; i++ {
		ctx, cancel := context.WithCancel(t.Context())
		ch := make(chan row)

		go func() {
			defer close(ch)
			for j := 0; ; j++ {
				select {
				case <-ctx.Done():
					return
				case ch <- row{ID: j}:
				}
			}
		}()

		// Consume a bit, then cancel mid-stream.
		go func() {
			time.Sleep(2 * time.Millisecond)
			cancel()
		}()

		err := jsonstreaming.NewMarshaler().MarshalStream(ctx, io.Discard, resp{Rows: ch})
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("unexpected error: %v", err)
		}
		cancel() // idempotent
	}

	for i := 0; i < 40; i++ {
		if runtime.NumGoroutine() <= baseline {
			break
		}
		runtime.Gosched()
		time.Sleep(10 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > baseline+1 {
		t.Fatalf("goroutine leak: baseline=%d after=%d", baseline, got)
	}
}

func TestMarshalStreamNestedStructChannel(t *testing.T) {
	type payload struct {
		Status string     `json:"status"`
		Rows   <-chan row `json:"rows"`
		Total  int        `json:"total"`
	}
	type resp struct {
		Data payload `json:"data"`
	}
	ch := make(chan row, 2)
	ch <- row{ID: 1}
	ch <- row{ID: 2}
	close(ch)

	var buf bytes.Buffer
	if err := jsonstreaming.NewMarshaler().MarshalStream(t.Context(), &buf,
		resp{Data: payload{Status: "ok", Rows: ch, Total: 2}}); err != nil {
		t.Fatal(err)
	}

	var out struct {
		Data struct {
			Status string `json:"status"`
			Rows   []row  `json:"rows"`
			Total  int    `json:"total"`
		} `json:"data"`
	}
	if err := json.Unmarshal(buf.Bytes(), &out); err != nil {
		t.Fatalf("unmarshal: %v (payload=%q)", err, buf.String())
	}
	if out.Data.Status != "ok" {
		t.Fatalf("status: %q", out.Data.Status)
	}
	if out.Data.Total != 2 {
		t.Fatalf("total: %d", out.Data.Total)
	}
	if len(out.Data.Rows) != 2 {
		t.Fatalf("rows len: %d", len(out.Data.Rows))
	}
	if out.Data.Rows[0].ID != 1 {
		t.Fatalf("rows[0].ID: %d", out.Data.Rows[0].ID)
	}
	if out.Data.Rows[1].ID != 2 {
		t.Fatalf("rows[1].ID: %d", out.Data.Rows[1].ID)
	}
}

func TestMarshalStreamNestedPointerToStructChannel(t *testing.T) {
	type payload struct {
		Rows <-chan row `json:"rows"`
	}
	type resp struct {
		Data *payload `json:"data"`
		Nil  *payload `json:"nil"`
	}
	ch := make(chan row, 1)
	ch <- row{ID: 42, Name: "n"}
	close(ch)

	var buf bytes.Buffer
	if err := jsonstreaming.NewMarshaler().MarshalStream(t.Context(), &buf,
		resp{Data: &payload{Rows: ch}, Nil: nil}); err != nil {
		t.Fatal(err)
	}

	var out struct {
		Data struct {
			Rows []row `json:"rows"`
		} `json:"data"`
		Nil *struct{} `json:"nil"`
	}
	if err := json.Unmarshal(buf.Bytes(), &out); err != nil {
		t.Fatalf("unmarshal: %v (payload=%q)", err, buf.String())
	}
	if len(out.Data.Rows) != 1 {
		t.Fatalf("rows len: %d", len(out.Data.Rows))
	}
	if out.Data.Rows[0].ID != 42 {
		t.Fatalf("rows[0].ID: %d", out.Data.Rows[0].ID)
	}
	if out.Nil != nil {
		t.Fatalf("nil field: %+v", out.Nil)
	}
}

// TestMarshalStreamCancelsPreCall confirms a cancelled ctx is rejected at
// entry, before any work.
func TestMarshalStreamCancelsPreCall(t *testing.T) {
	type resp struct {
		Rows <-chan row `json:"rows"`
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := jsonstreaming.NewMarshaler().MarshalStream(ctx, io.Discard, resp{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

// TestMarshalStreamEmbeddedPromotion checks that anonymous struct fields are
// inlined like stdlib encoding/json, and that a channel inside an embedded
// struct still streams.
func TestMarshalStreamEmbeddedPromotion(t *testing.T) {
	type base struct {
		ID   int        `json:"id"`
		Rows <-chan row `json:"rows"`
	}
	type resp struct {
		base
		Status string `json:"status"`
	}
	ch := make(chan row, 2)
	ch <- row{ID: 1}
	ch <- row{ID: 2}
	close(ch)

	var buf bytes.Buffer
	if err := jsonstreaming.NewMarshaler().MarshalStream(t.Context(), &buf,
		resp{base: base{ID: 7, Rows: ch}, Status: "ok"}); err != nil {
		t.Fatal(err)
	}
	if got, want := buf.String(), `{"id":7,"rows":[{"id":1,"name":""},{"id":2,"name":""}],"status":"ok"}`; got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}

// TestMarshalStreamEmbeddedConflicts checks stdlib's dominant-field rule: a
// shallower field shadows a same-named deeper one, and a same-depth conflict
// drops the name unless exactly one candidate is tagged.
func TestMarshalStreamEmbeddedConflicts(t *testing.T) {
	// Same-depth conflict via reflect.StructOf: a literal type with two
	// embedded `json:"foo"` fields would trip go vet's structtag check.
	deepA := reflect.TypeOf(struct {
		Foo int `json:"foo"`
	}{})
	deepB := reflect.TypeOf(struct {
		Foo string `json:"foo"`
	}{})
	conflictT := reflect.StructOf([]reflect.StructField{
		{Name: "A", Type: deepA, Anonymous: true},
		{Name: "B", Type: deepB, Anonymous: true},
	})
	cv := reflect.New(conflictT).Elem()
	cv.Field(0).Field(0).SetInt(1)
	cv.Field(1).Field(0).SetString("s")

	var buf bytes.Buffer
	if err := jsonstreaming.NewMarshaler().MarshalStream(t.Context(), &buf, cv.Interface()); err != nil {
		t.Fatal(err)
	}
	if got := buf.String(); got != `{}` {
		t.Fatalf("same-depth conflict should drop the name, got %s", got)
	}

	type deepC struct {
		Foo int `json:"foo"`
	}
	type shadow struct {
		deepC
		Foo bool `json:"foo"`
	}
	buf.Reset()
	if err := jsonstreaming.NewMarshaler().MarshalStream(t.Context(), &buf,
		shadow{deepC: deepC{Foo: 1}, Foo: true}); err != nil {
		t.Fatal(err)
	}
	if got := buf.String(); got != `{"foo":true}` {
		t.Fatalf("shallower field should shadow, got %s", got)
	}

	type taggedB struct {
		deepC
		Foo string `json:"foo"`
	}
	buf.Reset()
	if err := jsonstreaming.NewMarshaler().MarshalStream(t.Context(), &buf,
		taggedB{deepC: deepC{Foo: 1}, Foo: "s"}); err != nil {
		t.Fatal(err)
	}
	if got := buf.String(); got != `{"foo":"s"}` {
		t.Fatalf("got %s", got)
	}
}

// TestMarshalStreamEmbeddedNilPointer checks that promoted fields behind a
// nil embedded pointer are skipped (stdlib behavior) instead of panicking.
func TestMarshalStreamEmbeddedNilPointer(t *testing.T) {
	type inner struct {
		X int `json:"x"`
	}
	type resp struct {
		*inner
		Y int `json:"y"`
	}
	var buf bytes.Buffer
	if err := jsonstreaming.NewMarshaler().MarshalStream(t.Context(), &buf, resp{Y: 2}); err != nil {
		t.Fatal(err)
	}
	if got := buf.String(); got != `{"y":2}` {
		t.Fatalf("got %s", got)
	}
}

// TestMarshalStreamEmbeddedTagged checks that an anonymous field with a tag
// name is emitted as a named nested object, not promoted.
func TestMarshalStreamEmbeddedTagged(t *testing.T) {
	type inner struct {
		X int `json:"x"`
	}
	type resp struct {
		inner `json:"inner"`
	}
	var buf bytes.Buffer
	if err := jsonstreaming.NewMarshaler().MarshalStream(t.Context(), &buf, resp{inner: inner{X: 5}}); err != nil {
		t.Fatal(err)
	}
	if got := buf.String(); got != `{"inner":{"x":5}}` {
		t.Fatalf("got %s", got)
	}
}

// TestMarshalStreamCustomMemory exercises WithMarshalerMemory: an isolated
// cache store produces identical output to a Marshaler on the default store.
func TestMarshalStreamCustomMemory(t *testing.T) {
	type resp struct {
		Rows <-chan row `json:"rows"`
	}
	run := func(m *jsonstreaming.Marshaler) string {
		ch := make(chan row, 1)
		ch <- row{ID: 1, Name: "a"}
		close(ch)
		var buf bytes.Buffer
		if err := m.MarshalStream(t.Context(), &buf, resp{Rows: ch}); err != nil {
			t.Fatal(err)
		}
		return buf.String()
	}

	isolated := jsonstreaming.NewMarshaler(jsonstreaming.WithMarshalerMemory(&jsonstreaming.MarshallerMemory{}))
	if got, want := run(isolated), `{"rows":[{"id":1,"name":"a"}]}`; got != want {
		t.Fatalf("isolated memory: got %s, want %s", got, want)
	}
	// Second call hits the warm isolated cache; a fresh default store must agree.
	if got, want := run(isolated), run(jsonstreaming.NewMarshaler()); got != want {
		t.Fatalf("warm isolated %s != default %s", got, want)
	}
}

type zeroByValue struct{ N int }

func (z zeroByValue) IsZero() bool { return z.N == -1 }

type zeroByPointer struct{ N int }

func (z *zeroByPointer) IsZero() bool { return z.N == -2 }

// TestMarshalStreamOmitzeroIsZero covers isZeroValue: a value-receiver
// IsZero decides, then a pointer-receiver IsZero on an addressable field,
// and reflect.Value.IsZero is the fallback when no IsZero method exists.
func TestMarshalStreamOmitzeroIsZero(t *testing.T) {
	type respValue struct {
		C     zeroByValue `json:"c,omitzero"`
		Plain int         `json:"p,omitzero"`
	}
	for _, tc := range []struct {
		in   respValue
		want string
	}{
		{respValue{C: zeroByValue{N: -1}, Plain: 7}, `{"p":7}`},            // IsZero() true drops non-reflect-zero
		{respValue{C: zeroByValue{N: 5}, Plain: 0}, `{"c":{"N":5}}`},       // IsZero() false keeps; reflect zero dropped
		{respValue{C: zeroByValue{N: 0}, Plain: 1}, `{"c":{"N":0},"p":1}`}, // IsZero() false keeps reflect zero too
	} {
		var buf bytes.Buffer
		if err := jsonstreaming.NewMarshaler().MarshalStream(t.Context(), &buf, tc.in); err != nil {
			t.Fatal(err)
		}
		if got := buf.String(); got != tc.want {
			t.Errorf("value receiver: got %s, want %s", got, tc.want)
		}
	}

	type respPointer struct {
		C zeroByPointer `json:"c,omitzero"`
	}
	for _, tc := range []struct {
		in   respPointer
		want string
	}{
		{respPointer{C: zeroByPointer{N: -2}}, `{}`},
		{respPointer{C: zeroByPointer{N: 3}}, `{"c":{"N":3}}`},
	} {
		var buf bytes.Buffer
		if err := jsonstreaming.NewMarshaler().MarshalStream(t.Context(), &buf, &tc.in); err != nil {
			t.Fatal(err)
		}
		if got := buf.String(); got != tc.want {
			t.Errorf("pointer receiver: got %s, want %s", got, tc.want)
		}
	}
}
