package jsonstreaming

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"reflect"

	json "encoding/json/v2"
)

// Marshaler configures how MarshalStream buffers output.
type Marshaler struct {
	bufSize int
	memory  *MarshallerMemory
}

// MarshalerOption customizes a Marshaler at construction time.
type MarshalerOption func(*Marshaler)

// WithMarshalerBufferSize sets the write buffer size used by MarshalStream.
// Values <= 0 are ignored and the default is preserved.
func WithMarshalerBufferSize(n int) MarshalerOption {
	return func(m *Marshaler) {
		if n > 0 {
			m.bufSize = n
		}
	}
}

// WithMarshalerMemory sets the cache store used by MarshalStream. When
// unset, a process-wide shared store is used.
func WithMarshalerMemory(mem *MarshallerMemory) MarshalerOption {
	return func(m *Marshaler) {
		if mem != nil {
			m.memory = mem
		}
	}
}

// NewMarshaler returns a Marshaler configured with the given options.
func NewMarshaler(opts ...MarshalerOption) *Marshaler {
	m := &Marshaler{bufSize: DefaultBufferSize}
	for _, o := range opts {
		o(m)
	}
	return m
}

// MarshalStream writes v as a JSON object to w with streaming semantics for
// channel fields.
//
// v must be a struct or pointer to struct. Each exported field is emitted in
// declaration order using its `json:"..."` tag name (falling back to the field
// name). Fields whose kind is chan (with receive direction) are streamed as a
// JSON array — MarshalStream receives from the channel until it closes and
// emits each value as an array element. Struct-typed fields (or pointers to
// struct) whose type transitively contains a channel are marshaled
// recursively with the same streaming semantics; other values go through
// json.Marshal.
//
// Example:
//
//	type Payload struct {
//	    Status string     `json:"status"`
//	    Rows   <-chan Row `json:"rows"`
//	    Total  int        `json:"total"`
//	}
//	type Response struct {
//	    Data Payload `json:"data"`
//	}
//	ch := make(chan Row)
//	go func() { defer close(ch); ch <- Row{ID: 1}; ch <- Row{ID: 2} }()
//	err := jsonstreaming.NewMarshaler().MarshalStream(ctx, w, Response{Data: Payload{Status: "ok", Rows: ch, Total: 2}})
//	// {"data":{"status":"ok","rows":[{"id":1},{"id":2}],"total":2}}
//
// The `,omitempty` and `,omitzero` tag options are honored. Both skip a field
// whose value is the zero value; `,omitzero` additionally invokes a custom
// `IsZero() bool` method when the field type defines one, matching stdlib
// encoding/json (Go 1.24+) semantics. A nil channel emits an empty array.
//
// Anonymous struct fields (or pointers to struct) without a tag name are
// promoted like stdlib encoding/json: their fields are inlined into the
// parent object, shallower fields shadow deeper ones of the same name, and
// same-depth name conflicts are dropped. Promoted fields reached through a
// nil embedded pointer are skipped.
func (m *Marshaler) MarshalStream(ctx context.Context, w io.Writer, v any) error {
	rv := reflect.ValueOf(v)
	for rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return fmt.Errorf("jsonstreaming: MarshalStream: nil pointer")
		}
		rv = rv.Elem()
	}
	if rv.Kind() != reflect.Struct {
		return fmt.Errorf("jsonstreaming: MarshalStream requires struct, got %s", rv.Kind())
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	sink := &ctxWriter{w: w, ctx: ctx}
	buf := bufio.NewWriterSize(sink, m.bufSize)
	if err := m.writeStruct(ctx, buf, rv); err != nil {
		return err
	}
	return buf.Flush()
}

// sharedMarshallerMemory backs Marshalers created without
// WithMarshalerMemory.
var sharedMarshallerMemory = &MarshallerMemory{}

func (m *Marshaler) mem() *MarshallerMemory {
	if m.memory != nil {
		return m.memory
	}
	return sharedMarshallerMemory
}

// writeStruct emits an rv (a struct value) as a JSON object, streaming any
// channel fields and recursing into struct-typed fields whose type contains
// a channel.
func (m *Marshaler) writeStruct(ctx context.Context, buf *bufio.Writer, rv reflect.Value) error {
	if err := buf.WriteByte('{'); err != nil {
		return err
	}
	meta, err := m.mem().cachedStructMeta(rv.Type())
	if err != nil {
		return err
	}
	first := true
	for _, fm := range meta.fields {
		fv, ok := fieldByIndex(rv, fm.index)
		if !ok {
			continue
		}
		if fm.omitempty && fv.IsZero() {
			continue
		}
		if fm.omitzero {
			if fm.unexported {
				if fv.IsZero() {
					continue
				}
			} else if isZeroValue(fv) {
				continue
			}
		}

		if !first {
			if err := buf.WriteByte(','); err != nil {
				return err
			}
		}
		first = false

		if _, err := buf.Write(fm.prefix); err != nil {
			return err
		}

		switch {
		case fm.isChan:
			if fm.sendOnly {
				return fmt.Errorf("jsonstreaming: field %q: channel is send-only", fm.goName)
			}
			if err := streamChannelArray(ctx, buf, fv); err != nil {
				return err
			}
		case fm.viaStruct:
			nilPtr := false
			for fv.Kind() == reflect.Pointer {
				if fv.IsNil() {
					if _, err := buf.WriteString("null"); err != nil {
						return err
					}
					nilPtr = true
					break
				}
				fv = fv.Elem()
			}
			if nilPtr {
				continue
			}
			if err := m.writeStruct(ctx, buf, fv); err != nil {
				return err
			}
		default:
			if err := json.MarshalWrite(buf, fv.Interface()); err != nil {
				return err
			}
		}
	}
	return buf.WriteByte('}')
}

// MarshalStream is a convenience for NewMarshaler().MarshalStream(ctx, w, v).
func MarshalStream(ctx context.Context, w io.Writer, v any) error {
	return NewMarshaler().MarshalStream(ctx, w, v)
}

func streamChannelArray(ctx context.Context, buf *bufio.Writer, ch reflect.Value) error {
	if err := buf.WriteByte('['); err != nil {
		return err
	}
	if !ch.IsNil() {
		cases := []reflect.SelectCase{
			{Dir: reflect.SelectRecv, Chan: ch},
			{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(ctx.Done())},
		}
		first := true
		for {
			idx, val, ok := reflect.Select(cases)
			if idx == 1 {
				return ctx.Err()
			}
			if !ok {
				break
			}
			if !first {
				if err := buf.WriteByte(','); err != nil {
					return err
				}
			}
			first = false
			if err := json.MarshalWrite(buf, val.Interface()); err != nil {
				return err
			}
		}
	}
	return buf.WriteByte(']')
}

// ctxWriter wraps an io.Writer so every Write call is gated by a context.
type ctxWriter struct {
	w   io.Writer
	ctx context.Context
}

func (c *ctxWriter) Write(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.w.Write(p)
}

// isZeroValue mirrors encoding/json's ,omitzero semantics: if the value's type
// (or its addressable pointer receiver) defines `IsZero() bool`, that method
// decides; otherwise reflect.Value.IsZero applies.
func isZeroValue(v reflect.Value) bool {
	if z, ok := v.Interface().(interface{ IsZero() bool }); ok {
		return z.IsZero()
	}
	if v.CanAddr() {
		if z, ok := v.Addr().Interface().(interface{ IsZero() bool }); ok {
			return z.IsZero()
		}
	}
	return v.IsZero()
}
