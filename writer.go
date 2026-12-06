package jsonstreaming

import (
	"bufio"
	"bytes"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"fmt"
	"io"
)

// DefaultBufferSize is the fixed window of memory the writer holds before
// flushing downstream.
const DefaultBufferSize = 1 << 20 // 1 MiB

// StreamWriter serializes a JSON array to an io.Writer one element at a time.
type StreamWriter struct {
	buf     *bufio.Writer
	fields  map[string]struct{}
	decR    *bytes.Reader
	dec     *jsontext.Decoder
	scratch bytes.Buffer
	proj    []byte
	count   int
	err     error
	started bool
	closed  bool
}

// NewStreamWriter wraps w and writes the opening bracket of a JSON array.
// The internal buffer size defaults to DefaultBufferSize; override with
// WithBufferSize.
func NewStreamWriter(w io.Writer, opts ...WriterOption) (*StreamWriter, error) {
	cfg := writerConfig{bufSize: DefaultBufferSize}
	for _, o := range opts {
		o(&cfg)
	}
	buf := bufio.NewWriterSize(w, cfg.bufSize)

	sw := &StreamWriter{buf: buf}
	if len(cfg.fields) > 0 {
		sw.fields = make(map[string]struct{}, len(cfg.fields))
		for _, f := range cfg.fields {
			sw.fields[f] = struct{}{}
		}
		sw.decR = bytes.NewReader(nil)
		sw.dec = jsontext.NewDecoder(sw.decR)
	}

	if _, err := buf.WriteRune('['); err != nil {
		return nil, err
	}
	return sw, nil
}

// WriterOption configures a StreamWriter.
type WriterOption func(*writerConfig)

type writerConfig struct {
	bufSize int
	fields  []string
}

// WithBufferSize overrides the flush buffer size.
func WithBufferSize(n int) WriterOption {
	return func(c *writerConfig) {
		if n > 0 {
			c.bufSize = n
		}
	}
}

// WithFields projects each SetRow value to only the named top-level JSON
// fields; every other field is dropped. Names must match the JSON key (i.e.
// the struct tag, or the field name if untagged).
//
// Given a row {"id":1,"name":"a","secret":"x"} and WithFields("id","name"):
//
//	{"id":1,"name":"a"}
//
// When set, SetRow marshals the row to a []byte first and rewrites it
// keeping only the selected keys. Buffers and the JSON decoder are reused
// across rows, so steady-state allocations stay near zero.
func WithFields(names ...string) WriterOption {
	return func(c *writerConfig) { c.fields = names }
}

// SetRow encodes v as the next element of the array.
//
// v may be any type accepted by json.Marshal. Reusing the same pointer across
// calls keeps allocations bounded to the largest single element.
func (sw *StreamWriter) SetRow(v any) error {
	if sw.err != nil {
		return sw.err
	}
	if sw.closed {
		return errors.New("jsonstreaming: writer already flushed")
	}
	if sw.started {
		if err := sw.buf.WriteByte(','); err != nil {
			sw.err = err
			return err
		}
	}
	if sw.fields != nil {
		sw.scratch.Reset()
		if err := json.MarshalWrite(&sw.scratch, v); err != nil {
			sw.err = err
			return err
		}
		b, err := sw.projectTopLevelKeys(sw.proj[:0], sw.scratch.Bytes())
		if err != nil {
			sw.err = err
			return err
		}
		sw.proj = b
		if _, err := sw.buf.Write(b); err != nil {
			sw.err = err
			return err
		}
	} else {
		if err := json.MarshalWrite(sw.buf, v); err != nil {
			sw.err = err
			return err
		}
	}
	sw.started = true
	sw.count++
	return nil
}

// projectTopLevelKeys appends to dst a rewrite of the marshaled JSON object
// b keeping only the top-level keys in sw.fields, preserving their original
// order. Non-object input is appended unchanged. Kept entries are spliced
// verbatim from b: b is always compact output from json.MarshalWrite, so the
// span around a key and its value is exactly "key":value.
func (sw *StreamWriter) projectTopLevelKeys(dst, b []byte) ([]byte, error) {
	if len(b) == 0 || b[0] != '{' {
		return append(dst, b...), nil
	}
	sw.decR.Reset(b)
	dec := sw.dec
	dec.Reset(sw.decR)
	if _, err := dec.ReadToken(); err != nil { // consume '{'
		return nil, fmt.Errorf("jsonstreaming: projection: %w", err)
	}
	dst = append(dst, '{')
	first := true
	prevEnd := dec.InputOffset() // after '{'; later iterations sit at the ',' before the next key
	for n := 0; dec.PeekKind() != '}'; n++ {
		start := prevEnd
		if n > 0 {
			start++
		}
		name, err := dec.ReadToken()
		if err != nil {
			return nil, fmt.Errorf("jsonstreaming: projection: %w", err)
		}
		key := name.String()
		if err := dec.SkipValue(); err != nil {
			return nil, fmt.Errorf("jsonstreaming: projection: %w", err)
		}
		prevEnd = dec.InputOffset()
		if _, ok := sw.fields[key]; !ok {
			continue
		}
		if !first {
			dst = append(dst, ',')
		}
		dst = append(dst, b[start:prevEnd]...)
		first = false
	}
	return append(dst, '}'), nil
}

// Flush writes the closing bracket and flushes the buffer downstream. It is
// safe (and idempotent) to call Flush multiple times; subsequent calls are
// no-ops after the first success.
func (sw *StreamWriter) Flush() error {
	if sw.err != nil {
		return sw.err
	}
	if sw.closed {
		return nil
	}
	if err := sw.buf.WriteByte(']'); err != nil {
		sw.err = err
		return err
	}
	if err := sw.buf.Flush(); err != nil {
		sw.err = err
		return err
	}
	sw.closed = true
	return nil
}

// Abort terminates the stream by appending marker verbatim after the last
// written element (no closing bracket, no separator) and flushing the buffer
// downstream. Intended for the "producer cancelled mid-stream" case: the
// caller decides on a marker (e.g. "Timeout") and downstream consumers see a
// truncated array with a recognizable sentinel.
//
// After Abort the writer is closed; subsequent SetRow calls return an error
// and Flush is a no-op. Abort itself is idempotent.
//
// Example, after two rows:
//
//	sw.Abort("Timeout")  // output: [{...},{...}Timeout
func (sw *StreamWriter) Abort(marker string) error {
	if sw.err != nil {
		return sw.err
	}
	if sw.closed {
		return nil
	}
	if _, err := sw.buf.WriteString(marker); err != nil {
		sw.err = err
		return err
	}
	if err := sw.buf.Flush(); err != nil {
		sw.err = err
		return err
	}
	sw.closed = true
	return nil
}

// Count reports how many elements have been written.
func (sw *StreamWriter) Count() int { return sw.count }
