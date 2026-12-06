package jsonstreaming

import (
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"

	json "encoding/json/v2"
)

// MarshallerMemory holds the per-type caches MarshalStream builds while
// walking struct types: field plans (tag parsing, name quoting, embedding
// promotion) and channel-detection results. Caches grow as new types are
// seen and are never evicted; callers marshaling many ad-hoc types (e.g.
// built with reflect.StructOf) can swap in a fresh MarshallerMemory to
// release them. The zero value is ready to use and safe for concurrent use.
type MarshallerMemory struct {
	structMeta   sync.Map // map[reflect.Type]*structMeta
	containsChan sync.Map // map[reflect.Type]bool
}

// fieldMeta is the precomputed plan for one emitted struct field.
type fieldMeta struct {
	index      []int
	goName     string
	prefix     []byte // `"jsonname":` pre-quoted
	omitempty  bool
	omitzero   bool
	isChan     bool
	sendOnly   bool
	viaStruct  bool
	unexported bool
}

type structMeta struct {
	fields []fieldMeta
}

// cachedStructMeta returns the field plan for t, building and caching it on
// first use. Build failures are not cached.
func (mem *MarshallerMemory) cachedStructMeta(t reflect.Type) (*structMeta, error) {
	if v, ok := mem.structMeta.Load(t); ok {
		return v.(*structMeta), nil
	}
	sm, err := mem.buildStructMeta(t)
	if err != nil {
		return nil, err
	}
	if actual, loaded := mem.structMeta.LoadOrStore(t, sm); loaded {
		return actual.(*structMeta), nil
	}
	return sm, nil
}

// fieldCandidate is a field found while flattening a struct type, before
// stdlib's dominant-field rule picks the winner for each JSON name.
type fieldCandidate struct {
	fm     fieldMeta
	name   string
	tagged bool
}

// buildStructMeta flattens t's emitted fields, promoting anonymous struct
// (or pointer-to-struct) fields without a tag name like stdlib
// encoding/json: fields are ordered by index path, a shallower field shadows
// same-named deeper ones, and a name shared by several fields at the
// shallowest depth is dropped unless exactly one of them is tagged.
func (mem *MarshallerMemory) buildStructMeta(t reflect.Type) (*structMeta, error) {
	type item struct {
		typ   reflect.Type
		index []int
		seen  map[reflect.Type]bool
	}
	queue := []item{{typ: t, seen: map[reflect.Type]bool{t: true}}}
	var cands []fieldCandidate
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for i := 0; i < cur.typ.NumField(); i++ {
			f := cur.typ.Field(i)
			idx := append(slices.Clone(cur.index), i)
			name, omitempty, omitzero, skip := parseJSONTag(f)
			if skip {
				continue
			}
			if f.Anonymous && name == "" {
				dt := f.Type
				if dt.Kind() == reflect.Pointer {
					dt = dt.Elem()
				}
				if dt.Kind() == reflect.Struct {
					if !cur.seen[dt] {
						seen := maps.Clone(cur.seen)
						seen[dt] = true
						queue = append(queue, item{typ: dt, index: idx, seen: seen})
					}
					continue
				}
			}
			exported := f.IsExported()
			if !exported {
				if name == "" {
					continue
				}
				et := f.Type
				for et.Kind() == reflect.Pointer {
					et = et.Elem()
				}
				if et.Kind() != reflect.Struct {
					continue
				}
			}
			tagged := name != ""
			if name == "" {
				name = f.Name
			}
			fm := fieldMeta{index: idx, goName: f.Name, omitempty: omitempty, omitzero: omitzero, unexported: !exported}
			quoted, err := json.Marshal(name)
			if err != nil {
				return nil, fmt.Errorf("jsonstreaming: quote field name %q: %w", name, err)
			}
			quoted = append(quoted, ':')
			fm.prefix = quoted
			if ft := f.Type; ft.Kind() == reflect.Chan {
				fm.isChan = true
				fm.sendOnly = ft.ChanDir()&reflect.RecvDir == 0
			} else {
				et := ft
				for et.Kind() == reflect.Pointer {
					et = et.Elem()
				}
				if et.Kind() == reflect.Struct && (!exported || mem.typeContainsChan(et)) {
					fm.viaStruct = true
				}
			}
			cands = append(cands, fieldCandidate{fm: fm, name: name, tagged: tagged})
		}
	}

	byName := map[string][]int{}
	var names []string
	for i, c := range cands {
		if _, ok := byName[c.name]; !ok {
			names = append(names, c.name)
		}
		byName[c.name] = append(byName[c.name], i)
	}
	var picked []fieldMeta
nextName:
	for _, name := range names {
		group := byName[name]
		depth := len(cands[group[0]].fm.index)
		level := group[:1]
		for _, i := range group[1:] {
			switch d := len(cands[i].fm.index); {
			case d < depth:
				depth, level = d, []int{i}
			case d == depth:
				level = append(level, i)
			}
		}
		if len(level) > 1 {
			tagged := level[:0]
			for _, i := range level {
				if cands[i].tagged {
					tagged = append(tagged, i)
				}
			}
			if len(tagged) != 1 {
				continue nextName
			}
			level = tagged
		}
		picked = append(picked, cands[level[0]].fm)
	}
	slices.SortFunc(picked, func(a, b fieldMeta) int { return slices.Compare(a.index, b.index) })
	return &structMeta{fields: picked}, nil
}

// fieldByIndex walks an index path like reflect.Value.FieldByIndex but
// reports nil embedded pointers instead of panicking on them.
func fieldByIndex(v reflect.Value, index []int) (reflect.Value, bool) {
	for _, i := range index {
		if v.Kind() == reflect.Pointer {
			if v.IsNil() {
				return reflect.Value{}, false
			}
			v = v.Elem()
		}
		v = v.Field(i)
	}
	return v, true
}

// typeContainsChan reports whether t is, or transitively holds, a chan through
// struct fields and pointer indirection. Slices, maps, arrays, and interfaces
// are treated as opaque: nested channels reached only through them are not
// streamed (json.Marshal would fail on them, which is the same as before).
// Results are memoized since MarshalStream is often called repeatedly with
// the same top-level type.
func (mem *MarshallerMemory) typeContainsChan(t reflect.Type) bool {
	if v, ok := mem.containsChan.Load(t); ok {
		return v.(bool)
	}
	result := typeContainsChanSeen(t, map[reflect.Type]bool{})
	mem.containsChan.Store(t, result)
	return result
}

func typeContainsChanSeen(t reflect.Type, seen map[reflect.Type]bool) bool {
	if seen[t] {
		return false
	}
	seen[t] = true
	switch t.Kind() {
	case reflect.Chan:
		return true
	case reflect.Pointer:
		return typeContainsChanSeen(t.Elem(), seen)
	case reflect.Struct:
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			if !f.IsExported() {
				continue
			}
			if typeContainsChanSeen(f.Type, seen) {
				return true
			}
		}
	}
	return false
}

// parseJSONTag returns the raw `json` tag name ("" when the tag is absent or
// has an empty name), the omitempty/omitzero options, and whether the field
// is skipped via `json:"-"`.
func parseJSONTag(f reflect.StructField) (name string, omitempty, omitzero, skip bool) {
	tag := f.Tag.Get("json")
	if tag == "-" {
		return "", false, false, true
	}
	if tag == "" {
		return "", false, false, false
	}
	parts := strings.Split(tag, ",")
	name = parts[0]
	for _, p := range parts[1:] {
		switch p {
		case "omitempty":
			omitempty = true
		case "omitzero":
			omitzero = true
		}
	}
	return name, omitempty, omitzero, false
}
