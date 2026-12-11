// Package codec is tinywire's schemaless binary encoding.
//
// The first event of a given structure sends its field names once (a
// "shape"); later events send only values. Integers are sent as the
// difference from the previous event of the same shape, and short strings
// that were seen before as an index into a table. Encoder and Decoder must
// see the same sequence of payloads; a Decoder that starts late is brought up
// to date with a snapshot.
package codec

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"sort"
	"strconv"
	"strings"
)

// Sep joins the keys of a nested field into a path. Keys must not contain it.
const Sep = "\x1f"

const (
	tagDefine   = 1
	tagEvent    = 2
	tagSnapshot = 4

	// Strings up to this many bytes go into the string table.
	tableStrMax = 32
)

// Field kinds, as they appear on the wire.
const (
	kindInt    = 'i'
	kindNumStr = 'n' // a string of decimal digits, sent as an integer
	kindString = 's'
	kindFloat  = 'f'
	kindBool   = 'b'
	kindJSON   = 'j' // anything else JSON can express, sent as JSON text
)

var errMalformed = errors.New("tinywire: malformed payload")

type value struct {
	kind byte
	i    int64
	f    float64
	s    string
}

type shape struct {
	paths []string
	kinds []byte
	prev  []int64 // last integer sent for each field
}

// stringTable is a ring of the most recent short strings.
type stringTable struct {
	ring  []string
	next  uint32
	size  uint32
	index map[string]uint32 // encoder only
}

func (t *stringTable) add(s string) {
	slot := t.next % t.size
	if int(slot) < len(t.ring) {
		if t.index != nil && t.index[t.ring[slot]] == slot {
			delete(t.index, t.ring[slot])
		}
		t.ring[slot] = s
	} else {
		t.ring = append(t.ring, s)
	}
	if t.index != nil {
		t.index[s] = slot
	}
	t.next++
}

func parseNumStr(s string) (int64, bool) {
	if len(s) == 0 || len(s) > 19 || (s[0] == '0' && len(s) > 1) {
		return 0, false
	}
	var n uint64
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, false
		}
		n = n*10 + uint64(s[i]-'0')
	}
	return int64(n), n <= math.MaxInt64
}

func classify(v any) value {
	switch x := v.(type) {
	case string:
		if n, ok := parseNumStr(x); ok {
			return value{kind: kindNumStr, i: n}
		}
		return value{kind: kindString, s: x}
	case int:
		return value{kind: kindInt, i: int64(x)}
	case int32:
		return value{kind: kindInt, i: int64(x)}
	case int64:
		return value{kind: kindInt, i: x}
	case uint32:
		return value{kind: kindInt, i: int64(x)}
	case uint64:
		return value{kind: kindInt, i: int64(x)}
	case float64:
		return value{kind: kindFloat, f: x}
	case bool:
		if x {
			return value{kind: kindBool, i: 1}
		}
		return value{kind: kindBool}
	}
	b, err := json.Marshal(v)
	if err != nil {
		b = []byte("null")
	}
	return value{kind: kindJSON, s: string(b)}
}

type field struct {
	path string
	v    value
}

func flatten(prefix string, m map[string]any, out []field) []field {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if sub, ok := m[k].(map[string]any); ok && len(sub) > 0 {
			out = flatten(prefix+k+Sep, sub, out)
		} else {
			out = append(out, field{prefix + k, classify(m[k])})
		}
	}
	return out
}

func zigzag(v int64) uint64   { return uint64(v<<1) ^ uint64(v>>63) }
func unzigzag(u uint64) int64 { return int64(u>>1) ^ -int64(u&1) }

func appendString(dst []byte, s string) []byte {
	return append(binary.AppendUvarint(dst, uint64(len(s))), s...)
}

// Encoder turns events into payloads.
type Encoder struct {
	strings stringTable
	shapes  []*shape
	byKey   map[string]int
	fields  []field
	key     []byte
}

// NewEncoder returns an encoder whose string table holds tableSize entries.
func NewEncoder(tableSize int) *Encoder {
	return &Encoder{
		strings: stringTable{size: uint32(tableSize), index: map[string]uint32{}},
		byKey:   map[string]int{},
	}
}

func (e *Encoder) shapeOf(dst []byte) (*shape, int, []byte) {
	key := e.key[:0]
	for _, f := range e.fields {
		key = append(append(key, f.path...), 0, f.v.kind)
	}
	e.key = key
	if id, ok := e.byKey[string(key)]; ok {
		return e.shapes[id], id, dst
	}
	sh := &shape{prev: make([]int64, len(e.fields))}
	dst = binary.AppendUvarint(append(dst, tagDefine), uint64(len(e.fields)))
	for _, f := range e.fields {
		sh.paths = append(sh.paths, f.path)
		sh.kinds = append(sh.kinds, f.v.kind)
		dst = append(appendString(dst, f.path), f.v.kind)
	}
	e.shapes = append(e.shapes, sh)
	e.byKey[string(key)] = len(e.shapes) - 1
	return sh, len(e.shapes) - 1, dst
}

// AppendEvent appends the payload for one event to dst.
func (e *Encoder) AppendEvent(dst []byte, event map[string]any) []byte {
	e.fields = flatten("", event, e.fields[:0])
	sh, id, dst := e.shapeOf(dst)
	dst = binary.AppendUvarint(append(dst, tagEvent), uint64(id))
	for j, f := range e.fields {
		switch f.v.kind {
		case kindInt, kindNumStr:
			dst = binary.AppendUvarint(dst, zigzag(f.v.i-sh.prev[j]))
			sh.prev[j] = f.v.i
		case kindFloat:
			dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(f.v.f))
		case kindBool:
			dst = append(dst, byte(f.v.i))
		default:
			dst = e.appendTableString(dst, f.v.s)
		}
	}
	return dst
}

func (e *Encoder) appendTableString(dst []byte, s string) []byte {
	if len(s) <= tableStrMax {
		if slot, ok := e.strings.index[s]; ok {
			return binary.AppendUvarint(dst, uint64(slot)+1)
		}
		e.strings.add(s)
	}
	return appendString(append(dst, 0), s)
}

// AppendSnapshot appends a payload that brings a fresh Decoder up to date.
func (e *Encoder) AppendSnapshot(dst []byte) []byte {
	dst = binary.AppendUvarint(append(dst, tagSnapshot), uint64(len(e.shapes)))
	for _, sh := range e.shapes {
		dst = binary.AppendUvarint(dst, uint64(len(sh.paths)))
		for j, p := range sh.paths {
			dst = append(appendString(dst, p), sh.kinds[j])
			dst = binary.AppendUvarint(dst, zigzag(sh.prev[j]))
		}
	}
	dst = binary.AppendUvarint(dst, uint64(e.strings.next))
	dst = binary.AppendUvarint(dst, uint64(len(e.strings.ring)))
	for _, s := range e.strings.ring {
		dst = appendString(dst, s)
	}
	return dst
}

// reader consumes a payload; after a short read every result is zero and bad is set.
type reader struct {
	p   []byte
	bad bool
}

func (r *reader) byte() byte {
	if len(r.p) == 0 {
		r.bad = true
		return 0
	}
	b := r.p[0]
	r.p = r.p[1:]
	return b
}

func (r *reader) uvarint() uint64 {
	v, n := binary.Uvarint(r.p)
	if n <= 0 {
		r.bad = true
		return 0
	}
	r.p = r.p[n:]
	return v
}

// count reads a number of items that each take at least one byte.
func (r *reader) count() int {
	n := r.uvarint()
	if n > uint64(len(r.p)) {
		r.bad = true
		return 0
	}
	return int(n)
}

func (r *reader) string() string {
	n := r.count()
	s := string(r.p[:n])
	r.p = r.p[n:]
	return s
}

func (r *reader) uint64() uint64 {
	if len(r.p) < 8 {
		r.bad = true
		return 0
	}
	v := binary.LittleEndian.Uint64(r.p)
	r.p = r.p[8:]
	return v
}

// Decoder turns payloads back into events.
type Decoder struct {
	strings stringTable
	shapes  []*shape
}

// NewDecoder returns a decoder for an Encoder created with the same tableSize.
func NewDecoder(tableSize int) *Decoder {
	return &Decoder{strings: stringTable{size: uint32(tableSize)}}
}

func (d *Decoder) tableString(r *reader) string {
	ref := r.uvarint()
	if ref > 0 {
		if ref > uint64(len(d.strings.ring)) {
			r.bad = true
			return ""
		}
		return d.strings.ring[ref-1]
	}
	s := r.string()
	if len(s) <= tableStrMax && !r.bad {
		d.strings.add(s)
	}
	return s
}

func setPath(m map[string]any, path string, v any) {
	for {
		i := strings.Index(path, Sep)
		if i < 0 {
			m[path] = v
			return
		}
		sub, ok := m[path[:i]].(map[string]any)
		if !ok {
			sub = map[string]any{}
			m[path[:i]] = sub
		}
		m, path = sub, path[i+1:]
	}
}

func (d *Decoder) event(r *reader) map[string]any {
	id := r.uvarint()
	if r.bad || id >= uint64(len(d.shapes)) {
		r.bad = true
		return nil
	}
	sh := d.shapes[id]
	m := map[string]any{}
	for j, kind := range sh.kinds {
		var v any
		switch kind {
		case kindInt, kindNumStr:
			sh.prev[j] += unzigzag(r.uvarint())
			if v = sh.prev[j]; kind == kindNumStr {
				v = strconv.FormatInt(sh.prev[j], 10)
			}
		case kindFloat:
			v = math.Float64frombits(r.uint64())
		case kindBool:
			v = r.byte() != 0
		case kindJSON:
			if json.Unmarshal([]byte(d.tableString(r)), &v) != nil {
				r.bad = true
			}
		default:
			v = d.tableString(r)
		}
		setPath(m, sh.paths[j], v)
	}
	return m
}

func (d *Decoder) snapshot(r *reader) {
	d.shapes = make([]*shape, 0, r.count())
	for range cap(d.shapes) {
		sh := &shape{}
		for range r.count() {
			sh.paths = append(sh.paths, r.string())
			sh.kinds = append(sh.kinds, r.byte())
			sh.prev = append(sh.prev, unzigzag(r.uvarint()))
		}
		d.shapes = append(d.shapes, sh)
	}
	d.strings = stringTable{size: d.strings.size, next: uint32(r.uvarint())}
	for range r.count() {
		d.strings.ring = append(d.strings.ring, r.string())
	}
}

// Decode applies one payload and returns the event it carried, if any.
func (d *Decoder) Decode(payload []byte) (map[string]any, error) {
	r := &reader{p: payload}
	var event map[string]any
	for len(r.p) > 0 && !r.bad {
		switch r.byte() {
		case tagDefine:
			sh := &shape{}
			for range r.count() {
				sh.paths = append(sh.paths, r.string())
				sh.kinds = append(sh.kinds, r.byte())
			}
			sh.prev = make([]int64, len(sh.paths))
			d.shapes = append(d.shapes, sh)
		case tagEvent:
			event = d.event(r)
		case tagSnapshot:
			d.snapshot(r)
		default:
			r.bad = true
		}
	}
	if r.bad {
		return nil, errMalformed
	}
	return event, nil
}
