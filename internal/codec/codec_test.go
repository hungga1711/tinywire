package codec

import (
	"reflect"
	"testing"
)

func TestRoundTripAndSnapshot(t *testing.T) {
	enc, dec := NewEncoder(4), NewDecoder(4)
	events := []map[string]any{
		{"id": "1100000000000000042", "n": int64(7), "user": map[string]any{"name": "ada", "admin": true}, "score": 1.5},
		{"id": "1100000000000000043", "n": int64(-2), "user": map[string]any{"name": "ada", "admin": false}, "score": 2.5},
		{"list": []any{1.0, "two", nil}, "none": nil, "empty": map[string]any{}, "text": "héllo"},
		{"a": "one", "b": "two", "c": "three", "d": "four", "e": "five", "f": "one"},
	}
	var late *Decoder
	for i, ev := range events {
		if i == 2 {
			late = NewDecoder(4)
			if _, err := late.Decode(enc.AppendSnapshot(nil)); err != nil {
				t.Fatal(err)
			}
		}
		p := enc.AppendEvent(nil, ev)
		for _, d := range []*Decoder{dec, late} {
			if d == nil {
				continue
			}
			got, err := d.Decode(p)
			if err != nil || !reflect.DeepEqual(got, ev) {
				t.Fatalf("event %d: got %v (%v), want %v", i, got, err, ev)
			}
		}
	}
}

func TestMalformed(t *testing.T) {
	if _, err := NewDecoder(8).Decode([]byte{tagEvent, 0}); err == nil {
		t.Fatal("event for an unknown shape was accepted")
	}
	if _, err := NewDecoder(8).Decode([]byte{tagSnapshot, 0xff, 0xff, 0xff, 0x7f}); err == nil {
		t.Fatal("oversized count was accepted")
	}
}
