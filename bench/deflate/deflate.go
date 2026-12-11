// Package deflate is a minimal cgo binding for raw deflate as used by the
// WebSocket permessage-deflate extension: zlib level 6, window bits 15,
// memLevel 8, a sync flush after every message with the trailing
// 00 00 ff ff removed.
package deflate

/*
#cgo LDFLAGS: -l:libz.a
#include <zlib.h>
#include <stdlib.h>

static z_stream* zl_def_new(void) {
  z_stream* s = calloc(1, sizeof(z_stream));
  if (deflateInit2(s, 6, Z_DEFLATED, -15, 8, Z_DEFAULT_STRATEGY) != Z_OK) return NULL;
  return s;
}
static int zl_def(z_stream* s, void* dst, unsigned dcap, void* src, unsigned n, unsigned* produced, int reset) {
  if (reset) deflateReset(s);
  s->next_in = src; s->avail_in = n; s->next_out = dst; s->avail_out = dcap;
  int r = deflate(s, Z_SYNC_FLUSH);
  *produced = dcap - s->avail_out;
  return (r == Z_OK && s->avail_in == 0 && s->avail_out > 0) ? 0 : 1;
}
static z_stream* zl_inf_new(void) {
  z_stream* s = calloc(1, sizeof(z_stream));
  if (inflateInit2(s, -15) != Z_OK) return NULL;
  return s;
}
static int zl_inf(z_stream* s, void* dst, unsigned dcap, void* src, unsigned n, unsigned* produced, int reset) {
  if (reset) inflateReset(s);
  s->next_in = src; s->avail_in = n; s->next_out = dst; s->avail_out = dcap;
  int r = inflate(s, Z_SYNC_FLUSH);
  *produced = dcap - s->avail_out;
  return ((r == Z_OK || r == Z_BUF_ERROR) && s->avail_in == 0 && s->avail_out > 0) ? 0 : 1;
}
*/
import "C"

import (
	"errors"
	"unsafe"
)

type Enc struct{ s *C.z_stream }

func NewEnc() *Enc { return &Enc{s: C.zl_def_new()} }

// Compress appends one message to dst. With reset the message does not refer
// to earlier ones ("no context takeover").
func (e *Enc) Compress(dst, src []byte, reset bool) ([]byte, error) {
	need := len(src) + len(src)/8 + 64
	if cap(dst)-len(dst) < need {
		nd := make([]byte, len(dst), len(dst)+need)
		copy(nd, dst)
		dst = nd
	}
	out := dst[len(dst):cap(dst)]
	var produced C.uint
	rs := C.int(0)
	if reset {
		rs = 1
	}
	if C.zl_def(e.s, unsafe.Pointer(&out[0]), C.uint(len(out)), unsafe.Pointer(&src[0]), C.uint(len(src)), &produced, rs) != 0 {
		return dst, errors.New("deflate failed")
	}
	n := int(produced)
	if n < 4 {
		return dst, errors.New("deflate: short output")
	}
	return dst[:len(dst)+n-4], nil
}

type Dec struct {
	s   *C.z_stream
	in  []byte
	out []byte
}

func NewDec() *Dec { return &Dec{s: C.zl_inf_new(), out: make([]byte, 1<<17)} }

// Decompress returns one message; the result is valid until the next call.
func (d *Dec) Decompress(src []byte, reset bool) ([]byte, error) {
	d.in = append(append(d.in[:0], src...), 0, 0, 0xff, 0xff)
	var produced C.uint
	rs := C.int(0)
	if reset {
		rs = 1
	}
	if C.zl_inf(d.s, unsafe.Pointer(&d.out[0]), C.uint(len(d.out)), unsafe.Pointer(&d.in[0]), C.uint(len(d.in)), &produced, rs) != 0 {
		return nil, errors.New("inflate failed")
	}
	return d.out[:int(produced)], nil
}
