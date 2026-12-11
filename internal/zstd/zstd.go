// Package zstd binds the parts of libzstd that tinywire needs: streams that
// are flushed after every message and can be restarted from a prefix, and
// dictionary training.
package zstd

/*
#cgo LDFLAGS: -l:libzstd.a
#define ZSTD_STATIC_LINKING_ONLY
#include <zstd.h>
#include <zdict.h>
#include <stdlib.h>
#include <string.h>

static size_t flush(ZSTD_CCtx* c, void* dst, size_t cap, const void* src, size_t n, size_t* written) {
  ZSTD_outBuffer o = {dst, cap, 0};
  ZSTD_inBuffer i = {src, n, 0};
  size_t r = ZSTD_compressStream2(c, &o, &i, ZSTD_e_flush);
  *written = o.pos;
  return r;
}

static size_t inflate(ZSTD_DCtx* d, void* dst, size_t cap, const void* src, size_t n, size_t* written, size_t* read) {
  ZSTD_outBuffer o = {dst, cap, 0};
  ZSTD_inBuffer i = {src, n, 0};
  size_t r = ZSTD_decompressStream(d, &o, &i);
  *written = o.pos;
  *read = i.pos;
  return r;
}
*/
import "C"

import (
	"errors"
	"unsafe"
)

var (
	errCompress   = errors.New("tinywire: compression failed")
	errCorrupt    = errors.New("tinywire: corrupt frame")
	errTooLarge   = errors.New("tinywire: message too large")
	errDictionary = errors.New("tinywire: bad dictionary")
)

func ptr(b []byte) unsafe.Pointer {
	if len(b) == 0 {
		return nil
	}
	return unsafe.Pointer(&b[0])
}

// prefix is a C copy of the history a stream refers to; zstd reads it for as
// long as the stream lives.
type prefix struct {
	p   unsafe.Pointer
	cap int
}

func (x *prefix) set(b []byte) {
	if x.cap < len(b) {
		C.free(x.p)
		x.p, x.cap = C.malloc(C.size_t(len(b))), len(b)
	}
	C.memcpy(x.p, ptr(b), C.size_t(len(b)))
}

func contentType(dict bool) C.ZSTD_dictContentType_e {
	if dict {
		return C.ZSTD_dct_fullDict
	}
	return C.ZSTD_dct_rawContent
}

// Encoder is a compression stream: level 6 with a 256 KB window.
type Encoder struct {
	c   *C.ZSTD_CCtx
	pfx prefix
}

// NewEncoder creates a stream. A compact stream leaves out the frame magic
// and dictionary id, which a tinywire receiver does not need.
func NewEncoder(compact bool) *Encoder {
	c := C.ZSTD_createCCtx()
	C.ZSTD_CCtx_setParameter(c, C.ZSTD_c_compressionLevel, 6)
	C.ZSTD_CCtx_setParameter(c, C.ZSTD_c_windowLog, 18)
	C.ZSTD_CCtx_setParameter(c, C.ZSTD_c_hashLog, 16)
	C.ZSTD_CCtx_setParameter(c, C.ZSTD_c_chainLog, 16)
	if compact {
		C.ZSTD_CCtx_setParameter(c, C.ZSTD_c_format, C.ZSTD_f_zstd1_magicless)
		C.ZSTD_CCtx_setParameter(c, C.ZSTD_c_dictIDFlag, 0)
		C.ZSTD_CCtx_setParameter(c, C.ZSTD_c_contentSizeFlag, 0)
	}
	return &Encoder{c: c}
}

// Reset starts a new stream that may refer back to history. With dict set,
// history begins with a trained dictionary.
func (e *Encoder) Reset(history []byte, dict bool) error {
	C.ZSTD_CCtx_reset(e.c, C.ZSTD_reset_session_only)
	if len(history) == 0 {
		return nil
	}
	e.pfx.set(history)
	if C.ZSTD_isError(C.ZSTD_CCtx_refPrefix_advanced(e.c, e.pfx.p, C.size_t(len(history)), contentType(dict))) != 0 {
		return errDictionary
	}
	return nil
}

// Compress appends src to the stream and appends the flushed output to dst.
func (e *Encoder) Compress(dst, src []byte) ([]byte, error) {
	need := int(C.ZSTD_compressBound(C.size_t(len(src)))) + 64
	if cap(dst)-len(dst) < need {
		dst = append(make([]byte, 0, len(dst)+need), dst...)
	}
	var written C.size_t
	r := C.flush(e.c, unsafe.Pointer(&dst[:len(dst)+1][len(dst)]), C.size_t(need), ptr(src), C.size_t(len(src)), &written)
	if r != 0 {
		return dst, errCompress
	}
	return dst[:len(dst)+int(written)], nil
}

func (e *Encoder) Free() {
	C.ZSTD_freeCCtx(e.c)
	C.free(e.pfx.p)
	*e = Encoder{}
}

// Decoder is a decompression stream.
type Decoder struct {
	d   *C.ZSTD_DCtx
	pfx prefix
	// Limit caps the size of one decompressed message; 0 means no limit.
	Limit int
}

// NewDecoder creates a stream for an Encoder with the same compact setting.
func NewDecoder(compact bool) *Decoder {
	d := C.ZSTD_createDCtx()
	if compact {
		C.ZSTD_DCtx_setParameter(d, C.ZSTD_d_format, C.ZSTD_f_zstd1_magicless)
	}
	return &Decoder{d: d}
}

// Reset mirrors Encoder.Reset.
func (d *Decoder) Reset(history []byte, dict bool) error {
	C.ZSTD_DCtx_reset(d.d, C.ZSTD_reset_session_only)
	if len(history) == 0 {
		return nil
	}
	d.pfx.set(history)
	if C.ZSTD_isError(C.ZSTD_DCtx_refPrefix_advanced(d.d, d.pfx.p, C.size_t(len(history)), contentType(dict))) != 0 {
		return errDictionary
	}
	return nil
}

// Decompress appends one flushed message to dst.
func (d *Decoder) Decompress(dst, src []byte) ([]byte, error) {
	start := len(dst)
	for {
		if cap(dst)-len(dst) < 4096 {
			dst = append(make([]byte, 0, 2*cap(dst)+4096+8*len(src)), dst...)
		}
		free := cap(dst) - len(dst)
		var written, read C.size_t
		r := C.inflate(d.d, unsafe.Pointer(&dst[:len(dst)+1][len(dst)]), C.size_t(free), ptr(src), C.size_t(len(src)), &written, &read)
		if C.ZSTD_isError(r) != 0 {
			return dst, errCorrupt
		}
		dst, src = dst[:len(dst)+int(written)], src[int(read):]
		if d.Limit > 0 && len(dst)-start > d.Limit {
			return dst, errTooLarge
		}
		if len(src) == 0 && int(written) < free {
			return dst, nil
		}
	}
}

func (d *Decoder) Free() {
	C.ZSTD_freeDCtx(d.d)
	C.free(d.pfx.p)
	*d = Decoder{}
}

// Compress returns src as one self-contained standard frame.
func Compress(src []byte, level int) []byte {
	out := make([]byte, C.ZSTD_compressBound(C.size_t(len(src))))
	n := C.ZSTD_compress(unsafe.Pointer(&out[0]), C.size_t(len(out)), ptr(src), C.size_t(len(src)), C.int(level))
	if C.ZSTD_isError(n) != 0 {
		panic(errCompress)
	}
	return out[:n]
}

// Decompress reads a frame written by Compress, refusing more than limit bytes.
func Decompress(src []byte, limit int) ([]byte, error) {
	size := C.ZSTD_getFrameContentSize(ptr(src), C.size_t(len(src)))
	if size == C.ZSTD_CONTENTSIZE_ERROR || size == C.ZSTD_CONTENTSIZE_UNKNOWN {
		return nil, errCorrupt
	}
	if size > C.ulonglong(limit) {
		return nil, errTooLarge
	}
	out := make([]byte, int(size)+1)
	n := C.ZSTD_decompress(unsafe.Pointer(&out[0]), C.size_t(len(out)), ptr(src), C.size_t(len(src)))
	if C.ZSTD_isError(n) != 0 {
		return nil, errCorrupt
	}
	return out[:n], nil
}

// Train builds a dictionary of at most size bytes from sample messages.
func Train(samples [][]byte, size int) ([]byte, error) {
	var flat []byte
	sizes := make([]C.size_t, len(samples))
	for i, s := range samples {
		flat = append(flat, s...)
		sizes[i] = C.size_t(len(s))
	}
	if len(flat) == 0 {
		return nil, errDictionary
	}
	out := make([]byte, size)
	n := C.ZDICT_trainFromBuffer(unsafe.Pointer(&out[0]), C.size_t(size), unsafe.Pointer(&flat[0]), &sizes[0], C.uint(len(samples)))
	if C.ZDICT_isError(n) != 0 {
		return nil, errDictionary
	}
	return out[:n], nil
}
