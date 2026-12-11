// Glue between tinywire's JavaScript and libzstd, compiled to WebAssembly.
// Same parameters as the Go binding (internal/zstd).
#define ZSTD_STATIC_LINKING_ONLY
#include "zstd.h"
#include <stdlib.h>
#include <string.h>

#define ERR ((size_t)-1)

typedef struct { void* p; size_t cap; } buf_t;

static int keep(buf_t* b, const void* src, size_t n) {
  if (b->cap < n) {
    free(b->p);
    b->p = malloc(n);
    b->cap = b->p ? n : 0;
    if (!b->p) return 0;
  }
  memcpy(b->p, src, n);
  return 1;
}

typedef struct { ZSTD_DCtx* d; buf_t pfx; } D;

D* zc_dec_new(void) {
  D* d = calloc(1, sizeof(D));
  d->d = ZSTD_createDCtx();
  ZSTD_DCtx_setParameter(d->d, ZSTD_d_format, ZSTD_f_zstd1_magicless);
  return d;
}
void zc_dec_free(D* d) { ZSTD_freeDCtx(d->d); free(d->pfx.p); free(d); }

// Starts a new stream whose history is pfx (full: begins with a trained dictionary).
int zc_dec_reset(D* d, const void* pfx, size_t n, int full) {
  ZSTD_DCtx_reset(d->d, ZSTD_reset_session_only);
  if (n == 0) return 0;
  if (!keep(&d->pfx, pfx, n)) return -1;
  return ZSTD_isError(ZSTD_DCtx_refPrefix_advanced(d->d, d->pfx.p, n, full ? ZSTD_dct_fullDict : ZSTD_dct_rawContent)) ? -1 : 0;
}

// Decodes as much of src as fits in dst. Returns bytes produced; *consumed is updated.
size_t zc_dec(D* d, void* dst, size_t cap, const void* src, size_t n, size_t* consumed) {
  ZSTD_outBuffer o = {dst, cap, 0};
  ZSTD_inBuffer i = {src, n, 0};
  size_t r = ZSTD_decompressStream(d->d, &o, &i);
  *consumed = i.pos;
  return ZSTD_isError(r) ? ERR : o.pos;
}

// One-shot decode of a standard zstd frame (the dictionary frame).
size_t zc_frame_size(const void* src, size_t n) {
  unsigned long long s = ZSTD_getFrameContentSize(src, n);
  return (s == ZSTD_CONTENTSIZE_ERROR || s == ZSTD_CONTENTSIZE_UNKNOWN || s > (64u << 20)) ? ERR : (size_t)s;
}
size_t zc_decompress(void* dst, size_t cap, const void* src, size_t n) {
  size_t r = ZSTD_decompress(dst, cap, src, n);
  return ZSTD_isError(r) ? ERR : r;
}

#ifndef ZC_DECODE_ONLY
#define ZDICT_STATIC_LINKING_ONLY
#include "zdict.h"

typedef struct { ZSTD_CCtx* c; buf_t pfx; } E;

E* zc_enc_new(void) {
  E* e = calloc(1, sizeof(E));
  e->c = ZSTD_createCCtx();
  ZSTD_CCtx_setParameter(e->c, ZSTD_c_compressionLevel, 6);
  ZSTD_CCtx_setParameter(e->c, ZSTD_c_windowLog, 18);
  ZSTD_CCtx_setParameter(e->c, ZSTD_c_hashLog, 16);
  ZSTD_CCtx_setParameter(e->c, ZSTD_c_chainLog, 16);
  ZSTD_CCtx_setParameter(e->c, ZSTD_c_format, ZSTD_f_zstd1_magicless);
  ZSTD_CCtx_setParameter(e->c, ZSTD_c_dictIDFlag, 0);
  ZSTD_CCtx_setParameter(e->c, ZSTD_c_contentSizeFlag, 0);
  return e;
}
void zc_enc_free(E* e) { ZSTD_freeCCtx(e->c); free(e->pfx.p); free(e); }

int zc_enc_reset(E* e, const void* pfx, size_t n, int full) {
  ZSTD_CCtx_reset(e->c, ZSTD_reset_session_only);
  if (n == 0) return 0;
  if (!keep(&e->pfx, pfx, n)) return -1;
  return ZSTD_isError(ZSTD_CCtx_refPrefix_advanced(e->c, e->pfx.p, n, full ? ZSTD_dct_fullDict : ZSTD_dct_rawContent)) ? -1 : 0;
}

// Compresses src and flushes. cap must be at least zc_bound(n).
size_t zc_bound(size_t n) { return ZSTD_compressBound(n) + 64; }
size_t zc_enc(E* e, void* dst, size_t cap, const void* src, size_t n) {
  ZSTD_outBuffer o = {dst, cap, 0};
  ZSTD_inBuffer i = {src, n, 0};
  size_t r = ZSTD_compressStream2(e->c, &o, &i, ZSTD_e_flush);
  if (ZSTD_isError(r) || r != 0 || i.pos != n) return ERR;
  return o.pos;
}

size_t zc_compress(void* dst, size_t cap, const void* src, size_t n, int level) {
  size_t r = ZSTD_compress(dst, cap, src, n, level);
  return ZSTD_isError(r) ? ERR : r;
}

size_t zc_train(void* dst, size_t cap, const void* samples, const size_t* sizes, unsigned count) {
  // Fixed parameters: the default entry point searches several segment
  // sizes, which takes about four times as long for the same result here.
  ZDICT_fastCover_params_t p;
  memset(&p, 0, sizeof(p));
  p.k = 1024; p.d = 8; p.f = 20; p.accel = 1;
  p.zParams.compressionLevel = 6;
  size_t r = ZDICT_trainFromBuffer_fastCover(dst, cap, samples, sizes, count, p);
  return ZDICT_isError(r) ? ERR : r;
}
#endif
