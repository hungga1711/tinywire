#!/bin/sh
# Builds the two WebAssembly modules (run inside emscripten/emsdk; see README).
set -e
cd "$(dirname "$0")"
[ -d zstd ] || git clone -q --depth 1 -b v1.5.6 https://github.com/facebook/zstd zstd
L=zstd/lib
COMMON="$L/common/*.c"
FLAGS="-O3 -I$L -I$L/common -DZSTD_DISABLE_ASM -DZSTD_LEGACY_SUPPORT=0 -DZSTD_MULTITHREAD_SUPPORT=0 -DDEBUGLEVEL=0 \
  -sSTANDALONE_WASM=1 --no-entry -sALLOW_MEMORY_GROWTH=1 -sINITIAL_MEMORY=4MB"
DEC="_malloc,_free,_zc_dec_new,_zc_dec_free,_zc_dec_reset,_zc_dec,_zc_frame_size,_zc_decompress"
emcc zc.c $COMMON $L/decompress/*.c -DZC_DECODE_ONLY $FLAGS -sEXPORTED_FUNCTIONS=$DEC -o dec.wasm
emcc zc.c $COMMON $L/decompress/*.c $L/compress/*.c $L/dictBuilder/*.c $FLAGS \
  -sEXPORTED_FUNCTIONS=$DEC,_zc_enc_new,_zc_enc_free,_zc_enc_reset,_zc_bound,_zc_enc,_zc_compress,_zc_train -o full.wasm
for m in dec full; do
  printf 'export default "%s";\n' "$(base64 -w0 $m.wasm)" > ../src/wasm-$m.js
done
ls -la *.wasm
