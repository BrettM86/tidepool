# libavif WASM build

`avif.wasm.gz` is `lib/avif.wasm.gz` from the Go module
`github.com/gen2brain/avif` v0.6.0, unmodified. `sample.avif` is the 8x8 image
`media.CheckDecoder` decodes at startup.

| File | sha256 |
|------|--------|
| `avif.wasm.gz` | `92ffd604d276359c2df829effc615cd9f286c36ece5761644929e4396eb97360` |
| uncompressed | `52181752f8d92a43dfd0ca33179d32fdf7452a669cc1e260f37fabb8319de6bf` |

It contains libavif v1.4.2, dav1d 1.5.3, libaom v3.14.1 and libyuv (`stable`
branch), as set in that module's `lib/Makefile`, and wasi-libc from wasi-sdk 33,
which the binary's debug information names.

| Code | Licence text |
|------|--------------|
| gen2brain/avif, the wrapper | `LICENSE.gen2brain-avif` |
| libavif | `LICENSE.libavif` |
| dav1d | `LICENSE.dav1d` |
| libaom | `LICENSE.aom`, `PATENTS.aom` |
| fastfeat and vector, inside libaom | `LICENSE.aom-fastfeat`, `LICENSE.aom-vector` |
| libyuv | `LICENSE.libyuv` |
| wasi-libc, used under its MIT option | `LICENSE.wasi-libc` |
| musl and cloudlibc, inside wasi-libc | `LICENSE.wasi-libc-musl`, `LICENSE.wasi-libc-cloudlibc` |

Each text is from the bundled version, except libyuv's: the exact commit built
is not recorded, so that text is from the `stable` branch on 2026-12-23.
Two parts have no text here because none is required: dlmalloc, inside
wasi-libc, is public domain (CC0), and LLVM's compiler-rt is covered by the LLVM
exception for code a compiler embeds.

To upgrade, copy the file from a newer version of the module and update the
checksums, versions and licence texts here.
