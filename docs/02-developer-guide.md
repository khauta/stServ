# 02 — Developer Guide

This guide covers building, debugging, integrating, and extending **`StreamCore`** from C11, C++20, Rust, Python, and Embedded Linux/DSP codebases.

---

## 1. Prerequisites

| Toolchain | Minimum / Tested | Used For |
| --- | --- | --- |
| CMake + Ninja | `3.22+` (tested `4.2.3`) | C/C++ builds & CTest |
| C11 / C++20 Compiler | GCC `15.2` (or Clang / MSVC) | `core`, `transport`, `hal`, `abi`, CPython ext |
| Sanitizers | `libasan`, `libubsan`, `libtsan` | `asan-ubsan` and `tsan` presets |
| Rust + Cargo | `1.85+` (tested `1.97.0`) | `streamcore-sys`, `streamcore`, `edge-hub`, `ott-origin` |
| `libclang` | `llvm-21` tested | `bindgen 0.72.1` in `streamcore-sys/build.rs` |
| `openssl` | `3.5.5` tested | Ephemeral ECDSA P-256 CA+leaf TLS certs in `edge-hub` |
| Python 3 dev headers | `3.10+` (tested `3.14.4`) | Zero-copy CPython extension (or `nanobind>=2.0` wheel) |
| `ffmpeg` / `ffprobe` | `8.0.1` tested | Optional upload loudness normalization & `ott-origin` integration tests |

---

## 2. Build Presets & CMake Options

All presets are defined in [CMakePresets.json](../CMakePresets.json):

```bash
# Debug build with full symbols and all 11 CTest suites (incl. python_bindings)
cmake --preset debug && cmake --build --preset debug && ctest --preset debug --output-on-failure

# Optimized Release build (shared libstreamcore.so with strict 28-symbol ABI)
cmake --preset release && cmake --build --preset release && ctest --preset release --output-on-failure

# AddressSanitizer + UndefinedBehaviorSanitizer (Python skipped under ASan)
cmake --preset asan-ubsan && cmake --build --preset asan-ubsan && ctest --preset asan-ubsan --output-on-failure

# Coverage-guided fuzzing (Clang). Other presets run the same harnesses on seeded inputs.
cmake --preset fuzz && cmake --build --preset fuzz
mkdir -p corpus && build/fuzz/fuzz/fuzz_gop_arena corpus -max_total_time=60 -max_len=2048

# MP4 parser fuzzing and FFI ownership checks (nightly Rust)
(cd services/ott-origin && cargo +nightly fuzz run mp4_parser -- -max_total_time=60 -print_funcs=0)
cargo +nightly miri test -p streamcore --test miri_ownership

# If TSan aborts with "unexpected memory mapping", prefix ctest with `setarch -R`.
# ThreadSanitizer (verifies lock-free SPSC, ChunkRef, GOP arena, FanoutRouter, epoll wake)
cmake --preset tsan && cmake --build --preset tsan && ctest --preset tsan --output-on-failure

# Embedded Linux / DSP profile (static libs, -fno-exceptions -fno-rtti, Python skipped)
cmake --preset embedded && cmake --build --preset embedded && ctest --preset embedded --output-on-failure
```

| CMake Option | Default | Effect |
| --- | --- | --- |
| `SC_BUILD_TESTS` | `ON` | Builds CTest unit/simulation/HAL/Python tests (strips `-DNDEBUG` **only** on test binaries so assertions run in Release too) |
| `SC_BUILD_SHARED` | `ON` | Builds `libstreamcore.so` (`OFF` yields static `libstreamcore.a`, used by `streamcore-sys` and `embedded`) |
| `SC_BUILD_TRANSPORT` | `ON` | Builds `streamcore_transport` (`MOQ1`, RS-FEC, `FanoutRouter`) |
| `SC_BUILD_HAL` | `ON` | Builds `streamcore_hal` with header auto-detection (`videodev2.h`, `liburing.h`, `alsa`, `pipewire`, `vaapi`) |
| `SC_BUILD_PYTHON` | `ON` | Builds Python extension unless `SC_EMBEDDED_PROFILE=ON` |
| `SC_PYTHON_BACKEND` | `AUTO` | `AUTO` (uses `nanobind` if found, else C11 CPython ext), `NANOBIND`, or `CAPI` |
| `SC_EMBEDDED_PROFILE` | `OFF` | Adds `-fno-exceptions -fno-rtti` to all C++ targets |
| `SC_WARNINGS_AS_ERRORS` | `ON` | Promotes `-Wall -Wextra -Wpedantic -Wconversion -Wsign-conversion -Wshadow -Wdouble-promotion` to errors |

### Verifying ABI Symbol Hygiene
After any change to `abi/` or CMake visibility rules:

```bash
nm -D --defined-only build/release/libstreamcore.so | awk '{print $3}' | sort
```

Confirm **only** `sc_*` symbols appear (currently 28 symbols).

---

## 3. Integrating via C11 ABI (`abi/streamcore.h`)

Minimal zero-copy ingest → retain → audio-filtered poll pattern:

```c
#include "streamcore.h"
#include <assert.h>
#include <stdint.h>
#include <string.h>

int example_roundtrip(const uint8_t* idr_bytes, size_t idr_len,
                      const uint8_t* opus_bytes, size_t opus_len) {
    sc_config_t cfg;
    sc_config_default(&cfg);
    cfg.ring_cache_bytes = 64u * 1024u * 1024u;
    cfg.max_clients = 32u;
    cfg.client_queue_depth = 128u;
    cfg.target_latency_ms = 120u;

    sc_engine_t* eng = sc_engine_create(&cfg);
    if (!eng) return SC_ERR_NO_MEMORY;

    uint32_t audio_client = 0, av_client = 0;
    assert(sc_engine_subscribe(eng, SC_TRACK_AUDIO, 0, &audio_client) == SC_OK);
    assert(sc_engine_subscribe(eng, SC_TRACK_ALL, 0, &av_client) == SC_OK);

    sc_chunk_desc_t vdesc = {
        .pts_us = 0, .dts_us = 0, .duration_us = 33333u,
        .track_mask = SC_TRACK_VIDEO, .frame_type = SC_FRAME_VIDEO_I,
        .flags = SC_CHUNK_FLAG_VIDEO | SC_CHUNK_FLAG_KEYFRAME
    };
    sc_chunk_desc_t adesc = {
        .pts_us = 0, .dts_us = 0, .duration_us = 20000u,
        .track_mask = SC_TRACK_AUDIO, .frame_type = SC_FRAME_AUDIO,
        .flags = SC_CHUNK_FLAG_AUDIO
    };

    sc_chunk_view_t v_pub = {0}, a_pub = {0};
    assert(sc_engine_publish_chunk(eng, &vdesc, idr_bytes, idr_len, &v_pub) == SC_OK);
    assert(sc_engine_publish_chunk(eng, &adesc, opus_bytes, opus_len, &a_pub) == SC_OK);

    /* AV client ALWAYS receives audio before video. */
    sc_chunk_view_t first = {0};
    assert(sc_engine_client_poll_chunk(eng, av_client, &first) == SC_OK);
    assert(first.data == a_pub.data); /* Zero-copy: identical slab pointer. */

    /* Always release every view returned by ingest, publish, get_chunk, retain, or poll. */
    sc_chunk_release(&first);
    sc_chunk_release(&v_pub);
    sc_chunk_release(&a_pub);
    sc_engine_unsubscribe(eng, audio_client);
    sc_engine_unsubscribe(eng, av_client);
    sc_engine_destroy(eng);
    return SC_OK;
}
```

Compile directly against the release shared library:

```bash
cc -std=c11 -Wall -Wextra -Wpedantic -Werror -Iabi app.c -Lbuild/release -Wl,-rpath,build/release -lstreamcore -o app
```

---

## 4. Developing with Rust (`streamcore`)

`streamcore-sys/build.rs` builds static `libstreamcore.a`, `libstreamcore_transport.a`, and `libstreamcore_core.a` inside `$OUT_DIR/build` and runs `bindgen` against `abi/streamcore.h` automatically (discovering GCC's builtin headers via `$(cc -print-file-name=include)` when `libclang` lacks Clang's own resource directory).

### Zero-Copy Async Subscriber Pattern

```rust
use streamcore::{ChunkDesc, Engine, EngineConfig, TrackMask};
use tokio_stream::StreamExt;

#[tokio::main]
async fn main() -> Result<(), streamcore::ScError> {
    let mut cfg = EngineConfig::default();
    cfg.ring_cache_bytes = 16 * 1024 * 1024;
    let engine = Engine::new(&cfg)?;

    let mut sub = engine.subscribe(TrackMask::ALL, 0)?;
    let pub_guard = engine.publish_chunk(ChunkDesc::video_i(0, 33_333), b"\x00\x00\x00\x01\x65idr")?;
    let rx_guard = sub.next().await.expect("chunk received");

    // ChunkGuard implements Deref<Target = [u8]>, Clone (sc_chunk_retain), and Drop (sc_chunk_release).
    // It holds Arc<EngineInner>, so it remains valid even if `engine` is dropped first.
    assert_eq!(pub_guard.as_ptr(), rx_guard.as_ptr());
    assert_eq!(&*pub_guard, &*rx_guard);
    Ok(())
}
```

### Rust Commands

```bash
# Run all workspace unit & integration tests (streamcore-sys, streamcore, ott-origin)
cargo test --workspace

# Run only ott-origin E2E tests (uses ffmpeg + local HTTP 206 Range origin)
cargo test -p ott-origin -- --nocapture

# Build optimized release binaries
cargo build --release --workspace
```

> **Note:** `ChunkGuard::drop` releases the underlying arena refcount promptly. In high-throughput network loops (see `services/edge-hub/src/main.rs`), drop `ChunkGuard` immediately after encoding into the send buffer so slow sockets never pin GOPs in the arena longer than necessary.

---

## 5. Developing with Python (`bindings/python`)

The compiled CPython 3.14 extension (`streamcore.cpython-314-x86_64-linux-gnu.so`) exposes the Python **Buffer Protocol** (`PyBufferProcs`) on `Chunk` and releases the **GIL** (`Py_BEGIN_ALLOW_THREADS` / `Py_END_ALLOW_THREADS`) on every native C++ operation.

```python
import streamcore as sc

eng = sc.Engine(ring_cache_bytes=16 * 1024 * 1024, max_clients=32)
sub = eng.subscribe(track_mask=sc.SC_TRACK_ALL)

payload = b"\x00\x00\x00\x01\x65" + b"\x11" * 1024
pub = eng.publish_chunk(payload, pts_us=0, frame_type=sc.SC_FRAME_VIDEO_I)

with sub:
    chunk = sub.poll_chunk()
    mv = memoryview(chunk)     # Zero-copy read-only view directly into GOP Ring Arena
    assert mv.readonly
    assert chunk.ptr == pub.ptr
    # Safe even if `chunk`, `pub`, and `eng` are deleted before `mv.release()`!
    mv.release()
```

### Running with `nanobind`
When `nanobind>=2.0` and `scikit-build-core>=0.9` are installed in a virtualenv:

```bash
cmake -S . -B build/nb -DSC_PYTHON_BACKEND=NANOBIND
cmake --build build/nb --target streamcore_py
```

*(Or build a wheel from `bindings/python/` with `pip install --no-build-isolation ./bindings/python`.)*

---

## 6. Implementing a New HAL Backend

1. Implement one or more interfaces in `hal/include/`:
   - `IVideoCodecHAL` (`video_codec_hal.hpp`)
   - `IAudioDeviceHAL` (`audio_device_hal.hpp`) — **RT callback invariant**: never allocate, acquire mutexes, or perform I/O.
   - `INetReactorHAL` (`net_reactor_hal.hpp`) — must provide a thread-safe `wake()` that interrupts `poll_events()`.
2. Keep the backend compatible with **`-fno-exceptions -fno-rtti`** and `-Wconversion -Wsign-conversion -Wshadow -Werror`. Use `new (std::nothrow)` and return `ErrorCode` values.
3. Guard OS-specific code cleanly with `#if defined(...)` and detect optional headers in `hal/CMakeLists.txt` (use `check_include_file_cxx` for Linux kernel headers such as `linux/videodev2.h`).
4. Register the backend in `hal/embedded/embedded_hal.cpp` (`create_platform_*`).
5. Never fabricate hardware devices: return `ErrorCode::NotFound` honestly when hardware or SDK libraries are absent.

---

## 7. Real-Time & Concurrency Contribution Checklist

Before opening a PR touching `core/`, `transport/`, `hal/`, `abi/`, or bindings:
- [ ] No `malloc`/`new`, mutexes, sockets, or file I/O added to `SpscAudioRing`, `DriftResampler`, `MicroCrossfader`, `PacketLossConcealer`, or `AudioIoCallback`.
- [ ] All `core/`, `transport/`, and `hal/` code builds cleanly under `embedded` (`-fno-exceptions -fno-rtti`).
- [ ] No C++ types, STL symbols, or exceptions cross `abi/streamcore.h` (`nm -D` shows only `sc_*`).
- [ ] Wire-format changes update **both** `transport/moq/moq_frame.*` and `bindings/rust/streamcore/src/moq.rs` plus their CRC-32C/fuzz tests.
- [ ] `debug`, `release`, `embedded`, `asan-ubsan`, and `tsan` CTest presets pass with zero warnings.
- [ ] `cargo test --workspace` passes with zero warnings.
