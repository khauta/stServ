# StreamCore (`stServ`)

**StreamCore** is a cross-platform, zero-copy media streaming SDK and Cloud OTT / Edge-Hub monorepo combining:

- A real-time **C++20 Core Media Engine** (`core/`) with lock-free SPSC audio rings, intrusive atomically reference-counted `ChunkRef`s, a GOP-indexed circular arena with optional POSIX `mmap` spillover, RT-safe audio DSP, and a deterministic **7-state FSM**.
- A **Zero-Copy Transport Layer** (`transport/`) implementing `"MOQ1"` Media over QUIC GOP-per-stream framing, systematic `GF(2^8)` Reed-Solomon erasure coding (`"SCF1"`), and an audio-first per-client fan-out router.
- A **Strict C11 Stable ABI** (`abi/streamcore.h`, v`0.2.0`) exporting exactly **28** `sc_*` symbols with zero C++ STL or exceptions crossing the boundary.
- A **Cross-Platform HAL** (`hal/`) with real Linux `epoll`/`eventfd` reactor and `<linux/videodev2.h>` V4L2 M2M capability probing, plus source adapters for Android (Oboe/AMediaCodec), Apple (`kqueue`), Windows (`IOCP`), and Embedded Linux/DSP (`-fno-exceptions -fno-rtti`).
- **Idiomatic Language Bindings**: Rust (`bindings/rust/streamcore-sys` via `bindgen` + safe async `bindings/rust/streamcore` with `ChunkGuard` and `futures_core::Stream`) and Python (`bindings/python/` with zero-copy Buffer Protocol `memoryview` + GIL release, supporting both C11 CPython extension and `nanobind`).
- **Production Services**:
  - `services/edge-hub` — Multiplexed TLS 1.3 + QUIC/MoQ edge hub binary (verified up to 32 concurrent loopback clients with rewind and zero audio drops).
  - `services/ott-origin` — Cloud OTT origin server supporting live `"MOQ1"` ingest, scheduled EPG linear playout, asynchronous upload + optional `ffmpeg` loudness normalization, and remote HTTP/1.1 `206` Range Just-In-Time (JIT) MP4 chunk minting.

## Quick Start

```bash
# 1. Build & test C++ core, transport, HAL, C11 ABI, and Python bindings
cmake --preset release && cmake --build --preset release && ctest --preset release --output-on-failure

# 2. Build & test the Rust workspace (streamcore-sys, streamcore, edge-hub, ott-origin)
cargo test --workspace

# 3. Run the self-contained 32-client TLS 1.3 QUIC/MoQ edge-hub benchmark
cargo run --release --bin edge-hub -- bench --clients 32 --gops 10 --rewind-clients 4

# 4. Start the Cloud OTT origin server
cargo run --release --bin ott-origin -- serve --bind 127.0.0.1:8080 --storage-dir /tmp/streamcore-origin
```

## Documentation Suite

| Document | Audience | Contents |
| --- | --- | --- |
| [01 — Architecture & Reference](docs/01-architecture-and-reference.md) | Architects, Senior Engineers | Layer diagram, concurrency & memory-safety proofs, 7-state FSM, `"MOQ1"`/`"SCF1"` wire specs, all 28 C11 ABI symbols, HAL status matrix |
| [02 — Developer Guide](docs/02-developer-guide.md) | C++, Rust, Python, Embedded Developers | Build presets, sanitizers, C11/C++20/Rust/Python recipes, extending HAL backends, testing standards |
| [03 — Writer & Documentation Guide](docs/03-writer-and-documentation-guide.md) | Technical Writers, Maintainers | Terminology glossary, style standards, truthfulness & verification rules, diagram conventions, PR/release templates |
| [04 — Deployment Cookbook](docs/04-deployment-cookbook.md) | DevOps, SREs, Integrators | Copy-paste recipes for every deployment setup, HTTP Range/S3 JIT minting, EPG playout, live ingest, uploads, embedded builds, troubleshooting |
| [05 — Hands-On Workbook](docs/05-hands-on-workbook.md) | Learners, Onboarding Engineers | 8 self-paced lab exercises with exact commands, expected outputs, verification checks, and troubleshooting prompts |
| [06 — Business & Practical Use Cases](docs/06-business-use-cases.md) | Product, Solutions Architects, Leadership | 6 commercial blueprints with diagrams, bandwidth/RAM sizing math, SLAs, KPIs, and operational playbooks |

## Current Verification Snapshot

- **C++ / CTest:** `debug` and `release` `11/11` passed (including `python_bindings` `3/3` on Python 3.14); `embedded` (`-fno-exceptions -fno-rtti`), `asan-ubsan`, and `tsan` `10/10` passed each; `libstreamcore.so` exports only the 28 `sc_*` symbols.
- **Rust:** `streamcore-sys` (`2/2`), `streamcore` integration (`4/4`), `ott-origin` end-to-end with real `ffmpeg 8.0.1` MP4 + HTTP `206` Range (`3/3`), and `edge-hub` release 32-client TLS 1.3 QUIC/MoQ bench (`corrupted=0`, `audio_underruns=0`, `dropped_audio=0`, `elapsed_ms=2893`).
- **Platform honesty note:** See the exact compiled-vs-source-only matrix in [01 — Architecture & Reference](docs/01-architecture-and-reference.md#8-platform-hal--verification-status-matrix).
