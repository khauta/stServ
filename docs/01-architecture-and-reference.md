# 01 — Architecture & Technical Reference

This document is the authoritative engineering reference for **`StreamCore`** (`v0.2.0`), grounded strictly in the implemented code in this repository.

---

## 1. Monorepo Architecture & Dependency Boundaries

Dependencies flow strictly downward. Lower layers never depend on upper layers.

```mermaid
flowchart TB
    subgraph Services["Services (Rust / Tokio / Quinn / Axum)"]
        OTT["services/ott-origin\n(Live, EPG, Upload, JIT Range Minter)"]
        HUB["services/edge-hub\n(TLS 1.3 + QUIC/MoQ Edge Hub)"]
    end

    subgraph Bindings["Language Bindings"]
        RS["bindings/rust/streamcore\n(Safe Arc Engine, ChunkGuard, Stream)"]
        SYS["bindings/rust/streamcore-sys\n(bindgen FFI over abi/streamcore.h)"]
        PY["bindings/python\n(Buffer Protocol memoryview + GIL release)"]
    end

    ABI["abi/streamcore.h + streamcore_abi.cpp\n(Pure C11 Stable ABI v0.2.0 — 28 sc_* exports)"]

    subgraph Engines["C++20 Zero-Copy Foundations (-fno-exceptions -fno-rtti safe)"]
        TR["transport/\n(MOQ1 framing, RS GF(2^8) FEC, FanoutRouter)"]
        HAL["hal/\n(IVideoCodecHAL, IAudioDeviceHAL, INetReactorHAL)"]
        CORE["core/\n(SPSC Rings, ChunkRef, Slab, GOP Arena, DSP, 7-State FSM)"]
    end

    OTT --> RS
    HUB --> RS
    RS --> SYS
    SYS --> ABI
    PY --> ABI
    ABI --> TR
    ABI --> CORE
    TR --> CORE
    HAL --> CORE
```

### Layer Contracts

| Layer | Path | Language / Flags | Allowed Dependencies | Responsibility |
| --- | --- | --- | --- | --- |
| Core Engine | `core/` | C++20, `-fno-exceptions -fno-rtti` safe | Standard library, POSIX `mmap` (optional) | Memory pools, SPSC audio ring, GOP ring arena, DSP, 7-state FSM, `StreamEngine` |
| Transport | `transport/` | C++20, `-fno-exceptions -fno-rtti` safe | `core/` | `"MOQ1"` framing + CRC-32C, `"SCF1"` RS-FEC, zero-copy `FanoutRouter` |
| HAL | `hal/` | C++20, `-fno-exceptions -fno-rtti` safe | `core/`, OS headers | Video codec, audio device, non-blocking reactor, embedded SIMD PCM helper |
| C11 ABI | `abi/` | Pure C11 header + hidden-visibility C++ bridge | `core/`, `transport/` | Opaque handles, POD structs, error codes, symbol boundary (`-Wl,--exclude-libs,ALL`) |
| Rust FFI & Safe Crate | `bindings/rust/` | Rust 2021 (`rust-version = 1.85`) | `abi/streamcore.h` via `bindgen` + static `.a` | `Engine`, `ChunkGuard`, `Subscription` (`futures_core::Stream`), pure-Rust `moq` codec |
| Python Binding | `bindings/python/` | Pure C11 CPython ext **or** `nanobind` | `abi/streamcore.h` | Zero-copy `memoryview` / `ndarray`, GIL release across all native calls |
| Services | `services/` | Rust (`tokio`, `quinn`, `axum`, `hyper`) | `streamcore` | `edge-hub` (QUIC/MoQ fan-out), `ott-origin` (4-mode Cloud OTT origin) |

---

## 2. Core Concurrency & Memory-Safety Invariants

### 2.1 Audio Thread Purity (Zero-Alloc, Zero-Lock)
`SpscAudioRing` (`core/memory/spsc_ring_buffer.hpp`) and `SpscRingBuffer<T, Capacity>` isolate the local audio render/capture callback from every mutex, socket, disk I/O, and heap allocator:
- Storage is allocated once in `init()` (or inline for compile-time `SpscRingBuffer`).
- Producer and consumer indices (`head_`, `tail_`) live on separate 64-byte cache lines (`alignas(64)`) with thread-local shadow copies (`cached_tail_`, `cached_head_`) to avoid cross-core cache-line bouncing on steady-state audio bursts.
- Two-slice contiguous `std::memcpy` handles wrap-around without per-sample branches.
- Verified in `tests/test_spsc_ring.cpp` and `tests/test_network_sim.cpp` using `thread_local` global `operator new` / `delete` hooks confirming **0 allocations** on the RT audio thread even during 15% packet loss and 200 ms jitter.

### 2.2 Intrusive Zero-Copy `ChunkRef` Ownership Proof
`ChunkRef` (`core/memory/chunk_ref.hpp`) is strictly **8 bytes** (`sizeof(ChunkRef) == sizeof(void*)`). Each `ChunkControlBlock` carries:
- `std::atomic<uint32_t> ref_count`
- `std::atomic<uint32_t>* owner_pin` (points to the owning `GopSlot::active_refs` for arena chunks, or `nullptr` for `SlabAllocator` chunks)

**Formal Race-Freedom Invariant:**
1. On **retain** (copying a live `ChunkRef`, or index lookup under `index_mutex_`): `owner_pin` is incremented **before** `ref_count`.
2. On **release** (any thread, lock-free): `owner_pin`, `deleter`, and `deleter_ctx` are snapshotted to locals **before** any decrement; then `ref_count` is decremented (`acq_rel`) **before** `owner_pin` (`acq_rel`).
3. Therefore, `*owner_pin >= sum(block.ref_count)` holds at **every instant**.
4. Producer eviction runs under `index_mutex_` and refuses to overwrite or spill any GOP whose `active_refs != 0` (returning `ErrorCode::ArenaPinned` instead of corrupting live memory).
5. Lookups that transition `active_refs` `0 → 1` also hold `index_mutex_`, so lookup and eviction are strictly serialized while copying, reading, and releasing issued `ChunkRef`s are **100% lock-free**.

#### Epoch-guarded reads (C++ only)

`GopRingArena::view_chunk()` reads chunks without the mutex and without touching a shared refcount. A thread registers one `EpochDomain::Reader`, opens a short `EpochDomain::Guard`, and borrows `ChunkView`s that are valid until the guard ends. Eviction unlinks a GOP, advances the epoch, and reuses the memory only when no older guard remains and `active_refs` is still `0`.

- Keep guards short. One stalled guard holds back eviction for the whole arena, and ingest then returns `ArenaPinned`; retrying resumes the same wait. A reader preempted inside a guard costs a scheduler timeslice.
- To hold a chunk across I/O, call `retain()` to turn the view into a `ChunkRef`.
- Reset every `Reader` before `destroy()`.
- The C11 ABI, and therefore the Rust and Python bindings, still uses refcounted chunks: their lifetimes are unbounded, which epochs cannot support.

`SlabAllocator` uses the same scheme: a released slab waits in limbo until its grace period ends, so `acquire()` may briefly return an invalid handle while guards are open.

### 2.3 Contiguous Bip-Buffer GOP Ring Arena & `mmap` Spillover
`GopRingArena` (`core/cache/gop_ring_arena.hpp/.cpp`) enforces:
- Every chunk payload is **100% contiguous** in memory (never split across the end of the ring buffer) via a `BipRing` allocator that wraps `head` to `0` while tracking `wrap_limit`.
- Pre-allocated fixed pools of `GopSlot` (`gop_id % max_gops`) and `ChunkControlBlock` (`chunk_index % max_chunks`) eliminate steady-state heap allocations.
- Optional POSIX `mmap` spillover (`enable_mmap_spillover = true`): when RAM fills, the oldest **unpinned** GOP is copied into the circular `mmap` spillover ring and its chunk pointers are updated atomically while `active_refs == 0`, keeping long histories searchable for backward scrubbing and `find_gop_by_pts`.
- Every IDR keyframe (or the very first ingested chunk) opens a new `GopEntry`: `{ gop_id, start_pts_us, end_pts_us, byte_offset, byte_length, audio_sync_offset, audio_sync_pts_us, first_chunk_index, chunk_count, ref_count, spilled }`.

### 2.4 Bluetooth & Hardware Lip-Sync Compensation ($D_{out}$)
- `StreamEngine::set_audio_output_latency_us(int64_t d_out_us)` stores the measured hardware/Bluetooth output delay atomically (lock-free, safe to update dynamically).
- `local_video_offset_us` tracks `d_out_us` so the local renderer delays video presentation to stay lip-synced to A2DP / LE Audio speakers, while remote network clients stay locked to the master PTS clock.

---

## 3. Real-Time Audio DSP (`core/dsp/audio_dsp.hpp/.cpp`)

| Primitive | Purpose | Key Constants / Bounds | RT-Safety |
| --- | --- | --- | --- |
| `MicroCrossfader` | Raised-cosine Hann window crossfade for scrub boundaries, chunk reversal, and PLC recovery | `2.0–5.0 ms` window, up to `512` frames (`96 kHz` × `5 ms`) | Zero alloc, zero lock |
| `DriftResampler` | Fractional cubic-Hermite resampler absorbing clock drift smoothly across block boundaries | Clamped to `±0.05%` (`[0.9995, 1.0005]`) in `PLAY_FORWARD`/`CONGESTION_GUARD`; `[0.95, 1.05]` in `RECOVERING` catch-up | Inline 4-sample history, zero alloc |
| `PacketLossConcealer` | Autocorrelation pitch-period estimator + periodic repetition + exponential decay (`0.9985`/frame) + continuation-based Hann recovery blend | `1024`-frame rolling history (`~21.3 ms @ 48 kHz`), lags `2.5–12.5 ms` | Fixed inline arrays, zero alloc |

---

## 4. Deterministic 7-State Stream FSM (`core/fsm/stream_fsm.hpp/.cpp`)

```mermaid
stateDiagram-v2
    [*] --> IDLE
    IDLE --> PREBUFFERING: start()
    PREBUFFERING --> PLAY_FORWARD: buffer >= target & rate ~= 1x
    PREBUFFERING --> SCRUB_FORWARD: buffer >= target & rate > 1x
    PREBUFFERING --> SCRUB_BACKWARD: buffer >= target & rate < 0x

    PLAY_FORWARD --> SCRUB_FORWARD: rate > 1x
    PLAY_FORWARD --> SCRUB_BACKWARD: rate < 0x
    PLAY_FORWARD --> CONGESTION_GUARD: loss > 3% | buffer < low | jitter > high

    SCRUB_FORWARD --> PLAY_FORWARD: rate ~= 1x
    SCRUB_FORWARD --> SCRUB_BACKWARD: rate < 0x
    SCRUB_FORWARD --> CONGESTION_GUARD: loss > 3% | buffer < low | jitter > high

    SCRUB_BACKWARD --> PLAY_FORWARD: rate ~= 1x
    SCRUB_BACKWARD --> SCRUB_FORWARD: rate > 1x

    CONGESTION_GUARD --> RECOVERING: healthy for recovery_hold_us or network_restored
    CONGESTION_GUARD --> SCRUB_BACKWARD: rate < 0x (cached GOPs)

    RECOVERING --> PLAY_FORWARD: clean IDR (live) or buffer >= recover_watermark
    RECOVERING --> CONGESTION_GUARD: congestion returns

    PLAY_FORWARD --> PREBUFFERING: seek_pts()
    SCRUB_FORWARD --> PREBUFFERING: seek_pts()
    SCRUB_BACKWARD --> PREBUFFERING: seek_pts()
    CONGESTION_GUARD --> PREBUFFERING: seek_pts()
    RECOVERING --> PREBUFFERING: seek_pts()

    PREBUFFERING --> IDLE: stop()
    PLAY_FORWARD --> IDLE: stop()
    SCRUB_FORWARD --> IDLE: stop()
    SCRUB_BACKWARD --> IDLE: stop()
    CONGESTION_GUARD --> IDLE: stop()
    RECOVERING --> IDLE: stop()
```

### State Behaviors & Non-Negotiable Rules
- **`IDLE`**: Zero active processing; pools reserved.
- **`PREBUFFERING`**: Entered on `start()` or `seek_pts()`; holds video emission until `buffer_level_ms >= target_latency_ms`.
- **`PLAY_FORWARD`**: Normal sequential playout; `DriftResampler` adjusts within `±0.05%` to absorb clock drift.
- **`SCRUB_FORWARD`**: When `rate > 2.0x`, sets `emit_keyframes_only = true`, `mute_audio_scrub = true`, and `audio_crossfade_ms = 5.0`.
- **`SCRUB_BACKWARD`**: Activates bounded `ReverseDecodeWindow` (`kMaxFramesPerGop = 256`), emitting `GOP[N]` frames in reverse order (`k-1 .. 0`) while signaling prefetch of `GOP[N-1]`, with `2–5 ms` Hann audio crossfades (default `4.0 ms`).
- **`CONGESTION_GUARD`**: **Audio is never shed first.** Level 1 drops video B-frames; Level 2 (severe loss `>= 10%` or buffer `< low_watermark / 2`) drops B- and P-frames while preserving IDR and all audio. Engages PLC and keeps drift resampling within `±0.05%`.
- **`RECOVERING`**: In `live_mode`, drops stale P/B frames until the next clean IDR keyframe arrives (`awaiting_idr = true`). In VOD (`live_mode = false`), sets `effective_rate = 1.05x` catch-up until returning to `PLAY_FORWARD`.

---

## 5. Wire Protocols (`transport/` & `streamcore::moq`)

### 5.1 `"MOQ1"` Envelope (44-byte header + payload + 4-byte CRC-32C)
All integers are big-endian (network byte order). Checksum is Castagnoli CRC-32C (`0x82F63B78`, check vector `"123456789" -> 0xE3069283`). Max payload safety cap: `16 MiB`.

| Offset | Size | Field | Notes |
| ---: | ---: | --- | --- |
| `0` | `4` | `magic` | `0x4D4F5131` (`"MOQ1"`) |
| `4` | `1` | `version` | `1` |
| `5` | `1` | `msg_type` | `1=Object`, `2=ClientHello`, `3=ControlRate`, `4=ControlSeek`, `5=TelemetryRequest`, `6=Telemetry` |
| `6` | `1` | `track_mask` | `SC_TRACK_*` bitmask |
| `7` | `1` | `frame_type` | `SC_FRAME_*` |
| `8` | `4` | `flags` | `SC_CHUNK_FLAG_*` |
| `12` | `8` | `gop_id` | Canonical stream ID: `(gop_id << 1) \| (is_audio ? 0 : 1)` |
| `20` | `8` | `chunk_index` | Monotonic chunk sequence |
| `28` | `8` | `pts_us` | Signed 64-bit microseconds |
| `36` | `4` | `duration_us` | Unsigned 32-bit microseconds |
| `40` | `4` | `payload_len` | `N` |
| `44` | `N` | `payload` | Raw media or control payload |
| `44+N` | `4` | `crc32c` | Over bytes `[0 .. 44+N)` |

**Control & Telemetry Payloads:**
- `ClientHello` (`16 B`): `client_id (u32)`, `track_mask (u32)`, `start_offset_us (i64)`.
- `ControlRate` (`4 B`): IEEE-754 `f32` bits.
- `ControlSeek` (`8 B`): `target_pts_us (i64)`.
- `TelemetryRequest` (`0 B`).
- `Telemetry` (`44 B`): `fsm_state (u8)`, `pad (3B)`, `live_gops (u32)`, `dropped_b (u64)`, `dropped_p (u64)`, `dropped_audio (u64)`, `client_rtt_us (u32)`, `audio_out_latency_us (i64)`.

**QUIC Stream Mapping (`services/edge-hub`):**
- One bidirectional control stream per client (`ClientHello`, `ControlRate`, `ControlSeek`, `TelemetryRequest`/`Telemetry`).
- One independent unidirectional QUIC stream per `(gop_id, is_audio)` tuple (`ALPN = "sc-moq/1"`). Previous GOP streams call `finish()` as soon as `gop_id` advances, eliminating cross-GOP and video-to-audio head-of-line blocking.

### 5.2 `"SCF1"` Multicast Reed-Solomon FEC Packet (44-byte header + shard + 4-byte CRC-32C)
Systematic `GF(2^8)` Reed-Solomon (primitive poly `0x11D`, Vandermonde × `V_top^{-1}`). Supports up to `k = 64` data shards and `m = 32` parity shards (`k + m <= 96`), max shard payload `1200 B` (fits safely inside a 1500 B MTU). Recovers **any** `m` missing shards (data, parity, or mixed) and trims reconstructed chunks to exact `original_len`.

| Offset | Size | Field |
| ---: | ---: | --- |
| `0` | `4` | `magic` (`0x53434631`, `"SCF1"`) |
| `4` | `4` | `group_id` |
| `8` | `8` | `gop_id` |
| `16` | `8` | `chunk_index` |
| `24` | `8` | `pts_us` (full signed 64-bit) |
| `32` | `4` | `original_len` (exact unpadded chunk byte length) |
| `36` | `1` | `data_shards_k` |
| `37` | `1` | `parity_shards_m` |
| `38` | `1` | `shard_index` |
| `39` | `1` | `track_mask` |
| `40` | `2` | `flags` |
| `42` | `2` | `shard_len` |
| `44` | `S` | shard payload bytes |
| `44+S` | `4` | `crc32c` over `[0 .. 44+S)` |

---

## 6. Stable C11 ABI Surface (`abi/streamcore.h`, v`0.2.0`)

`build/release/libstreamcore.so` exports strictly these **28** C symbols (verified via `nm -D --defined-only`):

| Category | Exported Symbols |
| --- | --- |
| Version & Config | `sc_abi_version`, `sc_config_default` |
| Lifecycle | `sc_engine_create`, `sc_engine_destroy` |
| Zero-Copy `ChunkRef` | `sc_chunk_retain`, `sc_chunk_release` |
| Arena Ingest & Lookup | `sc_engine_ingest_chunk`, `sc_engine_get_gop_by_id`, `sc_engine_get_gop_by_pts`, `sc_engine_get_chunk`, `sc_engine_get_gop_chunks` |
| RT SPSC Audio & Lip-Sync | `sc_engine_audio_write_pcm`, `sc_engine_audio_read_pcm`, `sc_engine_set_audio_output_latency_us`, `sc_engine_get_local_video_offset_us` |
| FSM & Telemetry | `sc_engine_start`, `sc_engine_stop`, `sc_engine_set_rate`, `sc_engine_seek_pts`, `sc_engine_update_network_metrics`, `sc_engine_get_state`, `sc_engine_get_telemetry` |
| Fan-Out Router | `sc_engine_subscribe`, `sc_engine_unsubscribe`, `sc_engine_set_client_tracks`, `sc_engine_publish_chunk`, `sc_engine_client_poll_chunk`, `sc_engine_get_client_stats` |

### Error Codes (`sc_error_t`)
`SC_OK (0)`, `SC_ERR_INVALID_ARG (-1)`, `SC_ERR_NO_MEMORY (-2)`, `SC_ERR_ARENA_FULL (-3)`, `SC_ERR_ARENA_PINNED (-4)`, `SC_ERR_NOT_FOUND (-5)`, `SC_ERR_WOULD_BLOCK (-6)`, `SC_ERR_INVALID_STATE (-7)`, `SC_ERR_IO (-8)`, `SC_ERR_MMAP (-9)`, `SC_ERR_INTERNAL (-10)`.

---

## 7. Cloud OTT Origin HTTP/1.1 API (`services/ott-origin`)

| Method & Path | Purpose | Request / Query | Response |
| --- | --- | --- | --- |
| `GET /healthz` | Liveness probe | — | `{"status":"ok"}` |
| `GET /v1/channels` | List channels & summary stats | — | `ChannelInfo[]` |
| `POST /v1/channels` | Create or retrieve channel | `{"channel_id":"..."}` | `201 {"channel_id":"..."}` |
| `GET /v1/channels/{id}/telemetry` | Engine, live ingest, playout & origin fetch telemetry | — | `ChannelTelemetryResp` |
| `PUT /v1/channels/{id}/hls/init` | Set live codec configuration; enables HLS | CMAF init segment (max. one video + one audio track) | `204`; `409` if it changes after media started |
| `GET /v1/channels/{id}/hls/master.m3u8` | Live LL-HLS entry point | — | Multivariant playlist |
| `GET /v1/channels/{id}/hls/{video\|audio}/playlist.m3u8` | LL-HLS media playlist | `?_HLS_msn=&_HLS_part=` blocks until available | Playlist; `503` after 12 s without media |
| `GET /v1/assets/{id}/cmaf/manifest.mpd` | MPEG-DASH manifest for an uploaded asset | — | Static MPD |
| `POST /v1/channels/{id}/ingest` | Push CRC-32C-framed `"MOQ1"` live stream | Raw binary body | `LiveIngestStats` (`400` on bad CRC/truncation) |
| `PUT /v1/channels/{id}/epg` | Set scheduled linear EPG playlist | `EpgEntry[]` | `PlayoutStatus` |
| `GET /v1/channels/{id}/epg` | Read current EPG schedule & cursor | — | `PlayoutStatus` |
| `POST /v1/channels/{id}/epg/step` | Advance linear playout by 1 GOP | — | `{program_id, mint, playout}` or `204` |
| `POST /v1/channels/{id}/switch-live` | Cut channel to `LiveOverride` mode | — | `PlayoutStatus` |
| `POST /v1/channels/{id}/switch-vod` | Return to VOD schedule after live end PTS | — | `PlayoutStatus` |
| `POST /v1/channels/{id}/mint` | JIT-mint 1 GOP from HTTP/file origin | `{url, gop_id?, target_pts_us?, tracks, pts_rebase_offset_us}` | `MintResult` (includes `moov_cache_hit`, `range_requests_delta`, `bytes_fetched_delta`) |
| `GET /v1/channels/{id}/stream` | Stream framed `"MOQ1"` chunks | `?tracks=av\|audio\|video&offset_ms=0&limit=N` | `application/octet-stream` |
| `POST /v1/uploads` | Queue async upload + GOP indexing | `?filename=x.mp4&normalize=false\|true` + raw body | `202 AssetRecord` |
| `GET /v1/uploads/{id}` | Poll upload job (`Queued` → `Processing` → `Ready`/`Failed`) | — | `AssetRecord` |
| `GET /v1/assets` | List cataloged uploaded assets | — | `AssetRecord[]` with empty `index_summary.gops`; use `GET /v1/uploads/{id}` for the table |
| `DELETE /v1/assets/{id}` | Delete a finished or failed asset and its files | — | `204`; `409` while it is processing |
| `DELETE /v1/channels/{id}` | Remove a channel | — | `204` |

**Access.** Playback routes (`/hls/…` reads, `/cmaf/…`, `/stream`) and `/healthz` are public and allow cross-origin reads. All other routes are management routes: with `SC_API_TOKEN` set they need `Authorization: Bearer <token>` (`401` otherwise); without it, requests from web pages on other origins get `403`.

**Limits.** Channel ids are 1–128 characters of `A-Z a-z 0-9 . _ -`; creating more than `--max-channels` returns `429`. `file://` URLs must be inside `--storage-dir`; `http://` origins must resolve to public addresses unless `--allow-private-origins` is set. MoQ viewers can join existing channels and the default channel, but cannot create others; `ControlRate` and `ControlSeek` from viewers are ignored.

**Storage.** A finished asset is `{id}.mp4`, `{id}.gop.json` and `{id}.asset.json`, reloaded at startup. Channels and EPG schedules are kept in memory only.

---

## 8. Platform HAL & Verification Status Matrix

| Component | Status on Linux x86_64 Host | Notes |
| --- | --- | --- |
| `core/` + `transport/` + `abi/` | Compiled & verified (5 presets) | `debug`, `release`, `embedded` (`-fno-exceptions -fno-rtti`), `asan-ubsan`, `tsan` |
| `hal/linux/linux_epoll_reactor.cpp` | Compiled & verified (`test_hal`) | Real `epoll` + `eventfd` cross-thread wake (~30–34 ms wake test) |
| `hal/linux/linux_v4l2_codec.cpp` | Compiled & probed (`SC_HAVE_V4L2=1`) | Enumerates `/dev/video*` via `VIDIOC_QUERYCAP`/`ENUM_FMT`; frame encode/decode queues return `WouldBlock`/`InvalidState` pending real M2M hardware |
| `hal/linux/linux_audio.cpp` | Compiled (fallback path) | PipeWire/ALSA dev headers not installed on this host; returns `NotFound` honestly |
| `hal/embedded/embedded_hal.cpp` | Compiled & verified (scalar path) | ARM NEON path activates automatically under `__ARM_NEON` |
| `hal/android/android_hal.cpp` | Source-only (not compiled here) | Android NDK `AMediaCodec`/Oboe adapter gated by `#if defined(__ANDROID__)` |
| `hal/apple/apple_hal.cpp` | Source-only (not compiled here) | `kqueue` reactor gated by `#if defined(__APPLE__)`; VideoToolbox/CoreAudio pending macOS/iOS host |
| `hal/windows/windows_hal.cpp` | Source-only (not compiled here) | `IOCP` reactor gated by `#if defined(_WIN32)`; Media Foundation/WASAPI pending Windows host |
| `bindings/rust/` (`streamcore-sys`, `streamcore`) | Compiled & verified | `bindgen 0.72.1` + static C++ archives; `ChunkGuard` + async `Stream` |
| `bindings/python/` (`streamcore_cpython.c`) | Compiled & verified (`Python 3.14`) | Buffer Protocol `memoryview`, GIL release, `3/3` tests passing |
| `bindings/python/` (`streamcore_nanobind.cpp`) | Source-only (not compiled here) | Auto-selected when `nanobind` is installed |
| `services/edge-hub` | Compiled & `bench` verified (32 clients) | TLS 1.3 pinned CA + QUIC/MoQ GOP-per-stream; `serve` uses synthetic ingest until HAL capture is attached |
| `services/ott-origin` | Compiled & verified (`3/3` E2E tests) | Real `ffmpeg 8.0.1` MP4 + HTTP/1.1 `206` Range; HTTPS (`hyper-rustls`) origin fetches and MKV `Cues` parsing are future additions |
