Designing a cross-platform C++ media streaming SDK capable of turning a single Android phone into a 25+ client multiplexed hub—while maintaining glitch-free local Bluetooth playback and bidirectional scrubbing—requires separating **real-time media determinism** from **network unpredictability**.

Below is an exhaustive architectural specification grounded in the strongest patterns from modern open-source media systems.

---

## 1. Open-Source Architectural Benchmark

Before writing a line of C++, it helps to study what the best open-source projects get right—and where they fall short for your specific goals.

| Project | Core Strength to Borrow | Limitation for Your Use Case |
| --- | --- | --- |
| **GStreamer** | Modular pipeline graph (`Source -> Demux -> Queue -> Sink`), pad negotiation, and deep hardware acceleration plugins. | Heavy GLib/GObject runtime overhead; complex to strip down for tight embedded DSPs or clean Rust/Python FFI. |
| **FFmpeg (`libav*`)** | Unmatched codec/container coverage and battle-tested SIMD assembly (`x86_64`, `ARM NEON`). | Primarily pull/push synchronous APIs; no built-in distributed fan-out, FSM jitter/history cache, or modern QUIC transport. |
| **Media over QUIC (MoQ)** | Modern IETF-track pub/sub over QUIC. Every Group of Pictures (GOP) rides its own stream—no TCP head-of-line blocking; audio sails through while stale video drops under congestion. | Ecosystem is still maturing (mostly Rust/TS reference implementations like `moq-dev/moq` and Meta's `moxygen` in C++). |
| **SRT (Secure Reliable Transport)** | Low-latency UDP with ARQ (Automatic Repeat Request) and configurable latency budgets for unstable networks. | Point-to-point oriented; lacks native multi-track pub/sub fan-out without a custom routing layer. |
| **PipeWire & Google Oboe** | Lock-free ring buffers, real-time thread scheduling, and clean audio hardware abstraction (Linux & Android). | Audio-focused local routing only; not network streaming SDKs. |
| **MediaMTX / LiveKit** | High-concurrency fan-out (ingest once, distribute to many) and per-subscriber adaptive bitrate (ABR). | Go-based (garbage collection pauses are risky on constrained Android/embedded hubs); not designed as an embeddable C++ SDK. |

**The Refined Approach:** Combine **FFmpeg's** codec/SIMD primitives (or hardware codecs via a thin HAL), **PipeWire/Oboe's** lock-free real-time audio discipline, and **MoQ's** GOP-per-stream QUIC transport model inside a **zero-copy, C++20/23 core** exposed via a strict **C11 ABI**.

---

## 2. Core System Architecture

To hit 25+ concurrent clients on an Android phone without audio scratches, the SDK must enforce strict isolation between **Real-Time (RT) Media Threads**, **Memory/Cache Management**, and **Network I/O**.

### Architectural Layers

1. **Platform HAL (Hardware Abstraction Layer):** Wraps OS-native video encode/decode, audio capture/render, and SIMD/DSP acceleration.
2. **Core Media Engine (C++20/23):** Lock-free arena allocator, intrusive reference-counted `MediaChunk` objects, clock synchronization, and audio DSP (resampling, micro-crossfading, PLC).
3. **FSM History & Queueing Engine:** A GOP-indexed circular buffer governed by a Finite State Machine (FSM) that manages forward/backward playback, scrubbing, and network recovery.
4. **Multiplexed Transport & Fan-Out Router:** QUIC/UDP-based transport with per-client congestion control, track filtering (Audio-only, Video-only, A/V), and priority scheduling.
5. **Stable C11 ABI (`libstreamcore.so` / `.dll` / `.dylib`):** Opaque handles and zero-copy buffer descriptors.
6. **Language Bindings:** Safe idiomatic wrappers starting with **Rust** (`-sys` + safe RAII/async crate) and **Python** (`nanobind` / `cffi` with Python Buffer Protocol).

### Threading & Real-Time Determinism Rules

* **Rule 1 (Audio Thread Purity):** The local audio callback thread (e.g., Android Oboe / Apple CoreAudio) must **never** allocate memory (`new`/`malloc`), acquire a mutex, perform file I/O, or touch a socket. It only reads from a **Lock-Free SPSC (Single-Producer, Single-Consumer) Ring Buffer**.
* **Rule 2 (Zero-Copy Fan-Out):** When the host ingests or encodes a frame, it writes once into a pre-allocated slab/arena and wraps it in an **immutable, atomically reference-counted handle** (`ChunkRef`). Serving 25 clients means pushing 25 lightweight pointers (16 bytes each) into per-client send queues—not copying megabytes of media 25 times.
* **Rule 3 (I/O Reactor Isolation):** All network sockets run on a dedicated non-blocking event loop (`io_uring` on Linux, `epoll` on Android, `kqueue` on Apple, `IOCP` on Windows).

---

## 3. FSM-Based History Cache & Bidirectional Queueing

To support **precise forward/backward interplay (scrubbing/time-shifting)** and **glitch-free playback over slow or chunked networks**, the engine uses a **GOP-Indexed Circular Arena** controlled by a deterministic Finite State Machine.

### Data Structure: The GOP-Indexed Ring Arena

* Media is stored in fixed-size memory slabs (e.g., 64 MB–512 MB configurable budget, with optional memory-mapped `mmap` disk spillover for long histories).
* Every **Video Keyframe (IDR)** starts a **GOP (Group of Pictures)** entry in a lightweight index table:
`{ gop_id, start_pts_us, end_pts_us, byte_offset, audio_sync_offset, ref_count }`.
* **Backward Interplay:** Video codecs are temporally compressed (P/B frames depend on prior I-frames). To play backward smoothly without stalling:
1. The FSM fetches `GOP[N]` into a small **Reverse Decode Window**, decodes the GOP forward into a scratch buffer of raw frames, and emits them in reverse order (`frame_k, frame_k-1, ...`).
2. Simultaneously, it prefetches `GOP[N-1]` asynchronously.
3. Audio is either muted with a 5 ms fade-out during high-speed scrub or time-reversed/pitch-shifted in PCM chunks with 2–5 ms Hann-window crossfades at chunk boundaries to eliminate clicks.



### The Stream Engine FSM

| State | Trigger / Condition | Behavior |
| --- | --- | --- |
| **`IDLE`** | Initialized, no active pipeline. | Zero CPU; memory pools reserved. |
| **`PREBUFFERING`** | Stream start or hard seek. | Accumulates target jitter watermark (e.g., 100 ms LAN / 500 ms WAN) before releasing audio/video to output sinks. |
| **`PLAY_FORWARD`** | Normal playback (`rate = +1.0x`). | Consumes chunks sequentially; adjusts local audio resampling ratio by $\pm 0.05\%$ (adaptive clock drift compensation) to match network clock without dropping samples. |
| **`SCRUB_FORWARD`** | User seeks or `rate > +1.0x`. | Switches to Keyframe-only (I-frame) emission if `rate > 2.0x`; applies 5 ms audio crossfade to prevent pops. |
| **`SCRUB_BACKWARD`** | `rate < 0.0x`. | Activates the Reverse Decode Window on the GOP index; prefetches `GOP[N-1]` while draining `GOP[N]` in reverse. |
| **`CONGESTION_GUARD`** | Packet loss > threshold or buffer < low watermark. | **Never drops audio first.** Sheds video B-frames, then P-frames, while keeping audio prioritized. Engages Opus/PCM Packet Loss Concealment (PLC) + micro-crossfading so the listener hears no scratches. |
| **`RECOVERING`** | Network restored after drop. | Fast-forwards to the next clean IDR keyframe (for live) or smoothly catches up at `1.05x` pitch-preserved speed until back in `PLAY_FORWARD`. |

---

## 4. The 25+ Device Android Hub & Bluetooth Scenario

Running a 25-client multiplexed media hub on an Android phone while playing locally to a Bluetooth speaker is entirely achievable if you respect mobile hardware and radio constraints.

### 1. Encoding & Fan-Out Budget (Android Host)

* **Hardware Encode Once:** Use Android `MediaCodec` (Surface input) to produce **one** primary H.264/HEVC stream (or two simulcast layers: e.g., 720p @ 2.5 Mbps + 360p @ 600 kbps) and **one** Opus audio stream (64–128 kbps).
* **Bandwidth Math:** 25 clients pulling 1.5 Mbps each = **37.5 Mbps** aggregate outbound traffic. Modern Wi-Fi 5/6 (802.11ac/ax) handles this easily, *provided* you avoid TCP retransmission storms.
* **Per-Client Capability Negotiation:** Each client registers a lightweight subscription mask (`TRACK_AUDIO | TRACK_VIDEO`, `TRACK_AUDIO_ONLY`, or `TRACK_VIDEO_ONLY`). The fan-out router simply skips pushing video `ChunkRef` pointers to audio-only clients—zero transcoding overhead.
* **Transport Choice:** Use **QUIC (MoQ-style)** for unicast Wi-Fi/WAN (independent streams per GOP, no head-of-line blocking) with an optional **UDP Multicast + FEC (Forward Error Correction)** mode for dense local LANs where 25+ devices watch the exact same live feed (cutting Wi-Fi airtime by up to 90%).

### 2. Glitch-Free Local Bluetooth Playback

Bluetooth (A2DP / LE Audio) introduces 80 ms–250 ms of variable latency and shares the 2.4 GHz radio antenna with Wi-Fi on many phones.

* **Isolate the Local Audio Path:** Use **Google Oboe** (`AAudio` backend) with `PerformanceMode::LowLatency` and `SharingMode::Shared` (Bluetooth requires shared mode).
* **Decouple Network from Local Clock:** The local Bluetooth sink reads from its own lock-free ring buffer fed by the FSM cache. Even if 5 remote clients stall on bad Wi-Fi, their backpressure **never blocks** the local audio ring buffer.
* **Lip-Sync Compensation:** Query `AudioTrack::getTimestamp()` / Oboe's `getTimestamp()` to measure the exact Bluetooth pipeline delay ($D_{BT}$), and delay local video rendering by $D_{BT}$ while keeping remote clients synchronized to the master PTS clock.
* **Radio Contention Mitigation:** Encourage 5 GHz Wi-Fi for the 25-device network so Wi-Fi traffic doesn't collide with 2.4 GHz Bluetooth packets.

---

## 5. Cross-Platform Hardware Abstraction Layer (HAL)

Every platform implements two small C++ virtual interfaces (`IVideoCodecHAL` and `IAudioDeviceHAL`), compiled conditionally via CMake.

| Platform | Video Encode / Decode | Audio Capture / Render | Acceleration / Notes |
| --- | --- | --- | --- |
| **Android (Phones, Enterprise, Automotive)** | `AMediaCodec` (NDK C API) | **Oboe** (`AAudio` / `OpenSL ES`) | ARM NEON; Android Automotive requires `AudioAttributes::USAGE_MEDIA` & focus handling. |
| **Apple (iOS, macOS)** | `VideoToolbox` (`VTCompressionSession`) | `CoreAudio` / `AVAudioEngine` | Metal zero-copy `CVPixelBuffer` sharing. |
| **Windows** | Media Foundation (`IMFTransform`) / NVENC / QSV | `WASAPI` (Event-driven) | Direct3D 11/12 surface sharing. |
| **Linux (Desktop & Server)** | `VA-API` / `NVDEC/NVENC` / `V4L2` | **PipeWire** (fallback: `ALSA`) | `io_uring` for high-concurrency network fan-out. |
| **Embedded Linux / DSP** | `V4L2 M2M` (Rockchip, NXP, RPi) / Software fallback | `ALSA` direct (`dmix` bypassed) | Static linking, `-fno-exceptions`, `-fno-rtti`, NEON/DSP intrinsics, fixed memory pools. |

---

## 6. Stable C11 ABI & Language Bindings

Never expose C++ classes, `std::vector`, or exceptions across an FFI boundary. Export a **pure C11 ABI** (`streamcore.h`) and build idiomatic wrappers on top.

### Core C11 Interface (`streamcore.h`)

```c
#pragma once
#include <stdint.h>
#include <stddef.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct sc_engine sc_engine_t;
typedef struct sc_session sc_session_t;

typedef enum {
    SC_TRACK_AUDIO = 1 << 0,
    SC_TRACK_VIDEO = 1 << 1
} sc_track_mask_t;

typedef enum {
    SC_FSM_IDLE = 0,
    SC_FSM_PREBUFFERING,
    SC_FSM_PLAY_FORWARD,
    SC_FSM_SCRUB_FORWARD,
    SC_FSM_SCRUB_BACKWARD,
    SC_FSM_CONGESTION_GUARD
} sc_fsm_state_t;

typedef struct {
    const uint8_t* data;
    size_t         len;
    int64_t        pts_us;
    uint32_t       flags;       // Keyframe, Audio, EndOfStream
    void*          internal_ref; // Opaque refcount handle
} sc_chunk_view_t;

typedef struct {
    size_t   ring_cache_bytes;     // e.g., 128 * 1024 * 1024
    uint32_t max_clients;          // e.g., 32
    uint32_t target_latency_ms;    // e.g., 150
    uint8_t  enable_multicast;     // 0 or 1
} sc_config_t;

// Lifecycle
sc_engine_t* sc_engine_create(const sc_config_t* cfg);
void         sc_engine_destroy(sc_engine_t* eng);

// Zero-copy chunk release (called by Rust/Python when done reading)
void         sc_chunk_release(sc_chunk_view_t* view);

// Playback & Scrubbing Control
int          sc_engine_set_rate(sc_engine_t* eng, float rate); // -4.0 .. +4.0
int          sc_engine_seek_pts(sc_engine_t* eng, int64_t target_pts_us);
sc_fsm_state_t sc_engine_get_state(const sc_engine_t* eng);

// Server Fan-Out
int          sc_server_listen(sc_engine_t* eng, const char* bind_addr, uint16_t port);

#ifdef __cplusplus
}
#endif

```

### Binding Strategy

* **Rust (Primary Wrapper):**
* `streamcore-sys`: Auto-generated via `bindgen` from `streamcore.h`.
* `streamcore`: Safe Rust crate wrapping `sc_engine_t*` in an `Arc`-backed RAII struct. `sc_chunk_view_t` is wrapped in a `ChunkGuard` implementing `Deref<Target [u8]>` and `Drop` (which calls `sc_chunk_release`), guaranteeing **zero-copy, memory-safe** access in Rust and seamless integration with `tokio::Stream`.


* **Python (Secondary Wrapper):**
* Built with **`nanobind`** (or `cffi` for pure-ABI wheels).
* Exposes `sc_chunk_view_t` via the **Python Buffer Protocol (`Py_buffer` / `memoryview`)**, allowing NumPy, PyTorch, or OpenCV to inspect video/audio frames with **zero memory copies**, while releasing the GIL (`py::gil_scoped_release`) during all C++ I/O and decoding calls.



---

## 7. Minimal Usable Wrapper: The Multiplexed A/V Stream Server

To validate the entire SDK early, your first milestone should be a single-binary **Multiplexed Stream Server** (built in Rust on top of `streamcore`):

1. **Ingest:** Accepts local mic/camera (via HAL) or an external source (file/pipe/RTSP).
2. **Cache:** Feeds the FSM-managed GOP Ring Arena (default 128 MB = ~10 minutes of 1.5 Mbps A/V history).
3. **Serve:** Listens on UDP/QUIC port `4433` for up to 32 clients. Each client sends a 1-packet handshake specifying `track_mask` (`AUDIO`, `VIDEO`, or `BOTH`) and `start_offset` (live edge or `-30s` history).
4. **Control Channel:** Lightweight control datagrams allow authorized clients (or the host UI) to trigger `set_rate(-2.0)`, `seek_pts()`, or inspect live FSM telemetry (buffer health, per-client RTT, dropped video frames).

---

### Recommended Build Roadmap

1. **Phase 1 (Core & C ABI):** Build the C++20 Lock-Free Ring Buffer, GOP Arena, and FSM state machine with deterministic unit tests (simulated packet loss and jitter).
2. **Phase 2 (Transport & Rust Wrapper):** Integrate a C++ QUIC library (e.g., `msquic` or `lsquic`), wire up the zero-copy fan-out router, and ship the `streamcore` Rust crate + minimal CLI server.
3. **Phase 3 (HAL & Android 25-Client Benchmark):** Implement Android `AMediaCodec` + `Oboe`, deploy the server on an Android phone with a Bluetooth speaker, and stress-test with 25 simulated clients.
4. **Phase 4 (Multi-Platform & Python):** Add Apple/Windows/Linux HALs and publish the `nanobind` Python wheel.
