# 06 — Business & Practical Use Cases

This guide maps **`StreamCore`** capabilities directly onto real commercial deployments, complete with architecture flows, resource/bandwidth sizing math, operational KPIs, and realistic rollout boundaries.

---

## Use Case 1 — Regional Cloud OTT Linear & FAST TV Network

**Business Problem:** A regional broadcaster operates 20 virtual linear TV channels (news, sports, movies, music) mixing live studio feeds, pre-scheduled VOD libraries, and user-uploaded clips. Pre-transcoding and pre-packaging every bitrate × seek × track permutation drives storage and CDN origin costs out of control.

```mermaid
flowchart LR
    LIVE["Studio Live Push\n(MOQ1 / CRC-32C)"] --> ORIGIN["ott-origin\n(20 Channels)"]
    S3["Object Store / Origin\n(HTTP 206 Range MP4)"] --> ORIGIN
    UP["Partner Uploads\n(ffmpeg loudnorm + GOP index)"] --> ORIGIN
    ORIGIN --> ARENA["GOP Ring Arena\n(Zero-Copy ChunkRef)"]
    ARENA --> HUB["edge-hub Fleet\n(QUIC/MoQ GOP-per-stream)"]
    HUB --> TV["Smart TV / Mobile / Web"]
```

**How StreamCore Fits:**
- **Live Ingest (`POST /v1/channels/{id}/ingest`):** Reconnects rebase PTS monotonically so downstream players never stutter or rewind on encoder restarts.
- **EPG Linear Playout (`PUT /v1/channels/{id}/epg` + `switch-live` / `switch-vod`):** Seamlessly inserts breaking news over scheduled shows and returns to VOD anchored at/after live end PTS.
- **Upload Pipeline (`POST /v1/uploads?normalize=true`):** Normalizes loudness (`loudnorm=I=-16:TP=-1.5:LRA=11`) and indexes GOPs asynchronously into `.gop.json`.
- **JIT Chunk Minting (`POST /v1/channels/{id}/mint`):** Serves arbitrary VOD GOPs via aligned HTTP `206` Range requests without downloading whole movies.

**Target KPIs:** Zero audio drop events; `moov_cache_hit > 98%` after warm-up; byte-fetch amplification `< 1.05x` per minted GOP; clean `switch-live` cut-over within 1 GOP.

---

## Use Case 2 — Stadium, Campus, or Pop-Up Event Edge Hub

**Business Problem:** At an outdoor festival, construction briefing, or pop-up venue with unreliable backhaul, **one** Android phone or compact edge box captures/receives a single feed and distributes it to **25–32 nearby tablets, laptops, and audio headsets** while playing live audio locally to a Bluetooth PA speaker.

**Bandwidth & Airtime Math (Verified Architecture):**
- 1 hardware encode at `1.5 Mbps` A/V (or `2.5 Mbps` 720p + `128 kbps` audio)
- **25 unicast clients** × `1.5 Mbps` = **`37.5 Mbps`** aggregate outbound (well within 5 GHz Wi-Fi 5/6)
- Clients requesting `SC_TRACK_AUDIO` only consume **`~0.064–0.128 Mbps`** each with **zero transcoding**
- Optional **UDP Multicast + `RS(16, 4)` FEC** (`25%` parity overhead) broadcasts the feed once over Wi-Fi airtime and recovers up to 20% burst packet loss across all 25+ receivers simultaneously
- Local Bluetooth speaker reads exclusively from `SpscAudioRing` (zero alloc, zero lock), while `set_audio_output_latency_us(180000)` offsets local video by `D_out = 180 ms`

**Operational Tip:** Put the 25-client Wi-Fi AP on **5 GHz** to prevent 2.4 GHz radio contention with the host's Bluetooth A2DP/LE Audio speaker.

---

## Use Case 3 — Live Sports Replay & Production Scrubbing Desk

**Business Problem:** Commentators and QA operators need instant forward/backward frame scrubbing (`-4x .. +4x`) across the last 10 minutes of live action without hitting disk or stalling live viewers.

**How StreamCore Fits:**
- `GopRingArena` retains hot GOPs in RAM (plus optional POSIX `mmap` spillover for long multi-hour histories).
- `SCRUB_BACKWARD` loads `GOP[N]` into the bounded `ReverseDecodeWindow` and prefetches `GOP[N-1]` asynchronously.
- `MicroCrossfader` applies `2–5 ms` Hann crossfades at chunk boundaries to eliminate audio clicks and pops.
- `SCRUB_FORWARD` above `2.0x` automatically switches to keyframe-only emission (`emit_keyframes_only = true`).

**RAM Budget Math (see §7 below):** 10 minutes of `1.5 Mbps` A/V requires only **`107 MiB`** of contiguous RAM arena (fits comfortably inside the default `128 MiB` `ring_cache_bytes`).

---

## Use Case 4 — Enterprise Retail, Transit & Hospitality Signage

**Business Problem:** A retail chain or hotel operates screens (video-only displays), background-music speakers (audio-only zones), and lobby kiosks (full A/V) off the same campus LAN feed.

**How StreamCore Fits:**
- Single ingest stream fans out via `FanoutRouter` using per-client track masks (`SC_TRACK_VIDEO`, `SC_TRACK_AUDIO`, `SC_TRACK_ALL`) — **zero duplicate encoding, zero payload `memcpy`**.
- Congestion shedding drops B-frames → P-frames before ever touching background music audio, preventing audible store-floor glitches during Wi-Fi spikes.

---

## Use Case 5 — Connected Vehicle / Android Automotive In-Cabin Hub

**Business Problem:** Rear-seat entertainment screens, driver navigation audio, and mobile companions share a vehicle gateway with strict real-time latency, audio focus, and Bluetooth speaker lip-sync rules.

**How StreamCore Fits:**
- `hal/include/audio_device_hal.hpp` exposes `AudioUsage::Media`, `AudioUsage::Navigation`, `AudioFocusState`, and `get_timestamp_us()`.
- `hal/android/android_hal.cpp` wires Google Oboe (`PerformanceMode::LowLatency`, `SharingMode::Shared`, `USAGE_MEDIA`) directly to the lock-free `SpscAudioRing`.
- Embedded/headless targets run the `-fno-exceptions -fno-rtti` static build cleanly inside tight flash/RAM envelopes.

---

## Use Case 6 — Industrial Inspection & Zero-Copy Python AI Pipeline

**Business Problem:** Manufacturing or drone inspection teams stream live camera feeds while running Python computer-vision / anomaly-detection models on the same host. Copying multi-megabyte frames into Python objects causes GIL contention and latency spikes.

**How StreamCore Fits:**
- `bindings/python` exposes immutable chunks via the **Python Buffer Protocol** (`memoryview(chunk)`), passing the raw arena pointer straight into NumPy/PyTorch/OpenCV with **zero copies** and **GIL release** during all C++ arena/router/FSM calls.
- Hostile lifetime safety guarantees `memoryview` stays valid even if the originating `Chunk` and `Engine` references are deleted early by GC.

---

## 7. Capacity & Sizing Calculator Reference

Use this formula for RAM ring arena retention:

$$\text{RAM (MiB)} \approx \frac{\text{Bitrate (Mbps)} \times \text{History (seconds)}}{8 \times 1.048576}$$

| Stream Profile | Total Bitrate | 2 min History | 10 min History | 60 min History (use `mmap` spillover) | 25 Unicast Clients Outbound |
| --- | ---: | ---: | ---: | ---: | ---: |
| Audio-only Opus | `0.128 Mbps` | `1.8 MiB` | `9.2 MiB` | `54.9 MiB` | `3.2 Mbps` |
| Mobile 360p A/V | `0.60 Mbps` | `8.6 MiB` | `42.9 MiB` | `257.5 MiB` | `15.0 Mbps` |
| Edge Hub 720p A/V | `1.50 Mbps` | `21.5 MiB` | `107.3 MiB` | `643.7 MiB` | `37.5 Mbps` |
| Broadcast 720p60 | `2.63 Mbps` | `37.6 MiB` | `188.1 MiB` | `1,129 MiB` | `65.8 Mbps` |
| Broadcast 1080p A/V | `5.00 Mbps` | `71.5 MiB` | `357.6 MiB` | `2,146 MiB` | `125.0 Mbps` |

**Quick Tuning Checklist:**
- **Arena budget:** Size `ring_cache_bytes` ≥ `1.2×` desired hot scrub window so active fan-out `ChunkRef` pins never collide with wrap-around eviction (`SC_ERR_ARENA_PINNED`).
- **Client queue depth:** Set `client_queue_depth` to `1–2` GOPs (e.g., `64–256` chunks) so a stalled client sheds stale video promptly instead of pinning long histories.
- **Latency targets:** LAN/Wi-Fi hub `target_latency_ms = 80–150`, `low_watermark_ms = 25–40`; WAN OTT `target_latency_ms = 300–500`, `low_watermark_ms = 80–120`.
- **Pre-production checklist before deploying HTTPS / hardware codecs:** See exact current platform boundaries in [01 — Architecture & Reference §8](01-architecture-and-reference.md#8-platform-hal--verification-status-matrix).
