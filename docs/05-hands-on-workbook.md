# 05 — Hands-On Engineering Workbook

Complete these 8 progressive labs directly inside `/home/aurum/Documents/GitHub/stServ` to master every layer of **`StreamCore`** from the lock-free C++20 core to Cloud OTT JIT chunk minting.

---

## Lab 1 — Build Hygiene & Strict C11 ABI Audit

**Goal:** Build the release shared library and verify that zero C++ STL/mangled symbols leak across the ABI boundary.

```bash
cmake --preset release
cmake --build --preset release
ctest --preset release --output-on-failure
nm -D --defined-only build/release/libstreamcore.so | awk '{print $3}' | sort | tee /tmp/sc_exports.txt
wc -l /tmp/sc_exports.txt
```

**Verification checks:**
- All `11/11` CTest suites pass.
- `/tmp/sc_exports.txt` contains **28** lines, every single one beginning with `sc_`.
- **Self-check:** Why does `CMakeLists.txt` pass `-Wl,--exclude-libs,ALL` in addition to `-fvisibility=hidden`? *(Answer: static archives like `libstreamcore_core.a` would otherwise re-export non-hidden symbols into `libstreamcore.so`.)*

---

## Lab 2 — Real-Time Determinism & Network Impairment Simulation

**Goal:** Observe `StreamCore` surviving **15% packet loss**, **200 ms jitter**, rapid forward/backward scrubbing, and **28 concurrent zero-copy subscribers** while guaranteeing **0 heap allocations** on the RT audio thread.

```bash
./build/debug/tests/test_network_sim
./build/tsan/tests/test_network_sim
./build/asan-ubsan/tests/test_network_sim
```

**Expected output (numbers deterministic for seed `0x575245414D434F52`):**
```text
PASS: test_network_sim (net_audio_drops=21, dropped_b=58, dropped_p=43, dropped_audio=0, plc=22, rt_allocs=0, rev_prefetches=3, subs=28)
```

**Verification checks:**
- `dropped_audio=0` even with `net_audio_drops=21`, `dropped_b=58`, `dropped_p=43`.
- `rt_allocs=0` proves zero `malloc`/`new` calls on the audio thread.
- Zero ThreadSanitizer data races and zero ASan/UBSan findings.

---

## Lab 3 — Slow-Client Isolation & GOP Pin Release

**Goal:** Verify that one stalled subscriber cannot freeze 24 healthy subscribers or permanently pin the GOP Ring Arena.

```bash
./build/debug/tests/test_fanout_router
./build/debug/tests/test_gop_arena
```

**Exercise:** Open [test_fanout_router.cpp](../tests/test_fanout_router.cpp) and inspect `test_stalled_client_isolation_and_shedding()`. Answer:
1. Which frame type is evicted first when the stalled client's video queue (depth `6`) overflows?
2. What happens to the stalled client's audio queue?
3. What does `info.ref_count` equal on every GOP after `router.unsubscribe(stalled)`?

---

## Lab 4 — Reed-Solomon Burst-Loss Erasure Recovery

**Goal:** Confirm real `GF(2^8)` Reed-Solomon math recovers arbitrary lost shards (including 4 consecutive burst drops and corrupted CRC packets).

```bash
./build/release/tests/test_transport_fec
./build/release/tests/test_transport_moq
```

**Challenge:** Read [rs_fec.cpp](../transport/multicast/rs_fec.cpp) and compute the Wi-Fi airtime overhead of `RS(8, 4)` vs `RS(16, 4)`:
- `RS(8, 4)`: `4/8 = 50%` parity overhead (tolerates up to **33%** arbitrary packet loss).
- `RS(16, 4)`: `4/16 = 25%` parity overhead (tolerates up to **20%** arbitrary packet loss).

---

## Lab 5 — Real 32-Client TLS 1.3 QUIC/MoQ Edge Hub Benchmark

**Goal:** Run 32 real `quinn` QUIC/TLS 1.3 clients (mixed audio-only, video-only, AV, and 4 clients rewinding `-2s` into arena history) simultaneously against one hub.

```bash
cargo run --release --bin edge-hub -- bench --clients 32 --gops 10 --rewind-clients 4
```

**Verification checks:**
- `corrupted=0`, `audio_underruns=0`, `dropped_audio=0`, `d_out_us=180000`.
- Verify the math: `4` rewind clients × `2` extra historical GOPs + `32` clients with mixed `AUDIO`/`VIDEO`/`ALL` masks = `audio_rx=912`, `video_rx=1190`.

---

## Lab 6 — Inspecting Real MP4 `moov` & HTTP `206` Range JIT Minting

**Goal:** Run the real `ffmpeg 8.0.1` + `axum` HTTP/1.1 Range test suite proving partial-GOP fetching without downloading the whole asset.

```bash
cargo test -p ott-origin -- --nocapture
```

**Manual extension exercise:** Start `ott-origin serve` (Cookbook Recipe 3), upload a real MP4 (Recipe 5), inspect the generated `<asset_id>.gop.json` file with `python3 -m json.tool`, and check that `gops[0].start_pts_us` and `gop_count` match `ffprobe`.

---

## Lab 7 — Zero-Copy Python `memoryview` & Hostile Lifetime Safety

**Goal:** Prove Python reads directly from the C++ GOP Ring Arena without copying bytes and survives deleting `Chunk` and `Engine` while `memoryview` stays live.

```bash
PYTHONPATH=build/release/bindings/python python3 -c "
import streamcore as sc
eng = sc.Engine(ring_cache_bytes=256*1024)
c = eng.ingest_chunk(b'HELLO_ZERO_COPY', pts_us=0, frame_type=sc.SC_FRAME_VIDEO_I)
mv = memoryview(c)
ptr1 = c.ptr
c2 = c.retain()
assert c2.ptr == ptr1 and mv.readonly
del c, c2, eng
assert mv.tobytes() == b'HELLO_ZERO_COPY'
mv.release()
print('PASS: zero-copy survived Engine & Chunk destruction!')
"
```

---

## Lab 8 — Embedded Profile & Linux HAL Hardware Probe

**Goal:** Verify `-fno-exceptions -fno-rtti` compilation and run the real Linux `epoll` + `eventfd` + V4L2 M2M probe.

```bash
cmake --preset embedded && cmake --build --preset embedded && ctest --preset embedded --output-on-failure
./build/embedded/tests/test_hal
```

**Capstone Check:** Complete this sign-off table for your environment:
- [ ] All 28 `sc_*` exports audited in `build/release/libstreamcore.so`.
- [ ] `edge-hub bench --clients 32` passed with `0` corrupted frames and `0` audio drops.
- [ ] `ott-origin` passed all 3 real-media E2E tests (MP4 faststart + trailing `moov`, HTTP `206` JIT mint, upload + `loudnorm` + EPG + live `"MOQ1"` ingest).
- [ ] Python `memoryview` hostile lifetime check passed cleanly.
- [ ] `embedded` static profile passed `10/10` with `-fno-exceptions -fno-rtti`.
