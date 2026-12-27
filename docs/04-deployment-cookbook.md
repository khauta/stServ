# 04 — Deployment & Operations Cookbook

Copy-pasteable recipes for every supported setup of **`StreamCore`** (`edge-hub`, `ott-origin`, SDK libraries, Embedded Linux/DSP, and Python zero-copy pipelines). Every flag and endpoint matches the implemented code.

---

## Recipe 1 — Full Local Verification Matrix (C++ + Sanitizers + Python + Rust)

```bash
# C++ / CTest across all 5 presets
for p in debug release embedded asan-ubsan tsan; do
  cmake --preset "$p" && cmake --build --preset "$p" && ctest --preset "$p" --output-on-failure || break
done

# Confirm strict C11 ABI export hygiene (must print only 28 sc_* symbols)
nm -D --defined-only build/release/libstreamcore.so | awk '{print $3}' | sort

# Rust workspace (bindgen FFI, safe crate, ott-origin with ffmpeg + HTTP 206)
cargo test --workspace
```

**Expected outcomes:** `debug` & `release` pass `11/11` (including `python_bindings`); `embedded`, `asan-ubsan`, and `tsan` pass `10/10` each; Rust passes `streamcore-sys` (`2/2`), `streamcore` (`4/4`), `ott-origin` (`3/3`).

---

## Recipe 2 — Standalone QUIC/MoQ `edge-hub` (Dev vs. Production TLS)

### 2A. Quick Dev Hub (Ephemeral Root CA + ECDSA P-256 Leaf Cert)

```bash
cargo run --release --bin edge-hub -- serve \
  --bind 0.0.0.0:4433 \
  --cache-mib 128 \
  --max-clients 32 \
  --audio-latency-ms 180
```

> Opens UDP port `4433` with ALPN `sc-moq/1`, generates an ephemeral RFC-5280 certificate via `openssl` (temp files deleted immediately after loading DER bytes into memory), runs a 128 MiB GOP Ring Arena (~10 min at 1.5 Mbps), drains the lock-free SPSC audio ring, and sets `D_out = 180 ms`.

### 2B. Production TLS (`--cert-der` + `--key-der`)

Convert PEM certificates to DER (PKCS#8 unencrypted key DER required by `rustls-pki-types`):

```bash
openssl x509 -in fullchain.pem -outform DER -out /etc/streamcore/server.der
openssl pkcs8 -topk8 -nocrypt -inform PEM -in privkey.pem -outform DER -out /etc/streamcore/server.key.der
chmod 600 /etc/streamcore/server.key.der

./target/release/edge-hub serve \
  --bind 0.0.0.0:4433 \
  --cert-der /etc/streamcore/server.der \
  --key-der /etc/streamcore/server.key.der \
  --cache-mib 256 \
  --max-clients 64 \
  --audio-latency-ms 180
```

### 2C. Self-Contained 28–32 Client Stress Benchmark

```bash
# Default 28-client phone-hub benchmark (2 rewind clients pulling -2s history)
cargo run --release --bin edge-hub -- bench --clients 28 --gops 6 --rewind-clients 2

# Heavier 32-client benchmark (4 rewind clients, 10 live GOPs)
cargo run --release --bin edge-hub -- bench --clients 32 --gops 10 --rewind-clients 4
```

**Verified output (32-client release run):**
```text
PASS: edge-hub QUIC/MoQ bench | clients=32 (rewind=4) | gops=10 | audio_rx=912 | video_rx=1190 | corrupted=0 | local_pcm_frames=19200 | audio_underruns=0 | dropped_audio=0 | d_out_us=180000 | elapsed_ms=2893
```

---

## Recipe 3 — Cloud OTT Origin (`ott-origin serve`)

```bash
mkdir -p /var/lib/streamcore-origin
./target/release/ott-origin serve \
  --bind 0.0.0.0:8080 \
  --storage-dir /var/lib/streamcore-origin \
  --cache-mib 256 \
  --max-clients 128
```

Smoke-test liveness and create a channel:

```bash
curl -fsS http://127.0.0.1:8080/healthz
curl -fsS -X POST http://127.0.0.1:8080/v1/channels \
  -H 'Content-Type: application/json' \
  -d '{"channel_id":"news-hd"}'
curl -fsS http://127.0.0.1:8080/v1/channels/news-hd/telemetry | python3 -m json.tool
```

### Exposing the server

```bash
# Management routes (upload, delete, mint, ingest, EPG) then need this token
export SC_API_TOKEN="$(openssl rand -hex 32)"
./target/release/ott-origin serve --bind 0.0.0.0:8080 --storage-dir /var/lib/streamcore/origin

curl -fsS -H "Authorization: Bearer $SC_API_TOKEN" http://127.0.0.1:8080/v1/channels
```

- Set a token whenever the server is reachable from other machines. It logs a warning if you do not.
- There is no built-in TLS for HTTP or per-IP rate limit: put a reverse proxy in front, or the token travels in clear text.
- Use a persistent `--storage-dir`; the default is under `/tmp`.
- `--cache-mib` applies per channel, so worst-case memory is about `--cache-mib` × `--max-channels` (default 64).
- `SIGTERM` or Ctrl-C stops accepting connections and closes remaining viewers after 8 seconds.

---

## Recipe 4 — Remote HTTP Range / S3-Compatible JIT Chunk Minting

`ott-origin` connects to any HTTP/1.1 origin supporting `HEAD` (`Content-Length`) and `GET Range: bytes=start-end` (`206 Partial Content`).

> **Private origins are refused by default**, so that API clients cannot use the server to reach internal services. The examples below, and any sidecar on `127.0.0.1`, need `ott-origin serve --allow-private-origins`. Link-local addresses (cloud metadata) are always refused.

### 4A. Minimal Byte-Range Origin (Local Test or nginx)
For quick local testing with a real `ffmpeg`-generated MP4:

```bash
ffmpeg -y -f lavfi -i testsrc=duration=6:size=320x240:rate=15 \
       -f lavfi -i sine=frequency=440:duration=6:sample_rate=48000 \
       -c:v libx264 -preset ultrafast -bf 2 -g 15 -keyint_min 15 -sc_threshold 0 \
       -pix_fmt yuv420p -c:a aac -b:a 64k -ac 2 /tmp/sample.mp4
```

Example `nginx` snippet for static MP4 object storage:

```nginx
server {
    listen 9000;
    root /srv/media-vault;
    add_header Accept-Ranges bytes always;
    # Disable proxy/gzip buffering on MP4 so Range byte offsets remain exact.
    gzip off;
    location ~* \.mp4$ {
        sendfile on;
        tcp_nopush on;
    }
}
```

### 4B. Mint One GOP On Demand (Zero Full-File Download)

```bash
# First mint parses remote moov via aligned 206 Range reads and caches the GOP index
curl -fsS -X POST http://127.0.0.1:8080/v1/channels/news-hd/mint \
  -H 'Content-Type: application/json' \
  -d '{"url":"http://127.0.0.1:9000/sample.mp4","gop_id":2,"tracks":"av"}' | python3 -m json.tool

# Second mint hits the cached moov index (moov_cache_hit: true) and fetches audio only
curl -fsS -X POST http://127.0.0.1:8080/v1/channels/news-hd/mint \
  -H 'Content-Type: application/json' \
  -d '{"url":"http://127.0.0.1:9000/sample.mp4","gop_id":1,"tracks":"audio"}' | python3 -m json.tool

# Or seek directly by presentation timestamp (us)
curl -fsS -X POST http://127.0.0.1:8080/v1/channels/news-hd/mint \
  -H 'Content-Type: application/json' \
  -d '{"url":"http://127.0.0.1:9000/sample.mp4","target_pts_us":3500000,"tracks":"av"}' | python3 -m json.tool
```

> **Note:** Currently `ott-origin` supports `http://` and `file://` URLs directly. For HTTPS S3/R2/GCS endpoints, terminate TLS in a local sidecar/reverse proxy (e.g., Caddy/nginx/stunnel on `127.0.0.1`) until `hyper-rustls` client support is added to `jit_minter.rs`.

---

## Recipe 5 — High-Capacity Upload + Loudness Normalization

```bash
# Fast path: raw MP4 upload (SHA-256 + native moov parser + .gop.json index)
JOB=$(curl -fsS -X POST "http://127.0.0.1:8080/v1/uploads?filename=episode1.mp4&normalize=false" \
  -H 'Content-Type: video/mp4' --data-binary @/tmp/sample.mp4)
ASSET_ID=$(printf '%s' "$JOB" | python3 -c 'import sys,json; print(json.load(sys.stdin)["asset_id"])')

# Normalized path: FFmpeg libx264 + AAC + EBU R128 loudnorm + faststart
curl -fsS -X POST "http://127.0.0.1:8080/v1/uploads?filename=promo.mp4&normalize=true" \
  -H 'Content-Type: video/mp4' --data-binary @/tmp/sample.mp4

# Poll until status == "Ready"
curl -fsS "http://127.0.0.1:8080/v1/uploads/${ASSET_ID}" | python3 -m json.tool
curl -fsS "http://127.0.0.1:8080/v1/assets" | python3 -m json.tool
```

The returned `file_url` (`file:///var/lib/streamcore-origin/<asset_id>.mp4`) is immediately cached inside `JitChunkMinter` and ready for EPG scheduling.

---

## Recipe 6 — Scheduled Linear Playout (EPG) + Live Cut-Over

```bash
# Load a 2-show EPG playlist (replace file_url values from /v1/assets)
curl -fsS -X PUT http://127.0.0.1:8080/v1/channels/linear-1/epg \
  -H 'Content-Type: application/json' \
  -d '[
    {"program_id":"morning-a","title":"Morning Show","asset_url":"file:///var/lib/streamcore-origin/ASSET_A.mp4","start_gop":0,"end_gop":2},
    {"program_id":"news-b","title":"Evening News","asset_url":"file:///var/lib/streamcore-origin/ASSET_B.mp4","start_gop":0,"end_gop":3}
  ]'

# Advance playout deterministically one GOP at a time
curl -fsS -X POST http://127.0.0.1:8080/v1/channels/linear-1/epg/step | python3 -m json.tool

# Cut to breaking live feed (suspends VOD stepping)
curl -fsS -X POST http://127.0.0.1:8080/v1/channels/linear-1/switch-live | python3 -m json.tool

# Push live "MOQ1"-framed bytes (see Recipe 7), then cut back to VOD cleanly
# (VOD resumes at or after live last_end_pts_us with zero backward PTS jump)
curl -fsS -X POST http://127.0.0.1:8080/v1/channels/linear-1/switch-vod | python3 -m json.tool
curl -fsS -X POST http://127.0.0.1:8080/v1/channels/linear-1/epg/step | python3 -m json.tool
```

---

## Recipe 7 — Track-Filtered `"MOQ1"` Streaming & History Rewind

```bash
# Pull up to 5 audio-only MOQ1 frames starting -30 seconds from live edge
curl -fsS "http://127.0.0.1:8080/v1/channels/linear-1/stream?tracks=audio&offset_ms=-30000&limit=5" \
  -o /tmp/audio_only.moq1

# Pull full A/V from live edge
curl -fsS "http://127.0.0.1:8080/v1/channels/linear-1/stream?tracks=av&offset_ms=0&limit=10" \
  -o /tmp/av_live.moq1
```

To push live `"MOQ1"` frames into `POST /v1/channels/linear-1/ingest`, encode each chunk with `streamcore::moq::encode_frame` (Rust) or `moq_encode_frame` (C++), ensuring valid CRC-32C trailers (corrupted frames return HTTP `400`).

To also serve the feed as Low-Latency HLS, upload the encoder's CMAF init segment once, then publish over a single long-lived chunked request:

```bash
curl -fsS -X PUT --data-binary @init.mp4 http://127.0.0.1:8080/v1/channels/linear-1/hls/init
encoder | curl -fsS -X POST -T - http://127.0.0.1:8080/v1/channels/linear-1/ingest
# Play: http://127.0.0.1:8080/v1/channels/linear-1/hls/master.m3u8
```

- Each frame must be one MP4 sample (length-prefixed H.264/HEVC, raw AAC) lasting at most 334 ms, in decode order. Frames that cannot be packaged are counted in `hls_rejected_frames` in the channel telemetry.
- A channel accepts one publisher at a time (`409` otherwise) and drops one that is silent for 10 s.
- Use keyframes every 2-4 s; longer GOPs are split, which delays joining. Only live ingest is packaged, not EPG or minted VOD.
- Apple players require HTTP/2 for low-latency mode, so put a TLS/HTTP/2 proxy or CDN in front.

---

## Recipe 8 — Embedded Linux / DSP Static Deployment (`-fno-exceptions -fno-rtti`)

```bash
# Native or cross-compiled static library build (zero exceptions, zero RTTI, zero Python)
cmake --preset embedded
cmake --build --preset embedded
ctest --preset embedded --output-on-failure

# For ARM64 cross-compilation, supply a CMake toolchain file:
# cmake -S . -B build/arm64-embedded -G Ninja \
#   -DCMAKE_TOOLCHAIN_FILE=/path/to/aarch64-linux-gnu.cmake \
#   -DCMAKE_BUILD_TYPE=Release -DSC_EMBEDDED_PROFILE=ON -DSC_BUILD_SHARED=OFF -DSC_BUILD_TESTS=OFF
```

Verify hardware V4L2 M2M presence on the target board by running `./build/embedded/tests/test_hal` and reading `v4l2_m2m_devices=<N>`.

---

## Recipe 9 — Python Zero-Copy Analytics / ML Pipeline

```bash
cmake --preset release
PYTHONPATH=build/release/bindings/python python3 bindings/python/tests/test_streamcore.py
```

For `nanobind` + NumPy `ndarray` wheels in a dedicated virtualenv:

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install nanobind scikit-build-core numpy
cmake -S . -B build/nb -G Ninja -DSC_PYTHON_BACKEND=NANOBIND -DCMAKE_BUILD_TYPE=Release
cmake --build build/nb --target streamcore_py
```

---

## Recipe 10 — Troubleshooting & Tuning Matrix

| Symptom / Error | Root Cause | Fix |
| --- | --- | --- |
| `SC_ERR_ARENA_PINNED (-4)` | Active `ChunkRef`/`ChunkGuard`/`memoryview` holds a pin on the oldest GOP when the RAM ring wraps | Drop `ChunkGuard`s immediately after socket write, close/unsubscribe stalled clients, increase `ring_cache_bytes`, or enable `mmap` spillover |
| `CaUsedAsEndEntity` in QUIC TLS handshake | Self-signed cert has `basicConstraints=CA:TRUE` (rejected by `rustls-webpki`) | Generate a proper CA + leaf cert with `CA:FALSE`, `keyUsage=digitalSignature`, `extendedKeyUsage=serverAuth`, and matching `subjectAltName` (see `services/edge-hub/src/tls.rs`) |
| `stddef.h file not found` in `bindgen` | `libclang` installed without Clang's builtin resource headers | `streamcore-sys/build.rs` auto-adds `-isystem $(cc -print-file-name=include)`; ensure `gcc`/`cc` matches `CC` env var |
| `HTTP 400` on `POST /v1/channels/{id}/ingest` | Bad `"MOQ1"` magic/version, truncated frame, or CRC-32C mismatch | Encode using `moq_encode_frame` / `streamcore::moq::encode_frame`; never truncate payloads mid-frame |
| `origin GET ... returned HTTP 200 (expected 206)` | Remote HTTP server ignores `Range` headers | Enable `Accept-Ranges: bytes` and disable gzip on `.mp4` responses |
| Local audio scratches on Bluetooth headphones | Output delay $D_{out}$ uncompensated or RT callback allocating/locking | Call `set_audio_output_latency_us(d_out_us)` (e.g., `180000` for A2DP), keep 5 GHz Wi-Fi for fan-out, and read PCM solely via `SpscAudioRing` |
| `check_include_file("linux/videodev2.h")` returns false | Strict `-std=c11` lacks POSIX `struct timespec` | Fixed in `hal/CMakeLists.txt` via `check_include_file_cxx`; clear old cache with `-USC_HAVE_V4L2_HEADER` if upgrading an older build dir |
