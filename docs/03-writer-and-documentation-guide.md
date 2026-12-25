# 03 — Technical Writer & Documentation Guide

This guide establishes the terminology, voice, accuracy standards, diagram conventions, and review templates used across **`StreamCore`** documentation, API comments, runbooks, and release notes.

---

## 1. Documentation Principles

1. **Ground Every Claim in Verified Code:** Never document a CLI flag, HTTP route, struct field, or benchmark number unless it exists in the codebase and was confirmed by a command output. Label source-only or unverified platform backends explicitly (see [01 §8](01-architecture-and-reference.md#8-platform-hal--verification-status-matrix)).
2. **Distinguish Invariants from Defaults:** Clearly separate *non-negotiable invariants* (e.g., "audio callbacks never allocate or lock", "audio is never shed before video") from *configurable defaults* (e.g., `ring_cache_bytes = 128 MiB`, `target_latency_ms = 150`).
3. **Document Ownership & Lifetime at Every Boundary:** Whenever introducing an ABI function, Rust guard, or Python buffer view, explicitly state: *who owns the reference, how it is cloned, when it must be released, and whether it is safe to outlive the parent object*.
4. **Show Copy-Pasteable Commands:** Every setup or cookbook recipe must include prerequisites, exact command lines, and the **expected observable output** (pass line, HTTP status code, or JSON keys).
5. **Prefer Precision Over Hype:** Avoid vague adjectives ("blazing fast", "enterprise-grade") unless immediately backed by measured data and test conditions (e.g., "32 loopback TLS 1.3 QUIC/MoQ clients in `--release` completed in `2893 ms` with `corrupted=0` and `dropped_audio=0`").

---

## 2. Authoritative Terminology Glossary

Use these exact terms consistently across code comments, specs, UI strings, and guides:

| Term | Exact Definition in `StreamCore` | Avoid Using |
| --- | --- | --- |
| **Chunk** | Single immutable encoded A/V sample or metadata payload stored once in the arena | "Packet" (reserve *packet* for wire-level UDP/QUIC/FEC datagrams) |
| **`ChunkRef`** | 8-byte C++ intrusive atomically ref-counted handle pointing to an immutable `ChunkControlBlock` | "Smart pointer" or "buffer copy" |
| **`ChunkGuard`** | Safe Rust RAII wrapper over `sc_chunk_view_t` + `Arc<EngineInner>` | "Slice handle" |
| **GOP (Group of Pictures)** | Sequence of frames starting at an IDR keyframe (`SC_FRAME_VIDEO_I`) through the frame before the next IDR | "Segment" (reserve *segment* for EPG schedule entries) |
| **GOP Ring Arena** | Contiguous bip-buffer circular RAM cache (+ optional POSIX `mmap` spillover) indexed by `gop_id` and `start_pts_us` | "Circular queue" |
| **Pin (`ArenaPinned`)** | Active `ChunkRef` or `GopPin` preventing circular eviction or `mmap` spillover from overwriting live bytes | "Lock" (pins are lock-free atomics) |
| **MOQ1** | StreamCore's 44-byte big-endian Media over QUIC envelope protected by a 4-byte CRC-32C trailer | "QUIC frame" |
| **SCF1** | StreamCore's 44-byte systematic `GF(2^8)` Reed-Solomon multicast FEC packet format | "XOR parity" |
| **D_out** | Measured hardware/Bluetooth audio output pipeline latency (`audio_output_latency_us`) used to offset local video rendering | "Jitter buffer" |
| **JIT Chunk Minting** | Fetching only the required byte ranges (`HTTP 206`) from a remote origin to mint aligned GOP chunks into the arena on demand | "Pre-transcoding" |
| **EPG Entry** | Scheduled linear playout item (`program_id`, `title`, `asset_url`, `start_gop`, `end_gop`) | "Cron job" |
| **Track Mask** | Bitmask (`SC_TRACK_AUDIO`, `SC_TRACK_VIDEO`, `SC_TRACK_ALL`) filtering fan-out and JIT reads with zero transcoding | "Profile" |

---

## 3. Writing Style & Formatting Standards

- **Headings:** Use sentence or title case consistently; keep H2 sections numbered in long reference guides (`## 1.`, `## 2.`) for easy cross-linking.
- **Units & Formatting:**
  - Always include units in field names and prose: `pts_us` (µs), `target_latency_ms` (ms), `ring_cache_bytes` (bytes), `bitrate_bps` (bps).
  - Use binary prefixes (`KiB`, `MiB`, `GiB`) for RAM/arena budgets and decimal prefixes (`kbps`, `Mbps`, `Gbps`) for network bitrates.
  - Format code identifiers, file paths, CLI flags, env vars, and C/Rust/Python symbols in backticks.
- **Mermaid Diagrams:**
  - Quote node labels containing parentheses, brackets, or slashes: `id["ott-origin (HTTP 206)"]`.
  - Do not embed HTML tags (`<br/>`, `<b>`) inside diagram labels.
  - Use supported diagram types only: `flowchart`, `sequenceDiagram`, `stateDiagram-v2`, `classDiagram`, `erDiagram`, `xychart-beta`.
- **Math & Dollar Signs:** Escape literal dollar signs in prose as `\$` (e.g., `\$120/month`), or place shell variables inside backticks (`$OUT_DIR`, `$ID`). Reserve inline math (`$...$`) strictly for equations or expressions like `$D_{out}$`.

---

## 4. Document Templates

### 4.1 New API / ABI Symbol Template
````markdown
### `sc_engine_<action>`
- **Signature:** `int sc_engine_<action>(sc_engine_t* eng, ...);`
- **Thread-Safety:** Lock-free | Per-client mutex | Global FSM/index mutex.
- **RT-Audio Safe:** Yes (zero alloc, zero lock) | No (control plane only).
- **Ownership:** Caller must call `sc_chunk_release(&out_view)` when `SC_OK` is returned.
- **Errors:** `SC_ERR_INVALID_ARG`, `SC_ERR_WOULD_BLOCK`, ...
- **Example:** Short compilable C11 snippet.
````

### 4.2 Release Note Template
````markdown
## StreamCore vX.Y.Z — YYYY-MM-DD

### ABI & Wire Compatibility
- `SC_ABI_VERSION_PACKED`: `0x00000200` (breaking? yes/no)
- `"MOQ1"` version: `1` (compatible with prior clients? yes/no)
- `"SCF1"` version: `1`

### Added / Changed / Fixed
- Bullet each change with a concrete test name that proves it.

### Verification Evidence
- CTest (`debug`, `release`, `embedded`, `asan-ubsan`, `tsan`): pass counts & timings.
- Rust (`cargo test --workspace`): pass counts.
- `edge-hub` / `ott-origin` benchmarks: exact printed summary lines.

### Known Limitations & Scope Notes
- List any OS backends, codecs, or protocols that remain source-only or unimplemented.
````

---

## 5. Documentation Review Checklist

Before merging any doc update:
- [ ] Every CLI flag matches `clap` / `CMakeLists.txt` verbatim.
- [ ] Every HTTP route and JSON field matches `services/ott-origin/src/api.rs`.
- [ ] Every exported C symbol matches `abi/streamcore.h` and `nm -D`.
- [ ] Commands were run cleanly from the repository root (or working directory is explicitly noted).
- [ ] Unimplemented/source-only features are labeled honestly, never described as running in production.
- [ ] All relative markdown links resolve to existing files and anchors.
- [ ] No stray temporary files or build artifacts are referenced as committed fixtures.
