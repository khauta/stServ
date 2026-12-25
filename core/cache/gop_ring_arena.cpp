#include "core/cache/gop_ring_arena.hpp"
#include "core/memory/slab_allocator.hpp"
#include "core/memory/spsc_ring_buffer.hpp"

#include <cstring>
#include <new>

#if defined(__linux__) || defined(__unix__) || defined(__APPLE__)
#  include <fcntl.h>
#  include <sys/mman.h>
#  include <sys/stat.h>
#  include <unistd.h>
#  define SC_HAVE_POSIX_MMAP 1
#else
#  define SC_HAVE_POSIX_MMAP 0
#endif

namespace streamcore {

namespace {

constexpr size_t kMinRamBudget = 4096u;
constexpr uint32_t kDefaultMaxGops = 1024u;
constexpr uint32_t kDefaultMaxChunks = 65536u;

} // namespace

ErrorCode GopRingArena::init(const GopArenaConfig& cfg) noexcept {
    if (cfg.ram_budget_bytes < kMinRamBudget || cfg.ram_budget_bytes > SIZE_MAX / 2u ||
        cfg.mmap_spillover_bytes > SIZE_MAX / 2u) {
        return ErrorCode::InvalidArg;
    }

    std::lock_guard<std::mutex> lock(index_mutex_);
    if (ram_data_ != nullptr) {
        destroy();
    }

    const size_t ram_cap = align_up(cfg.ram_budget_bytes, kCacheLineSize);

    uint32_t max_gops = cfg.max_gops;
    if (max_gops == 0) {
        const size_t est = ram_cap / (64u * 1024u);
        max_gops = est < 64u ? 64u : (est > kDefaultMaxGops ? kDefaultMaxGops : static_cast<uint32_t>(est));
    }
    uint32_t max_chunks = cfg.max_chunks;
    if (max_chunks == 0) {
        const size_t est = ram_cap / 2048u;
        max_chunks =
            est < 256u ? 256u : (est > kDefaultMaxChunks ? kDefaultMaxChunks : static_cast<uint32_t>(est));
    }

    const ErrorCode epoch_rc = epoch_.init(cfg.max_epoch_readers);
    if (epoch_rc != ErrorCode::Ok) {
        return epoch_rc;
    }
    GopSlot* gops = new (std::nothrow) GopSlot[max_gops];
    ChunkControlBlock* chunks = new (std::nothrow) ChunkControlBlock[max_chunks];

    if (gops == nullptr || chunks == nullptr || !ram_region_.allocate(ram_cap)) {
        delete[] gops;
        delete[] chunks;
        return ErrorCode::NoMemory;
    }

    ram_data_ = ram_region_.data();
    pool_poison(ram_data_, ram_cap);
    ram_ring_.reset(ram_cap);
    gop_slots_ = gops;
    chunk_slots_ = chunks;
    max_gops_ = max_gops;
    max_chunks_ = max_chunks;

    oldest_gop_id_ = 0;
    next_gop_id_ = 0;
    oldest_chunk_index_ = 0;
    next_chunk_index_ = 0;
    oldest_ram_gop_id_ = 0;
    oldest_ram_chunk_index_ = 0;
    live_ram_chunks_ = 0;
    live_spilled_chunks_ = 0;
    live_spilled_gops_ = 0;
    evicted_gops_ = 0;
    pinned_rejections_ = 0;
    epoch_stalls_ = 0;

    if (cfg.enable_mmap_spillover && cfg.mmap_spillover_bytes > 0) {
        if (!init_mmap_spillover(cfg)) {
            ram_region_.release();
            ram_data_ = nullptr;
            delete[] gop_slots_;
            gop_slots_ = nullptr;
            delete[] chunk_slots_;
            chunk_slots_ = nullptr;
            ram_ring_.reset(0);
            max_gops_ = 0;
            max_chunks_ = 0;
            return ErrorCode::MmapError;
        }
    }

    return ErrorCode::Ok;
}

void GopRingArena::destroy() noexcept {
    epoch_.destroy();
    destroy_mmap_spillover();
    ram_region_.release();
    ram_data_ = nullptr;
    published_oldest_gop_.store(0, std::memory_order_relaxed);
    published_next_gop_.store(0, std::memory_order_relaxed);
    delete[] gop_slots_;
    gop_slots_ = nullptr;
    delete[] chunk_slots_;
    chunk_slots_ = nullptr;
    ram_ring_.reset(0);
    max_gops_ = 0;
    max_chunks_ = 0;
    oldest_gop_id_ = 0;
    next_gop_id_ = 0;
    oldest_chunk_index_ = 0;
    next_chunk_index_ = 0;
    oldest_ram_gop_id_ = 0;
    oldest_ram_chunk_index_ = 0;
    live_ram_chunks_ = 0;
    live_spilled_chunks_ = 0;
    live_spilled_gops_ = 0;
}

bool GopRingArena::init_mmap_spillover(const GopArenaConfig& cfg) noexcept {
#if SC_HAVE_POSIX_MMAP
    if (cfg.mmap_spillover_path == nullptr || cfg.mmap_spillover_path[0] == '\0') {
        return false;
    }
    const size_t cap = align_up(cfg.mmap_spillover_bytes, 4096u);
    int fd = ::open(cfg.mmap_spillover_path, O_RDWR | O_CREAT | O_TRUNC, 0600);
    if (fd < 0) {
        return false;
    }
    if (::ftruncate(fd, static_cast<off_t>(cap)) != 0) {
        ::close(fd);
        return false;
    }
    void* mapped = ::mmap(nullptr, cap, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (mapped == MAP_FAILED) {
        ::close(fd);
        return false;
    }
    mmap_data_ = static_cast<uint8_t*>(mapped);
    mmap_capacity_ = cap;
    mmap_fd_ = fd;
    mmap_enabled_ = true;
    mmap_ring_.reset(cap);
    pool_poison(mmap_data_, mmap_capacity_);
    return true;
#else
    (void)cfg;
    return false;
#endif
}

void GopRingArena::destroy_mmap_spillover() noexcept {
#if SC_HAVE_POSIX_MMAP
    if (mmap_data_ != nullptr) {
        pool_unpoison(mmap_data_, mmap_capacity_);
        ::munmap(mmap_data_, mmap_capacity_);
        mmap_data_ = nullptr;
    }
    if (mmap_fd_ >= 0) {
        ::close(mmap_fd_);
        mmap_fd_ = -1;
    }
#endif
    mmap_capacity_ = 0;
    mmap_enabled_ = false;
    mmap_ring_.reset(0);
}

GopEntry GopRingArena::snapshot_gop(const GopSlot& slot) noexcept {
    GopEntry entry;
    entry.gop_id = slot.gop_id;
    entry.start_pts_us = slot.start_pts_us;
    entry.end_pts_us = slot.end_pts_us;
    entry.byte_offset = slot.byte_offset;
    entry.byte_length = slot.byte_length;
    entry.audio_sync_offset = slot.audio_sync_offset;
    entry.audio_sync_pts_us = slot.audio_sync_pts_us;
    entry.first_chunk_index = slot.first_chunk_index;
    entry.chunk_count = slot.chunk_count;
    entry.ref_count = slot.active_refs.load(std::memory_order_acquire);
    entry.spilled = slot.spilled;
    entry.has_audio_sync = slot.has_audio_sync;
    entry.valid = slot.valid;
    return entry;
}

/**
 * Make a GOP unreachable to lock-free readers and prove nobody is using it.
 * On success the caller owns its memory exclusively and must then either evict
 * it or move it and relink. On failure its contents are untouched and it stays
 * visible to the mutex-guarded lookups; if it was already unlinked it stays so,
 * which lets the next attempt resume instead of competing with new readers.
 */
bool GopRingArena::quiesce_gop(GopSlot& gop) noexcept {
    if (gop.active_refs.load(std::memory_order_acquire) != 0) {
        ++pinned_rejections_;
        return false;
    }
    if (gop.quiesce_target == 0) {
        gop.live_key.store(0, std::memory_order_seq_cst);
        gop.quiesce_target = epoch_.advance();
    }
    if (!epoch_.wait_for_grace(gop.quiesce_target)) {
        ++pinned_rejections_;
        ++epoch_stalls_;
        return false;
    }
    // A reader may have promoted a view to a ChunkRef before the grace period ended.
    if (gop.active_refs.load(std::memory_order_acquire) != 0) {
        ++pinned_rejections_;
        return false;
    }
    return true;
}

ErrorCode GopRingArena::ensure_metadata_capacity(bool need_new_gop) noexcept {
    while ((next_chunk_index_ - oldest_chunk_index_) >= max_chunks_) {
        if (next_gop_id_ == oldest_gop_id_) {
            return ErrorCode::ArenaFull;
        }
        ErrorCode rc = evict_oldest_global_gop();
        if (rc != ErrorCode::Ok) {
            return rc;
        }
    }
    if (need_new_gop) {
        while ((next_gop_id_ - oldest_gop_id_) >= max_gops_) {
            ErrorCode rc = evict_oldest_global_gop();
            if (rc != ErrorCode::Ok) {
                return rc;
            }
        }
    }
    return ErrorCode::Ok;
}

ErrorCode GopRingArena::evict_oldest_spilled_gop() noexcept {
    if (live_spilled_gops_ == 0 || oldest_gop_id_ >= oldest_ram_gop_id_) {
        return ErrorCode::NotFound;
    }
    GopSlot& gop = *gop_slot(oldest_gop_id_);
    if (!quiesce_gop(gop)) {
        return ErrorCode::ArenaPinned;
    }

    const uint64_t count = gop.chunk_count;
    for (uint64_t i = 0; i < count; ++i) {
        ChunkControlBlock& cb = *chunk_slot(oldest_chunk_index_);
        const size_t removed = cb.aligned_size;
        pool_poison(cb.data, removed);
        cb.valid = 0;
        cb.owner_pin = nullptr;
        cb.data = nullptr;
        cb.size = 0;
        cb.aligned_size = 0;
        cb.in_mmap = 0;
        ++oldest_chunk_index_;
        --live_spilled_chunks_;

        const size_t next_oldest_off =
            live_spilled_chunks_ > 0 ? static_cast<size_t>(chunk_slot(oldest_chunk_index_)->arena_offset) : 0;
        mmap_ring_.note_oldest_removed(removed, static_cast<size_t>(live_spilled_chunks_), next_oldest_off);
    }

    gop.valid = 0;
    gop.spilled = 0;
    gop.chunk_count = 0;
    ++oldest_gop_id_;
    --live_spilled_gops_;
    ++evicted_gops_;
    published_oldest_gop_.store(oldest_gop_id_, std::memory_order_release);
    return ErrorCode::Ok;
}

ErrorCode GopRingArena::evict_oldest_global_gop() noexcept {
    if (oldest_gop_id_ >= next_gop_id_) {
        return ErrorCode::NotFound;
    }
    if (live_spilled_gops_ > 0) {
        return evict_oldest_spilled_gop();
    }
    // No spilled GOPs exist; evict oldest RAM GOP permanently (do not spill).
    GopSlot& gop = *gop_slot(oldest_ram_gop_id_);
    if (!quiesce_gop(gop)) {
        return ErrorCode::ArenaPinned;
    }

    const uint64_t count = gop.chunk_count;
    for (uint64_t i = 0; i < count; ++i) {
        ChunkControlBlock& cb = *chunk_slot(oldest_ram_chunk_index_);
        const size_t removed = cb.aligned_size;
        pool_poison(cb.data, removed);
        cb.valid = 0;
        cb.owner_pin = nullptr;
        cb.data = nullptr;
        cb.size = 0;
        cb.aligned_size = 0;
        ++oldest_ram_chunk_index_;
        ++oldest_chunk_index_;
        --live_ram_chunks_;

        const size_t next_oldest_off =
            live_ram_chunks_ > 0 ? static_cast<size_t>(chunk_slot(oldest_ram_chunk_index_)->arena_offset) : 0;
        ram_ring_.note_oldest_removed(removed, static_cast<size_t>(live_ram_chunks_), next_oldest_off);
    }

    gop.valid = 0;
    gop.chunk_count = 0;
    ++oldest_ram_gop_id_;
    ++oldest_gop_id_;
    ++evicted_gops_;
    published_oldest_gop_.store(oldest_gop_id_, std::memory_order_release);
    return ErrorCode::Ok;
}

ErrorCode GopRingArena::spill_gop_to_mmap(GopSlot& gop) noexcept {
    if (!mmap_enabled_ || mmap_data_ == nullptr || gop.chunk_count == 0) {
        return ErrorCode::MmapError;
    }

    // Check total aligned size fits inside the mmap spillover ring.
    size_t total_needed = 0;
    for (uint64_t i = 0; i < gop.chunk_count; ++i) {
        total_needed += chunk_slot(gop.first_chunk_index + i)->aligned_size;
    }
    if (total_needed == 0 || total_needed > mmap_capacity_) {
        return ErrorCode::ArenaFull;
    }

    // Reserve and copy chunk-by-chunk into mmap. Since active_refs == 0 and we
    // hold index_mutex_, no reader holds pointers into this GOP's RAM slots.
    // Note: save RAM backup offsets only if needed? Here we ensure space for the
    // entire GOP before mutating any chunk control block by checking worst-case
    // contiguous tail space first.
    while (live_spilled_gops_ > 0) {
        // Compute whether all chunks would fit without overlapping oldest spilled chunk.
        BipRing sim = mmap_ring_;
        size_t sim_live = static_cast<size_t>(live_spilled_chunks_);
        const size_t oldest_off =
            sim_live > 0 ? static_cast<size_t>(chunk_slot(oldest_chunk_index_)->arena_offset) : 0;
        bool all_fit = true;
        for (uint64_t i = 0; i < gop.chunk_count; ++i) {
            const size_t alen = chunk_slot(gop.first_chunk_index + i)->aligned_size;
            size_t off = 0;
            bool will_wrap = false;
            if (!sim.try_peek_fit(alen, sim_live, oldest_off, off, will_wrap)) {
                all_fit = false;
                break;
            }
            sim.commit(off, alen, will_wrap);
            ++sim_live;
        }
        if (all_fit) {
            break;
        }
        ErrorCode rc = evict_oldest_spilled_gop();
        if (rc != ErrorCode::Ok) {
            return rc;
        }
    }

    // Now copy all chunks of this GOP into mmap.
    uint64_t first_spill_offset = 0;
    for (uint64_t i = 0; i < gop.chunk_count; ++i) {
        ChunkControlBlock& cb = *chunk_slot(gop.first_chunk_index + i);
        size_t off = 0;
        bool will_wrap = false;
        const size_t oldest_off =
            live_spilled_chunks_ > 0 ? static_cast<size_t>(chunk_slot(oldest_chunk_index_)->arena_offset) : 0;
        if (!mmap_ring_.try_peek_fit(cb.aligned_size,
                                     static_cast<size_t>(live_spilled_chunks_),
                                     oldest_off,
                                     off,
                                     will_wrap)) {
            return ErrorCode::MmapError;
        }
        pool_unpoison(mmap_data_ + off, cb.size);
        std::memcpy(mmap_data_ + off, cb.data, cb.size);
        pool_poison(cb.data, cb.aligned_size);
        mmap_ring_.commit(off, cb.aligned_size, will_wrap);

        const size_t removed_ram = cb.aligned_size;
        cb.data = mmap_data_ + off;
        cb.arena_offset = static_cast<uint64_t>(off);
        cb.in_mmap = 1;
        cb.flags |= kChunkFlagMmapBacked;

        ++oldest_ram_chunk_index_;
        --live_ram_chunks_;
        ++live_spilled_chunks_;

        const size_t next_ram_oldest =
            live_ram_chunks_ > 0 ? static_cast<size_t>(chunk_slot(oldest_ram_chunk_index_)->arena_offset) : 0;
        ram_ring_.note_oldest_removed(removed_ram, static_cast<size_t>(live_ram_chunks_), next_ram_oldest);

        if (i == 0) {
            first_spill_offset = static_cast<uint64_t>(off);
        }
    }

    gop.byte_offset = first_spill_offset;
    gop.spilled = 1;
    ++oldest_ram_gop_id_;
    ++live_spilled_gops_;
    return ErrorCode::Ok;
}

ErrorCode GopRingArena::evict_or_spill_oldest_ram_gop() noexcept {
    if (oldest_ram_gop_id_ >= next_gop_id_) {
        return ErrorCode::NotFound;
    }
    GopSlot& gop = *gop_slot(oldest_ram_gop_id_);
    if (!quiesce_gop(gop)) {
        return ErrorCode::ArenaPinned;
    }

    if (mmap_enabled_) {
        ErrorCode spill_rc = spill_gop_to_mmap(gop);
        if (spill_rc == ErrorCode::Ok) {
            relink_gop(gop); // Reachable again, now at its mmap address.
            return ErrorCode::Ok;
        }
        if (spill_rc == ErrorCode::ArenaPinned) {
            relink_gop(gop);
            return ErrorCode::ArenaPinned;
        }
        // Oversized GOP cannot fit in mmap spillover: drain unpinned spilled GOPs
        // first so global history stays contiguous without stranding pinned refs.
        while (live_spilled_gops_ > 0) {
            ErrorCode ev_rc = evict_oldest_spilled_gop();
            if (ev_rc != ErrorCode::Ok) {
                relink_gop(gop);
                return ev_rc;
            }
        }
    }

    const uint64_t count = gop.chunk_count;
    for (uint64_t i = 0; i < count; ++i) {
        ChunkControlBlock& cb = *chunk_slot(oldest_ram_chunk_index_);
        const size_t removed = cb.aligned_size;
        pool_poison(cb.data, removed);
        cb.valid = 0;
        cb.owner_pin = nullptr;
        cb.data = nullptr;
        cb.size = 0;
        cb.aligned_size = 0;
        cb.in_mmap = 0;
        ++oldest_ram_chunk_index_;
        ++oldest_chunk_index_;
        --live_ram_chunks_;

        const size_t next_oldest_off =
            live_ram_chunks_ > 0 ? static_cast<size_t>(chunk_slot(oldest_ram_chunk_index_)->arena_offset) : 0;
        ram_ring_.note_oldest_removed(removed, static_cast<size_t>(live_ram_chunks_), next_oldest_off);
    }

    gop.valid = 0;
    gop.chunk_count = 0;
    ++oldest_ram_gop_id_;
    ++oldest_gop_id_;
    ++evicted_gops_;
    published_oldest_gop_.store(oldest_gop_id_, std::memory_order_release);
    return ErrorCode::Ok;
}

ErrorCode GopRingArena::reserve_ram(size_t aligned_len,
                                    size_t& out_offset,
                                    bool& out_will_wrap) noexcept {
    if (aligned_len == 0 || aligned_len > ram_ring_.capacity) {
        return ErrorCode::ArenaFull;
    }

    for (;;) {
        const size_t oldest_off =
            live_ram_chunks_ > 0 ? static_cast<size_t>(chunk_slot(oldest_ram_chunk_index_)->arena_offset) : 0;
        if (ram_ring_.try_peek_fit(aligned_len,
                                   static_cast<size_t>(live_ram_chunks_),
                                   oldest_off,
                                   out_offset,
                                   out_will_wrap)) {
            return ErrorCode::Ok;
        }
        ErrorCode rc = evict_or_spill_oldest_ram_gop();
        if (rc != ErrorCode::Ok) {
            return rc;
        }
    }
}

ErrorCode GopRingArena::append_chunk(const ChunkDesc& desc,
                                     const uint8_t* payload,
                                     size_t len,
                                     ChunkRef* out_ref) noexcept {
    if (ram_data_ == nullptr || (len > 0 && payload == nullptr)) {
        return ErrorCode::InvalidArg;
    }

    const size_t aligned_len = align_up(len == 0 ? 1u : len, kCacheLineSize);
    if (aligned_len > ram_ring_.capacity) {
        return ErrorCode::ArenaFull;
    }

    std::lock_guard<std::mutex> lock(index_mutex_);

    const bool has_live_gop = (next_gop_id_ > oldest_gop_id_);
    const bool start_new_gop = !has_live_gop || desc.is_keyframe();

    // Ensure metadata pool capacity before touching the RAM ring.
    ErrorCode rc = ensure_metadata_capacity(start_new_gop);
    if (rc != ErrorCode::Ok) {
        return rc;
    }

    // Reserve contiguous RAM bytes (evicting or spilling unpinned oldest GOPs).
    size_t offset = 0;
    bool will_wrap = false;
    rc = reserve_ram(aligned_len, offset, will_wrap);
    if (rc != ErrorCode::Ok) {
        return rc;
    }

    // Re-check whether eviction emptied/spilled all RAM GOPs (never mix RAM and mmap
    // chunks inside the same GOP slot).
    const bool open_new_gop = (next_gop_id_ <= oldest_ram_gop_id_) || desc.is_keyframe();
    if (open_new_gop && (next_gop_id_ - oldest_gop_id_) >= max_gops_) {
        rc = ensure_metadata_capacity(true);
        if (rc != ErrorCode::Ok) {
            return rc;
        }
        // Re-check RAM fit in case evicting oldest_gop touched RAM.
        rc = reserve_ram(aligned_len, offset, will_wrap);
        if (rc != ErrorCode::Ok) {
            return rc;
        }
    }

    pool_unpoison(ram_data_ + offset, len);
    if (len > 0) {
        std::memcpy(ram_data_ + offset, payload, len);
    }
    ram_ring_.commit(offset, aligned_len, will_wrap);

    const uint64_t cidx = next_chunk_index_++;
    ++live_ram_chunks_;

    GopSlot* gop = nullptr;
    if (open_new_gop) {
        const uint64_t gid = next_gop_id_++;
        gop = gop_slot(gid);
        gop->active_refs.store(0, std::memory_order_relaxed);
        gop->gop_id = gid;
        gop->start_pts_us = desc.pts_us;
        gop->end_pts_us = saturating_add(desc.pts_us, static_cast<int64_t>(desc.duration_us));
        gop->byte_offset = static_cast<uint64_t>(offset);
        gop->byte_length = static_cast<uint64_t>(aligned_len);
        gop->audio_sync_offset = 0;
        gop->audio_sync_pts_us = 0;
        gop->first_chunk_index = cidx;
        gop->chunk_count = 1;
        gop->spilled = 0;
        gop->has_audio_sync = 0;
        gop->valid = 1;
        if (oldest_ram_gop_id_ > gid) {
            oldest_ram_gop_id_ = gid;
        }
    } else {
        gop = gop_slot(next_gop_id_ - 1);
        const int64_t chunk_end_pts = saturating_add(desc.pts_us, static_cast<int64_t>(desc.duration_us));
        if (chunk_end_pts > gop->end_pts_us) {
            gop->end_pts_us = chunk_end_pts;
        }
        gop->byte_length += static_cast<uint64_t>(aligned_len);
        ++gop->chunk_count;
    }

    if (desc.is_audio() && gop->has_audio_sync == 0) {
        gop->audio_sync_offset = static_cast<uint64_t>(offset);
        gop->audio_sync_pts_us = desc.pts_us;
        gop->has_audio_sync = 1;
    }

    ChunkControlBlock* cb = chunk_slot(cidx);
    cb->ref_count.store(0, std::memory_order_relaxed);
    cb->owner_pin = &gop->active_refs;
    cb->deleter = nullptr;
    cb->deleter_ctx = nullptr;
    cb->data = ram_data_ + offset;
    cb->size = len;
    cb->aligned_size = aligned_len;
    cb->arena_offset = static_cast<uint64_t>(offset);
    cb->chunk_index = cidx;
    cb->gop_id = gop->gop_id;
    cb->pts_us = desc.pts_us;
    cb->dts_us = desc.dts_us;
    cb->duration_us = desc.duration_us;
    cb->track_mask = desc.normalized_track_mask();
    cb->frame_type = desc.frame_type;
    cb->flags = desc.normalized_flags();
    cb->pool_slot_index = static_cast<uint32_t>(cidx % max_chunks_);
    cb->in_mmap = 0;
    cb->valid = 1;

    // Publish to lock-free readers only after the control block is complete.
    gop->published_chunks.store(gop->chunk_count, std::memory_order_release);
    if (open_new_gop) {
        relink_gop(*gop);
        published_next_gop_.store(next_gop_id_, std::memory_order_release);
    }

    if (out_ref != nullptr) {
        // Under index_mutex_, increment owner_pin before ref_count to preserve invariant.
        gop->active_refs.fetch_add(1, std::memory_order_relaxed);
        cb->ref_count.fetch_add(1, std::memory_order_relaxed);
        *out_ref = ChunkRef::adopt_retained(cb);
    }

    return ErrorCode::Ok;
}

ErrorCode GopRingArena::find_gop_by_id(uint64_t gop_id,
                                       GopEntry* out_entry,
                                       GopPin* out_pin) const noexcept {
    if (ram_data_ == nullptr) {
        return ErrorCode::InvalidState;
    }
    std::lock_guard<std::mutex> lock(index_mutex_);
    if (gop_id < oldest_gop_id_ || gop_id >= next_gop_id_) {
        return ErrorCode::NotFound;
    }
    GopSlot& slot = *const_cast<GopSlot*>(gop_slot(gop_id));
    if (slot.valid == 0 || slot.gop_id != gop_id) {
        return ErrorCode::NotFound;
    }
    if (out_pin != nullptr) {
        slot.active_refs.fetch_add(1, std::memory_order_relaxed);
        *out_pin = GopPin::adopt_retained(&slot.active_refs);
    }
    if (out_entry != nullptr) {
        *out_entry = snapshot_gop(slot);
    }
    return ErrorCode::Ok;
}

ErrorCode GopRingArena::find_gop_by_pts(int64_t pts_us,
                                        GopEntry* out_entry,
                                        GopPin* out_pin) const noexcept {
    if (ram_data_ == nullptr) {
        return ErrorCode::InvalidState;
    }
    std::lock_guard<std::mutex> lock(index_mutex_);
    if (oldest_gop_id_ >= next_gop_id_) {
        return ErrorCode::NotFound;
    }
    const GopSlot* oldest = gop_slot(oldest_gop_id_);
    if (pts_us < oldest->start_pts_us) {
        return ErrorCode::NotFound;
    }

    // Binary search for the rightmost GOP with start_pts_us <= pts_us.
    uint64_t lo = oldest_gop_id_;
    uint64_t hi = next_gop_id_ - 1;
    uint64_t best = lo;
    while (lo <= hi) {
        const uint64_t mid = lo + ((hi - lo) / 2);
        const GopSlot* slot = gop_slot(mid);
        if (slot->valid != 0 && slot->start_pts_us <= pts_us) {
            best = mid;
            lo = mid + 1;
        } else {
            if (mid == 0) {
                break;
            }
            hi = mid - 1;
        }
    }

    GopSlot& found = *const_cast<GopSlot*>(gop_slot(best));
    if (found.valid == 0) {
        return ErrorCode::NotFound;
    }
    if (out_pin != nullptr) {
        found.active_refs.fetch_add(1, std::memory_order_relaxed);
        *out_pin = GopPin::adopt_retained(&found.active_refs);
    }
    if (out_entry != nullptr) {
        *out_entry = snapshot_gop(found);
    }
    return ErrorCode::Ok;
}

ErrorCode GopRingArena::get_previous_gop(uint64_t gop_id,
                                         GopEntry* out_entry,
                                         GopPin* out_pin) const noexcept {
    if (gop_id == 0) {
        return ErrorCode::NotFound;
    }
    return find_gop_by_id(gop_id - 1, out_entry, out_pin);
}

ErrorCode GopRingArena::get_next_gop(uint64_t gop_id,
                                     GopEntry* out_entry,
                                     GopPin* out_pin) const noexcept {
    return find_gop_by_id(gop_id + 1, out_entry, out_pin);
}

ErrorCode GopRingArena::get_chunk_by_index(uint64_t chunk_index, ChunkRef* out_ref) const noexcept {
    if (ram_data_ == nullptr || out_ref == nullptr) {
        return ErrorCode::InvalidArg;
    }
    std::lock_guard<std::mutex> lock(index_mutex_);
    if (chunk_index < oldest_chunk_index_ || chunk_index >= next_chunk_index_) {
        return ErrorCode::NotFound;
    }
    ChunkControlBlock* cb = const_cast<ChunkControlBlock*>(chunk_slot(chunk_index));
    if (cb->valid == 0 || cb->chunk_index != chunk_index || cb->owner_pin == nullptr) {
        return ErrorCode::NotFound;
    }
    // Preserve *owner_pin >= sum(ref_count) invariant under index_mutex_.
    cb->owner_pin->fetch_add(1, std::memory_order_relaxed);
    cb->ref_count.fetch_add(1, std::memory_order_relaxed);
    *out_ref = ChunkRef::adopt_retained(cb);
    return ErrorCode::Ok;
}

ErrorCode GopRingArena::get_gop_chunks(uint64_t gop_id,
                                       uint32_t track_mask,
                                       ChunkRef* out_refs,
                                       size_t max_refs,
                                       size_t* out_count) const noexcept {
    if (ram_data_ == nullptr || out_count == nullptr) {
        return ErrorCode::InvalidArg;
    }
    *out_count = 0;

    std::lock_guard<std::mutex> lock(index_mutex_);
    if (gop_id < oldest_gop_id_ || gop_id >= next_gop_id_) {
        return ErrorCode::NotFound;
    }
    const GopSlot& gop = *gop_slot(gop_id);
    if (gop.valid == 0 || gop.gop_id != gop_id) {
        return ErrorCode::NotFound;
    }

    size_t matched = 0;
    for (uint64_t i = 0; i < gop.chunk_count; ++i) {
        const uint64_t cidx = gop.first_chunk_index + i;
        ChunkControlBlock* cb = const_cast<ChunkControlBlock*>(chunk_slot(cidx));
        if (cb->valid == 0 || cb->owner_pin == nullptr) {
            continue;
        }
        if ((cb->track_mask & track_mask) == 0u) {
            continue;
        }
        if (out_refs != nullptr && matched < max_refs) {
            cb->owner_pin->fetch_add(1, std::memory_order_relaxed);
            cb->ref_count.fetch_add(1, std::memory_order_relaxed);
            out_refs[matched] = ChunkRef::adopt_retained(cb);
        }
        ++matched;
    }
    *out_count = matched;
    return ErrorCode::Ok;
}

ErrorCode GopRingArena::view_chunk(const EpochDomain::Guard& guard,
                                   uint64_t gop_id,
                                   uint64_t ordinal_in_gop,
                                   ChunkView* out_view) const noexcept {
    if (out_view == nullptr || !guard.protects(epoch_)) {
        return ErrorCode::InvalidArg;
    }
    *out_view = ChunkView{};
    if (gop_id >= published_next_gop_.load(std::memory_order_acquire)) {
        return ErrorCode::WouldBlock;
    }
    // seq_cst pairs with the unlink in quiesce_gop(). If the key matches, the slot
    // and its chunks cannot be recycled until the guard ends.
    const GopSlot& gop = *gop_slot(gop_id);
    if (gop.live_key.load(std::memory_order_seq_cst) != gop_id + 1u) {
        return ErrorCode::NotFound;
    }
    if (ordinal_in_gop >= gop.published_chunks.load(std::memory_order_acquire)) {
        return ErrorCode::WouldBlock;
    }
    *out_view = ChunkView(const_cast<ChunkControlBlock*>(chunk_slot(gop.first_chunk_index + ordinal_in_gop)));
    return ErrorCode::Ok;
}

ChunkRef GopRingArena::retain(const EpochDomain::Guard& guard, const ChunkView& view) const noexcept {
    if (!view || !guard.protects(epoch_)) {
        return {};
    }
    // The guard blocks reclamation, so pinning cannot race with reuse; a writer
    // mid-eviction re-checks active_refs after the grace period and backs off.
    return ChunkRef::retain_from_live(view.block_);
}

bool GopRingArena::has_gops() const noexcept {
    std::lock_guard<std::mutex> lock(index_mutex_);
    return next_gop_id_ > oldest_gop_id_;
}

uint64_t GopRingArena::oldest_gop_id() const noexcept {
    std::lock_guard<std::mutex> lock(index_mutex_);
    return oldest_gop_id_;
}

uint64_t GopRingArena::latest_gop_id() const noexcept {
    std::lock_guard<std::mutex> lock(index_mutex_);
    return next_gop_id_ > oldest_gop_id_ ? (next_gop_id_ - 1) : 0;
}

GopArenaStats GopRingArena::stats() const noexcept {
    std::lock_guard<std::mutex> lock(index_mutex_);
    GopArenaStats s;
    s.ram_bytes_used = static_cast<uint64_t>(ram_ring_.live_bytes);
    s.ram_bytes_capacity = static_cast<uint64_t>(ram_ring_.capacity);
    s.spilled_bytes_used = static_cast<uint64_t>(mmap_ring_.live_bytes);
    s.spilled_bytes_capacity = static_cast<uint64_t>(mmap_capacity_);
    s.spilled_gops = live_spilled_gops_;
    s.evicted_gops = evicted_gops_;
    s.pinned_rejections = pinned_rejections_;
    s.epoch_stalls = epoch_stalls_;
    s.live_gops = next_gop_id_ - oldest_gop_id_;
    s.live_chunks = next_chunk_index_ - oldest_chunk_index_;
    return s;
}

} // namespace streamcore
