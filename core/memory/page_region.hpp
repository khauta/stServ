#ifndef STREAMCORE_CORE_MEMORY_PAGE_REGION_HPP
#define STREAMCORE_CORE_MEMORY_PAGE_REGION_HPP

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <new>

#if defined(__linux__) || defined(__APPLE__)
#  include <sys/mman.h>
#  define SC_PAGE_REGION_MMAP 1
#else
#  define SC_PAGE_REGION_MMAP 0
#endif

#if defined(__SANITIZE_ADDRESS__)
#  define SC_HAVE_ASAN 1
#elif defined(__has_feature)
#  if __has_feature(address_sanitizer)
#    define SC_HAVE_ASAN 1
#  endif
#endif
#if defined(SC_HAVE_ASAN)
#  include <sanitizer/asan_interface.h>
#endif

namespace streamcore {

/*
 * Pools recycle memory without calling free(), which blinds ASan to stale
 * reads. Poisoning dead pool bytes restores use-after-reclaim detection.
 */
inline void pool_poison([[maybe_unused]] const void* p, [[maybe_unused]] size_t n) noexcept {
#if defined(SC_HAVE_ASAN)
    if (p != nullptr && n != 0u) {
        __asan_poison_memory_region(p, n);
    }
#endif
}

inline void pool_unpoison([[maybe_unused]] const void* p, [[maybe_unused]] size_t n) noexcept {
#if defined(SC_HAVE_ASAN)
    if (p != nullptr && n != 0u) {
        __asan_unpoison_memory_region(p, n);
    }
#endif
}

/**
 * Zero-filled, pre-faulted, page-aligned memory obtained once at startup.
 * Regions of at least 2 MiB are 2 MiB-aligned and advised for transparent huge
 * pages; whether the kernel grants them depends on the host THP setting.
 */
class PageRegion {
public:
    static constexpr size_t kPageSize = 4096u;
    static constexpr size_t kHugePageSize = 2u * 1024u * 1024u;

    PageRegion() noexcept = default;
    ~PageRegion() noexcept { release(); }
    PageRegion(const PageRegion&) = delete;
    PageRegion& operator=(const PageRegion&) = delete;
    PageRegion(PageRegion&&) = delete;
    PageRegion& operator=(PageRegion&&) = delete;

    [[nodiscard]] bool allocate(size_t bytes) noexcept {
        release();
        if (bytes == 0u || bytes > SIZE_MAX / 2u) {
            return false;
        }
        const size_t align = bytes >= kHugePageSize ? kHugePageSize : kPageSize;
        const size_t len = (bytes + kPageSize - 1u) & ~(kPageSize - 1u);
#if SC_PAGE_REGION_MMAP
        const size_t map_len = align > kPageSize ? len + align : len;
        void* raw = ::mmap(nullptr, map_len, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        if (raw == MAP_FAILED) {
            return false;
        }
        const size_t misalign = reinterpret_cast<uintptr_t>(raw) & (align - 1u);
        const size_t skip = misalign == 0u ? 0u : align - misalign;
        data_ = static_cast<uint8_t*>(raw) + skip;
        map_base_ = raw;
        map_len_ = map_len;
#  if defined(MADV_HUGEPAGE)
        if (align == kHugePageSize) {
            (void)::madvise(data_, len, MADV_HUGEPAGE); // Best effort.
        }
#  endif
#else
        data_ = static_cast<uint8_t*>(::operator new(len, std::align_val_t(align), std::nothrow));
        if (data_ == nullptr) {
            return false;
        }
        align_ = align;
#endif
        size_ = len;
        std::memset(data_, 0, len); // Fault every page in now, not on the media path.
        return true;
    }

    void release() noexcept {
        if (data_ == nullptr) {
            return;
        }
        pool_unpoison(data_, size_);
#if SC_PAGE_REGION_MMAP
        (void)::munmap(map_base_, map_len_);
        map_base_ = nullptr;
        map_len_ = 0;
#else
        ::operator delete(data_, std::align_val_t(align_));
#endif
        data_ = nullptr;
        size_ = 0;
    }

    [[nodiscard]] uint8_t* data() const noexcept { return data_; }
    [[nodiscard]] size_t size() const noexcept { return size_; }

private:
    uint8_t* data_ = nullptr;
    size_t size_ = 0;
#if SC_PAGE_REGION_MMAP
    void* map_base_ = nullptr;
    size_t map_len_ = 0;
#else
    size_t align_ = kPageSize;
#endif
};

} // namespace streamcore

#endif // STREAMCORE_CORE_MEMORY_PAGE_REGION_HPP
