#ifndef STREAMCORE_FUZZ_FUZZ_INPUT_HPP
#define STREAMCORE_FUZZ_FUZZ_INPUT_HPP

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <span>

/* Active in every build type, unlike assert(). */
#define FUZZ_CHECK(cond)                                                              \
    do {                                                                              \
        if (!(cond)) {                                                                \
            std::fprintf(stderr, "FUZZ_CHECK failed: %s (%s:%d)\n", #cond, __FILE__, __LINE__); \
            std::abort();                                                             \
        }                                                                             \
    } while (false)

/* Bounds-checked reader over fuzzer bytes; yields zeros once exhausted. */
class FuzzInput {
public:
    FuzzInput(const uint8_t* data, size_t size) noexcept : rest_(data, size) {}

    [[nodiscard]] bool empty() const noexcept { return rest_.empty(); }

    uint8_t u8() noexcept {
        if (rest_.empty()) {
            return 0;
        }
        const uint8_t v = rest_.front();
        rest_ = rest_.subspan(1);
        return v;
    }
    uint32_t u32() noexcept {
        uint32_t v = 0;
        for (int i = 0; i < 4; ++i) {
            v = (v << 8u) | u8();
        }
        return v;
    }
    uint64_t u64() noexcept {
        const uint64_t hi = u32();
        return (hi << 32u) | u32();
    }
    std::span<const uint8_t> bytes(size_t n) noexcept {
        const auto out = rest_.first(n < rest_.size() ? n : rest_.size());
        rest_ = rest_.subspan(out.size());
        return out;
    }

private:
    std::span<const uint8_t> rest_;
};

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size);

#endif // STREAMCORE_FUZZ_FUZZ_INPUT_HPP
