#ifndef STREAMCORE_HAL_LINUX_EPOLL_REACTOR_HPP
#define STREAMCORE_HAL_LINUX_EPOLL_REACTOR_HPP

#include "hal/include/net_reactor_hal.hpp"

#include <cstddef>
#include <cstdint>

namespace streamcore::hal {

/**
 * Production Linux/Android/Embedded non-blocking reactor built on `epoll` +
 * `eventfd` for thread-safe cross-thread wakeups. Zero heap allocations inside
 * `poll_events()` and `wake()`.
 */
class LinuxEpollReactor final : public INetReactorHAL {
public:
    static constexpr size_t kMaxScratchEvents = 128u;
    static constexpr uint64_t kWakeTag = UINT64_MAX;

    LinuxEpollReactor() noexcept = default;
    ~LinuxEpollReactor() noexcept override { shutdown(); }

    LinuxEpollReactor(const LinuxEpollReactor&) = delete;
    LinuxEpollReactor& operator=(const LinuxEpollReactor&) = delete;

    [[nodiscard]] const char* backend_name() const noexcept override { return "linux-epoll"; }
    ErrorCode init(size_t max_events) noexcept override;
    ErrorCode register_fd(int fd, uint32_t interest, uint64_t user_tag) noexcept override;
    ErrorCode modify_fd(int fd, uint32_t interest, uint64_t user_tag) noexcept override;
    ErrorCode remove_fd(int fd) noexcept override;
    ErrorCode poll_events(ReactorEvent* out_events,
                          size_t max_out,
                          int32_t timeout_ms,
                          size_t* out_count) noexcept override;
    ErrorCode wake() noexcept override;
    void shutdown() noexcept override;

private:
    static uint32_t to_epoll_flags(uint32_t interest) noexcept;
    static uint32_t from_epoll_flags(uint32_t ep_flags) noexcept;

    int epoll_fd_ = -1;
    int wake_fd_ = -1;
    size_t max_events_ = kMaxScratchEvents;
    int* registered_fds_ = nullptr;
    uint64_t* fd_tags_ = nullptr;
    size_t fd_table_cap_ = 0;
};

} // namespace streamcore::hal

#endif // STREAMCORE_HAL_LINUX_EPOLL_REACTOR_HPP
