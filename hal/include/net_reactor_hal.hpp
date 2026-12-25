#ifndef STREAMCORE_HAL_NET_REACTOR_HAL_HPP
#define STREAMCORE_HAL_NET_REACTOR_HAL_HPP

#include "core/mux/track_types.hpp"

#include <cstddef>
#include <cstdint>

namespace streamcore::hal {

enum ReactorEvents : uint32_t {
    kReactorNone = 0,
    kReactorRead = 1u << 0,
    kReactorWrite = 1u << 1,
    kReactorError = 1u << 2,
    kReactorHangup = 1u << 3,
    kReactorEdgeTriggered = 1u << 4
};

struct ReactorEvent {
    int fd = -1;
    uint32_t events = kReactorNone;
    uint64_t user_tag = 0;
};

/**
 * Non-blocking I/O reactor abstraction isolating network sockets from RT audio.
 * Implementations: epoll+eventfd (Linux/Android/Embedded), io_uring (Linux when
 * available), kqueue (Apple), IOCP (Windows).
 */
class INetReactorHAL {
public:
    virtual ~INetReactorHAL() = default;

    [[nodiscard]] virtual const char* backend_name() const noexcept = 0;
    virtual ErrorCode init(size_t max_events) noexcept = 0;
    virtual ErrorCode register_fd(int fd, uint32_t interest, uint64_t user_tag) noexcept = 0;
    virtual ErrorCode modify_fd(int fd, uint32_t interest, uint64_t user_tag) noexcept = 0;
    virtual ErrorCode remove_fd(int fd) noexcept = 0;
    virtual ErrorCode poll_events(ReactorEvent* out_events,
                                  size_t max_out,
                                  int32_t timeout_ms,
                                  size_t* out_count) noexcept = 0;
    /* Thread-safe wakeup for interrupting a blocking poll_events(). */
    virtual ErrorCode wake() noexcept = 0;
    virtual void shutdown() noexcept = 0;
};

} // namespace streamcore::hal

#endif // STREAMCORE_HAL_NET_REACTOR_HAL_HPP
