// Apple HAL Backend: VideoToolbox + CoreAudio + Metal CVPixelBuffer + kqueue.
// Compiled when targeting macOS / iOS (`__APPLE__`).
#if defined(__APPLE__)

#include "hal/include/net_reactor_hal.hpp"

#include <cerrno>
#include <sys/event.h>
#include <sys/time.h>
#include <unistd.h>

namespace streamcore::hal {

class AppleKqueueReactor final : public INetReactorHAL {
public:
    ~AppleKqueueReactor() noexcept override { shutdown(); }

    [[nodiscard]] const char* backend_name() const noexcept override { return "apple-kqueue"; }

    ErrorCode init(size_t max_events) noexcept override {
        (void)max_events;
        shutdown();
        kq_ = ::kqueue();
        if (kq_ < 0) return ErrorCode::IoError;
        struct kevent ev{};
        EV_SET(&ev, 1, EVFILT_USER, EV_ADD | EV_CLEAR, 0, 0, nullptr);
        return ::kevent(kq_, &ev, 1, nullptr, 0, nullptr) == 0 ? ErrorCode::Ok : ErrorCode::IoError;
    }

    ErrorCode register_fd(int fd, uint32_t interest, uint64_t user_tag) noexcept override {
        if (kq_ < 0 || fd < 0) return ErrorCode::InvalidArg;
        uint16_t flags = EV_ADD | ((interest & kReactorEdgeTriggered) != 0u ? EV_CLEAR : 0u);
        if ((interest & kReactorRead) != 0u) {
            struct kevent ev{};
            EV_SET(&ev, static_cast<uintptr_t>(fd), EVFILT_READ, flags, 0, 0,
                   reinterpret_cast<void*>(static_cast<uintptr_t>(user_tag)));
            if (::kevent(kq_, &ev, 1, nullptr, 0, nullptr) != 0) return ErrorCode::IoError;
        }
        if ((interest & kReactorWrite) != 0u) {
            struct kevent ev{};
            EV_SET(&ev, static_cast<uintptr_t>(fd), EVFILT_WRITE, flags, 0, 0,
                   reinterpret_cast<void*>(static_cast<uintptr_t>(user_tag)));
            if (::kevent(kq_, &ev, 1, nullptr, 0, nullptr) != 0) return ErrorCode::IoError;
        }
        return ErrorCode::Ok;
    }

    ErrorCode modify_fd(int fd, uint32_t interest, uint64_t user_tag) noexcept override {
        return register_fd(fd, interest, user_tag);
    }

    ErrorCode remove_fd(int fd) noexcept override {
        if (kq_ < 0 || fd < 0) return ErrorCode::InvalidArg;
        struct kevent ev[2]{};
        EV_SET(&ev[0], static_cast<uintptr_t>(fd), EVFILT_READ, EV_DELETE, 0, 0, nullptr);
        EV_SET(&ev[1], static_cast<uintptr_t>(fd), EVFILT_WRITE, EV_DELETE, 0, 0, nullptr);
        (void)::kevent(kq_, ev, 2, nullptr, 0, nullptr);
        return ErrorCode::Ok;
    }

    ErrorCode poll_events(ReactorEvent* out_events,
                          size_t max_out,
                          int32_t timeout_ms,
                          size_t* out_count) noexcept override {
        if (!out_count || !out_events || max_out == 0u || kq_ < 0) return ErrorCode::InvalidArg;
        *out_count = 0;
        struct kevent scratch[64]{};
        const int cap = static_cast<int>(max_out < 64u ? max_out : 64u);
        struct timespec ts{};
        const struct timespec* tsp = nullptr;
        if (timeout_ms >= 0) {
            ts.tv_sec = timeout_ms / 1000;
            ts.tv_nsec = (timeout_ms % 1000) * 1000000L;
            tsp = &ts;
        }
        const int n = ::kevent(kq_, nullptr, 0, scratch, cap, tsp);
        if (n < 0) return errno == EINTR ? ErrorCode::Ok : ErrorCode::IoError;
        for (int i = 0; i < n; ++i) {
            out_events[i].fd = static_cast<int>(scratch[i].ident);
            out_events[i].events = (scratch[i].filter == EVFILT_READ ? kReactorRead : 0u) |
                                   (scratch[i].filter == EVFILT_WRITE ? kReactorWrite : 0u);
            out_events[i].user_tag = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(scratch[i].udata));
        }
        *out_count = static_cast<size_t>(n);
        return ErrorCode::Ok;
    }

    ErrorCode wake() noexcept override {
        if (kq_ < 0) return ErrorCode::InvalidState;
        struct kevent ev{};
        EV_SET(&ev, 1, EVFILT_USER, 0, NOTE_TRIGGER, 0, nullptr);
        return ::kevent(kq_, &ev, 1, nullptr, 0, nullptr) == 0 ? ErrorCode::Ok : ErrorCode::IoError;
    }

    void shutdown() noexcept override {
        if (kq_ >= 0) {
            ::close(kq_);
            kq_ = -1;
        }
    }

private:
    int kq_ = -1;
};

} // namespace streamcore::hal

#endif // defined(__APPLE__)
