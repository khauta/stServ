// Windows HAL Backend: Media Foundation + event-driven WASAPI + D3D11 + IOCP.
// Compiled when targeting Windows (`_WIN32`).
#if defined(_WIN32)

#include "hal/include/net_reactor_hal.hpp"

#ifndef WIN32_LEAN_AND_MEAN
#  define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>

namespace streamcore::hal {

class WindowsIocpReactor final : public INetReactorHAL {
public:
    ~WindowsIocpReactor() noexcept override { shutdown(); }

    [[nodiscard]] const char* backend_name() const noexcept override { return "windows-iocp"; }

    ErrorCode init(size_t max_events) noexcept override {
        (void)max_events;
        shutdown();
        iocp_ = ::CreateIoCompletionPort(INVALID_HANDLE_VALUE, nullptr, 0, 1);
        return iocp_ != nullptr ? ErrorCode::Ok : ErrorCode::IoError;
    }

    ErrorCode register_fd(int fd, uint32_t interest, uint64_t user_tag) noexcept override {
        (void)interest;
        if (!iocp_) return ErrorCode::InvalidState;
        HANDLE h = reinterpret_cast<HANDLE>(static_cast<intptr_t>(fd));
        return ::CreateIoCompletionPort(h, iocp_, static_cast<ULONG_PTR>(user_tag), 0) != nullptr
                   ? ErrorCode::Ok
                   : ErrorCode::IoError;
    }

    ErrorCode modify_fd(int fd, uint32_t interest, uint64_t user_tag) noexcept override {
        return register_fd(fd, interest, user_tag);
    }

    ErrorCode remove_fd(int fd) noexcept override {
        (void)fd;
        return ErrorCode::Ok;
    }

    ErrorCode poll_events(ReactorEvent* out_events,
                          size_t max_out,
                          int32_t timeout_ms,
                          size_t* out_count) noexcept override {
        if (!out_count || !out_events || max_out == 0u || !iocp_) return ErrorCode::InvalidArg;
        *out_count = 0;
        OVERLAPPED_ENTRY entries[64]{};
        ULONG got = 0;
        const ULONG cap = static_cast<ULONG>(max_out < 64u ? max_out : 64u);
        const DWORD wait_ms = timeout_ms < 0 ? INFINITE : static_cast<DWORD>(timeout_ms);
        if (!::GetQueuedCompletionStatusEx(iocp_, entries, cap, &got, wait_ms, FALSE)) {
            return ::GetLastError() == WAIT_TIMEOUT ? ErrorCode::Ok : ErrorCode::IoError;
        }
        for (ULONG i = 0; i < got; ++i) {
            out_events[i].fd = -1;
            out_events[i].events = kReactorRead;
            out_events[i].user_tag = static_cast<uint64_t>(entries[i].lpCompletionKey);
        }
        *out_count = static_cast<size_t>(got);
        return ErrorCode::Ok;
    }

    ErrorCode wake() noexcept override {
        if (!iocp_) return ErrorCode::InvalidState;
        return ::PostQueuedCompletionStatus(iocp_, 0, UINT64_MAX, nullptr) ? ErrorCode::Ok
                                                                           : ErrorCode::IoError;
    }

    void shutdown() noexcept override {
        if (iocp_ != nullptr) {
            ::CloseHandle(iocp_);
            iocp_ = nullptr;
        }
    }

private:
    HANDLE iocp_ = nullptr;
};

} // namespace streamcore::hal

#endif // defined(_WIN32)
