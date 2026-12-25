#include "hal/linux/linux_epoll_reactor.hpp"

#if defined(__linux__)

#include <cerrno>
#include <new>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>

namespace streamcore::hal {

uint32_t LinuxEpollReactor::to_epoll_flags(uint32_t interest) noexcept {
    uint32_t ev = 0;
    if ((interest & kReactorRead) != 0u) ev |= EPOLLIN;
    if ((interest & kReactorWrite) != 0u) ev |= EPOLLOUT;
    if ((interest & kReactorEdgeTriggered) != 0u) ev |= EPOLLET;
    return ev;
}

uint32_t LinuxEpollReactor::from_epoll_flags(uint32_t ep_flags) noexcept {
    uint32_t ev = kReactorNone;
    if ((ep_flags & EPOLLIN) != 0u) ev |= kReactorRead;
    if ((ep_flags & EPOLLOUT) != 0u) ev |= kReactorWrite;
    if ((ep_flags & EPOLLERR) != 0u) ev |= kReactorError;
    if ((ep_flags & (EPOLLHUP | EPOLLRDHUP)) != 0u) ev |= kReactorHangup;
    return ev;
}

ErrorCode LinuxEpollReactor::init(size_t max_events) noexcept {
    if (max_events == 0u) {
        return ErrorCode::InvalidArg;
    }
    shutdown();

    const int ep = ::epoll_create1(EPOLL_CLOEXEC);
    if (ep < 0) {
        return ErrorCode::IoError;
    }
    const int wf = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (wf < 0) {
        ::close(ep);
        return ErrorCode::IoError;
    }

    epoll_event ev{};
    ev.events = EPOLLIN;
    ev.data.fd = wf;
    if (::epoll_ctl(ep, EPOLL_CTL_ADD, wf, &ev) != 0) {
        ::close(wf);
        ::close(ep);
        return ErrorCode::IoError;
    }

    const size_t table_cap = max_events < 64u ? 64u : (max_events > 4096u ? 4096u : max_events);
    int* fds = new (std::nothrow) int[table_cap];
    uint64_t* tags = new (std::nothrow) uint64_t[table_cap];
    if (fds == nullptr || tags == nullptr) {
        delete[] fds;
        delete[] tags;
        ::close(wf);
        ::close(ep);
        return ErrorCode::NoMemory;
    }
    for (size_t i = 0; i < table_cap; ++i) {
        fds[i] = -1;
        tags[i] = 0;
    }

    epoll_fd_ = ep;
    wake_fd_ = wf;
    max_events_ = max_events;
    registered_fds_ = fds;
    fd_tags_ = tags;
    fd_table_cap_ = table_cap;
    return ErrorCode::Ok;
}

ErrorCode LinuxEpollReactor::register_fd(int fd, uint32_t interest, uint64_t user_tag) noexcept {
    if (epoll_fd_ < 0 || fd < 0) {
        return ErrorCode::InvalidArg;
    }
    size_t slot = fd_table_cap_;
    for (size_t i = 0; i < fd_table_cap_; ++i) {
        if (registered_fds_[i] == fd) {
            return modify_fd(fd, interest, user_tag);
        }
        if (slot == fd_table_cap_ && registered_fds_[i] < 0) {
            slot = i;
        }
    }
    if (slot == fd_table_cap_) {
        return ErrorCode::ArenaFull;
    }

    epoll_event ev{};
    ev.events = to_epoll_flags(interest);
    ev.data.fd = fd;
    if (::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, fd, &ev) != 0) {
        return ErrorCode::IoError;
    }
    registered_fds_[slot] = fd;
    fd_tags_[slot] = user_tag;
    return ErrorCode::Ok;
}

ErrorCode LinuxEpollReactor::modify_fd(int fd, uint32_t interest, uint64_t user_tag) noexcept {
    if (epoll_fd_ < 0 || fd < 0) {
        return ErrorCode::InvalidArg;
    }
    epoll_event ev{};
    ev.events = to_epoll_flags(interest);
    ev.data.fd = fd;
    if (::epoll_ctl(epoll_fd_, EPOLL_CTL_MOD, fd, &ev) != 0) {
        return ErrorCode::IoError;
    }
    for (size_t i = 0; i < fd_table_cap_; ++i) {
        if (registered_fds_[i] == fd) {
            fd_tags_[i] = user_tag;
            break;
        }
    }
    return ErrorCode::Ok;
}

ErrorCode LinuxEpollReactor::remove_fd(int fd) noexcept {
    if (epoll_fd_ < 0 || fd < 0) {
        return ErrorCode::InvalidArg;
    }
    const int rc = ::epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, fd, nullptr);
    for (size_t i = 0; i < fd_table_cap_; ++i) {
        if (registered_fds_[i] == fd) {
            registered_fds_[i] = -1;
            fd_tags_[i] = 0;
            break;
        }
    }
    return rc == 0 ? ErrorCode::Ok : ErrorCode::NotFound;
}

ErrorCode LinuxEpollReactor::poll_events(ReactorEvent* out_events,
                                         size_t max_out,
                                         int32_t timeout_ms,
                                         size_t* out_count) noexcept {
    if (out_count == nullptr) {
        return ErrorCode::InvalidArg;
    }
    *out_count = 0;
    if (epoll_fd_ < 0 || out_events == nullptr || max_out == 0u) {
        return ErrorCode::InvalidArg;
    }

    epoll_event scratch[kMaxScratchEvents]{};
    const size_t cap = max_out < kMaxScratchEvents ? max_out : kMaxScratchEvents;
    int n = -1;
    do {
        n = ::epoll_wait(epoll_fd_, scratch, static_cast<int>(cap), timeout_ms);
    } while (n < 0 && errno == EINTR);

    if (n < 0) {
        return ErrorCode::IoError;
    }

    size_t written = 0;
    for (int i = 0; i < n; ++i) {
        const int fd = scratch[i].data.fd;
        if (fd == wake_fd_) {
            // Drain eventfd counter cleanly.
            uint64_t val = 0;
            while (::read(wake_fd_, &val, sizeof(val)) == static_cast<ssize_t>(sizeof(val))) {}
            out_events[written].fd = wake_fd_;
            out_events[written].events = from_epoll_flags(scratch[i].events);
            out_events[written].user_tag = kWakeTag;
            ++written;
            continue;
        }
        uint64_t tag = 0;
        for (size_t j = 0; j < fd_table_cap_; ++j) {
            if (registered_fds_[j] == fd) {
                tag = fd_tags_[j];
                break;
            }
        }
        out_events[written].fd = fd;
        out_events[written].events = from_epoll_flags(scratch[i].events);
        out_events[written].user_tag = tag;
        ++written;
    }
    *out_count = written;
    return ErrorCode::Ok;
}

ErrorCode LinuxEpollReactor::wake() noexcept {
    if (wake_fd_ < 0) {
        return ErrorCode::InvalidState;
    }
    const uint64_t one = 1u;
    const ssize_t rc = ::write(wake_fd_, &one, sizeof(one));
    if (rc == static_cast<ssize_t>(sizeof(one)) || (rc < 0 && errno == EAGAIN)) {
        return ErrorCode::Ok;
    }
    return ErrorCode::IoError;
}

void LinuxEpollReactor::shutdown() noexcept {
    if (wake_fd_ >= 0) {
        ::close(wake_fd_);
        wake_fd_ = -1;
    }
    if (epoll_fd_ >= 0) {
        ::close(epoll_fd_);
        epoll_fd_ = -1;
    }
    delete[] registered_fds_;
    registered_fds_ = nullptr;
    delete[] fd_tags_;
    fd_tags_ = nullptr;
    fd_table_cap_ = 0;
}

} // namespace streamcore::hal

#endif // defined(__linux__)
