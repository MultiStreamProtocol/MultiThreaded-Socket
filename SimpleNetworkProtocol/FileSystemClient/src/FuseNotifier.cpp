#include "FuseNotifier.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <fuse3/fuse_lowlevel.h>
#include <linux/fuse.h>
#include <mutex>
#include <span>
#include <stop_token>
#include <string>
#include <sys/uio.h>
#include <utility>
#include <vector>

#include "Logger.hpp"

#define TRACER() TRACE_LOGGER() << "[FuseNotifier] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::FileSystem {

FuseNotifier::FuseNotifier(fuse_session* session)
    : _session(session)
    , _thread([this](const std::stop_token& stop) { Run(stop); })
{
}

FuseNotifier::~FuseNotifier()
{
    Stop();
}

void FuseNotifier::InvalidateEntry(fuse_ino_t parent, std::string name)
{
    Enqueue({ .kind = Kind::Entry, .inode = parent, .name = std::move(name), .inodes = {} });
}

void FuseNotifier::InvalidateInode(fuse_ino_t inode)
{
    Enqueue({ .kind = Kind::Inode, .inode = inode, .name = {}, .inodes = {} });
}

void FuseNotifier::InvalidateAttributes(fuse_ino_t inode)
{
    Enqueue({ .kind = Kind::Attributes, .inode = inode, .name = {}, .inodes = {} });
}

void FuseNotifier::InvalidateAllNames()
{
    Enqueue({ .kind = Kind::AllNames, .inode = 0, .name = {}, .inodes = {} });
}

void FuseNotifier::Prune(std::vector<fuse_ino_t> inodes)
{
    if (!inodes.empty()) {
        Enqueue({ .kind = Kind::Prune, .inode = 0, .name = {}, .inodes = std::move(inodes) });
    }
}

// libfuse 3.18 has no call for it. Written as libfuse writes its own
// notifications: one message, unique 0, the code in place of the error.
int FuseNotifier::SendPrune(std::span<const fuse_ino_t> inodes) const
{
    static_assert(sizeof(fuse_ino_t) == sizeof(std::uint64_t));
    fuse_notify_prune_out body {};
    body.count = static_cast<std::uint32_t>(inodes.size());
    fuse_out_header header {};
    header.len = static_cast<std::uint32_t>(sizeof(header) + sizeof(body) + inodes.size_bytes());
    header.error = FUSE_NOTIFY_PRUNE;
    std::array<iovec, 3> message {
        {
            { .iov_base = &header, .iov_len = sizeof(header) },
            { .iov_base = &body, .iov_len = sizeof(body) },
            { .iov_base = const_cast<fuse_ino_t*>(inodes.data()), .iov_len = inodes.size_bytes() }, // NOLINT(cppcoreguidelines-pro-type-const-cast)
        },
    };
    return writev(fuse_session_fd(_session), message.data(), static_cast<int>(message.size())) < 0 ? -errno : 0;
}

void FuseNotifier::Stop()
{
    _thread.request_stop();
    if (_thread.joinable()) {
        _thread.join();
    }
}

void FuseNotifier::Enqueue(Notification&& notification)
{
    {
        const std::scoped_lock lock(_mutex);
        _queue.push_back(std::move(notification));
    }
    _condition.notify_one();
}

void FuseNotifier::Run(const std::stop_token& stop)
{
    while (true) {
        Notification notification;
        {
            std::unique_lock lock(_mutex);
            if (!_condition.wait(lock, stop, [this] { return !_queue.empty(); })) {
                return; // stop requested
            }
            notification = std::move(_queue.front());
            _queue.pop_front();
        }

        int result = 0;
        switch (notification.kind) {
        case Kind::Entry:
            result = fuse_lowlevel_notify_inval_entry(_session, notification.inode, notification.name.c_str(), notification.name.size());
            break;
        case Kind::Inode:
            result = fuse_lowlevel_notify_inval_inode(_session, notification.inode, 0, 0);
            break;
        case Kind::Attributes:
            result = fuse_lowlevel_notify_inval_inode(_session, notification.inode, -1, 0);
            break;
        case Kind::AllNames:
            result = fuse_lowlevel_notify_increment_epoch(_session);
            break;
        case Kind::Prune:
            for (std::span<const fuse_ino_t> rest(notification.inodes); _pruneSupported && !rest.empty() && result == 0;) {
                static constexpr std::size_t MaxInodes = 4096;
                const auto part = rest.first(std::min(rest.size(), MaxInodes));
                result = SendPrune(part);
                rest = rest.subspan(part.size());
            }
            if (result == -EINVAL) {
                LOGGER() << "[FuseNotifier] " << "this kernel cannot forget unused files on request, they stay until it needs memory";
                _pruneSupported = false;
                result = 0;
            }
            break;
        }
        if (result != 0) {
            LOGGER() << "[FuseNotifier] " << "notify failed: inode=" << notification.inode << " name=" << notification.name << " error=" << result;
        }
    }
}

} // namespace FastTransport::FileSystem
