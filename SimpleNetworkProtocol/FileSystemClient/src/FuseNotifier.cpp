#include "FuseNotifier.hpp"

#include <fuse3/fuse_lowlevel.h>
#include <mutex>
#include <stop_token>
#include <string>
#include <utility>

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
    Enqueue({ .kind = Kind::Entry, .inode = parent, .name = std::move(name) });
}

void FuseNotifier::InvalidateInode(fuse_ino_t inode)
{
    Enqueue({ .kind = Kind::Inode, .inode = inode, .name = {} });
}

void FuseNotifier::InvalidateAttributes(fuse_ino_t inode)
{
    Enqueue({ .kind = Kind::Attributes, .inode = inode, .name = {} });
}

void FuseNotifier::InvalidateAllNames()
{
    Enqueue({ .kind = Kind::AllNames, .inode = 0, .name = {} });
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
        }
        if (result != 0) {
            LOGGER() << "[FuseNotifier] " << "notify failed: inode=" << notification.inode << " name=" << notification.name << " error=" << result;
        }
    }
}

} // namespace FastTransport::FileSystem
