#include "InotifyWatcher.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <climits>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <poll.h>
#include <stdexcept>
#include <sys/eventfd.h>
#include <sys/inotify.h>
#include <unistd.h>
#include <vector>

#include "Logger.hpp"

#define TRACER() TRACE_LOGGER() << "[InotifyWatcher] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::FileSystem {

namespace {
    constexpr uint32_t WatchMask = IN_MODIFY | IN_CLOSE_WRITE | IN_CREATE | IN_DELETE | IN_MOVED_FROM | IN_MOVED_TO | IN_ATTRIB;
    constexpr size_t EventBufSize = 16U * (sizeof(inotify_event) + NAME_MAX + 1U);

    std::string ErrnoToString(int err)
    {
        std::array<char, 256> buf {};
        // NOLINTNEXTLINE(concurrency-mt-unsafe)
        return strerror_r(err, buf.data(), buf.size()) != nullptr ? buf.data() : "unknown error";
    }

    // Whether `path` is `directory` or lies in it.
    bool IsBelow(const std::filesystem::path& path, const std::filesystem::path& directory)
    {
        return std::ranges::mismatch(directory, path).in1 == directory.end();
    }
} // namespace

InotifyWatcher::InotifyWatcher(std::filesystem::path root, WatchCallback callback, DrainHooks drainHooks)
    : _root(std::move(root))
    , _callback(std::move(callback))
    , _drainHooks(std::move(drainHooks))
    , _inotifyFd(inotify_init1(IN_NONBLOCK | IN_CLOEXEC))
    , _stopFd(eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC))
{
    if (_inotifyFd < 0) {
        if (_stopFd >= 0) {
            close(_stopFd);
        }
        throw std::runtime_error(std::string("inotify_init1 failed: ") + ErrnoToString(errno));
    }
    if (_stopFd < 0) {
        close(_inotifyFd);
        throw std::runtime_error(std::string("eventfd failed: ") + ErrnoToString(errno));
    }
    InotifyWatcher::Watch(_root);
}

InotifyWatcher::~InotifyWatcher()
{
    if (_inotifyFd >= 0) {
        close(_inotifyFd);
    }
    if (_stopFd >= 0) {
        close(_stopFd);
    }
}

int InotifyWatcher::Watch(const std::filesystem::path& directory)
{
    // Held over the call too: an event of the new watch must find it.
    const std::scoped_lock lock(_mutex);
    const int watchDesc = AddWatch(directory);
    if (watchDesc != NotWatched) {
        ++_watches[watchDesc].holders;
    }
    return watchDesc;
}

void InotifyWatcher::Unwatch(int watch)
{
    const std::scoped_lock lock(_mutex);
    if (const auto entry = _watches.find(watch); entry != _watches.end() && --entry->second.holders <= 0) {
        RemoveWatch(watch);
    }
}

bool InotifyWatcher::IsWatched(int watch) const
{
    const std::scoped_lock lock(_mutex);
    return _watches.contains(watch);
}

int InotifyWatcher::AddWatch(const std::filesystem::path& directory)
{
    const int watchDesc = inotify_add_watch(_inotifyFd, directory.c_str(), WatchMask);
    if (watchDesc < 0) {
        // ENOSPC: fs.inotify.max_user_watches. The client then relies on
        // FileTree::GetMetadataLifetime.
        LOGGER() << "[InotifyWatcher] " << "inotify_add_watch failed for " << directory << ": " << ErrnoToString(errno);
        return NotWatched;
    }
    _watches[watchDesc].path = directory;
    return watchDesc;
}

void InotifyWatcher::RemoveWatch(int watchDesc)
{
    _watches.erase(watchDesc);
    inotify_rm_watch(_inotifyFd, watchDesc);
}

std::vector<int> InotifyWatcher::WatchesBelow(const std::filesystem::path& directory) const
{
    std::vector<int> watches;
    for (const auto& [watchDesc, watched] : _watches) {
        if (IsBelow(watched.path, directory)) {
            watches.push_back(watchDesc);
        }
    }
    return watches;
}

void InotifyWatcher::NoteMovedFrom(std::uint32_t cookie, const std::filesystem::path& from)
{
    const auto displaced = _displaced.extract(from);
    _moves[cookie] = { .from = from, .watches = displaced.empty() ? WatchesBelow(from) : std::move(displaced.mapped()) };
}

void InotifyWatcher::NoteMovedTo(std::uint32_t cookie, const std::filesystem::path& target)
{
    const auto move = _moves.extract(cookie);
    if (move.empty()) {
        return; // from outside: watched when the client uses it
    }
    const auto& [from, watches] = move.mapped();
    if (auto displaced = WatchesBelow(target); !displaced.empty()) {
        // Without the watches a request already found under the new path.
        std::erase_if(displaced, [&watches](int watchDesc) { return std::ranges::find(watches, watchDesc) != watches.end(); });
        _displaced[target] = std::move(displaced);
    }
    for (const int watchDesc : watches) {
        if (const auto entry = _watches.find(watchDesc); entry != _watches.end() && IsBelow(entry->second.path, from)) {
            const auto below = entry->second.path.lexically_relative(from);
            entry->second.path = below == "." ? target : target / below;
        }
    }
}

void InotifyWatcher::EndMoves()
{
    for (const auto& [cookie, move] : _moves) {
        for (const int watchDesc : move.watches) {
            const auto entry = _watches.find(watchDesc);
            if (entry == _watches.end() || !IsBelow(entry->second.path, move.from)) {
                continue;
            }
            // It may be back under its old name.
            const int current = inotify_add_watch(_inotifyFd, entry->second.path.c_str(), WatchMask);
            if (current == watchDesc) {
                continue;
            }
            if (current >= 0 && !_watches.contains(current)) {
                inotify_rm_watch(_inotifyFd, current);
            }
            RemoveWatch(watchDesc);
        }
    }
    _moves.clear();
    _displaced.clear();
}

void InotifyWatcher::CheckPaths()
{
    _moves.clear();
    _displaced.clear();
    std::vector<std::pair<int, std::filesystem::path>> watches;
    watches.reserve(_watches.size());
    for (const auto& [watchDesc, watched] : _watches) {
        watches.emplace_back(watchDesc, watched.path);
    }
    for (const auto& [watchDesc, path] : watches) {
        // Another directory has the path now: it is watched instead, until a
        // request takes the watch over.
        if (AddWatch(path) != watchDesc) {
            RemoveWatch(watchDesc);
        }
    }
}

void InotifyWatcher::ProcessEvent(const inotify_event* event)
{
    const auto mask = static_cast<uint32_t>(event->mask);
    if ((mask & static_cast<uint32_t>(IN_Q_OVERFLOW)) != 0U) {
        LOGGER() << "[InotifyWatcher] " << "event queue overflow";
        {
            const std::scoped_lock lock(_mutex);
            CheckPaths();
        }
        _callback(WatchEvent { .path = {}, .name = {}, .type = WatchEventType::Overflow, .isDir = false });
        return;
    }

    const bool isDir = (mask & static_cast<uint32_t>(IN_ISDIR)) != 0U;
    std::filesystem::path name;
    if (event->len > 0) {
        name = event->name; // NOLINT(cppcoreguidelines-pro-bounds-array-to-pointer-decay)
    }
    std::filesystem::path fullPath;
    {
        const std::scoped_lock lock(_mutex);
        const auto entry = _watches.find(event->wd);
        if (entry == _watches.end()) {
            return;
        }
        // Kernel signals that the watch has been removed (target deleted,
        // unmounted). Do not call inotify_rm_watch — the descriptor is already
        // invalid.
        if ((mask & static_cast<uint32_t>(IN_IGNORED)) != 0U) {
            _watches.erase(entry);
            return;
        }
        fullPath = name.empty() ? entry->second.path : entry->second.path / name;
        if (isDir && (mask & static_cast<uint32_t>(IN_MOVED_FROM)) != 0U) {
            NoteMovedFrom(event->cookie, fullPath);
        } else if (isDir && (mask & static_cast<uint32_t>(IN_MOVED_TO)) != 0U) {
            NoteMovedTo(event->cookie, fullPath);
        }
    }

    WatchEventType type = WatchEventType::Modified;
    if ((static_cast<uint32_t>(event->mask) & static_cast<uint32_t>(IN_MODIFY | IN_CLOSE_WRITE | IN_ATTRIB)) != 0U) {
        type = WatchEventType::Modified;
    } else if ((static_cast<uint32_t>(event->mask) & static_cast<uint32_t>(IN_CREATE)) != 0U) {
        type = WatchEventType::Created;
    } else if ((static_cast<uint32_t>(event->mask) & static_cast<uint32_t>(IN_DELETE)) != 0U) {
        type = WatchEventType::Deleted;
    } else if ((static_cast<uint32_t>(event->mask) & static_cast<uint32_t>(IN_MOVED_FROM)) != 0U) {
        type = WatchEventType::MovedFrom;
    } else if ((static_cast<uint32_t>(event->mask) & static_cast<uint32_t>(IN_MOVED_TO)) != 0U) {
        type = WatchEventType::MovedTo;
    } else {
        return;
    }

    _callback(WatchEvent { .path = fullPath, .name = name, .type = type, .isDir = isDir });
}

void InotifyWatcher::Run(std::stop_token stop)
{
    std::array<char, EventBufSize> buf {};
    // poll ignores a negative fd, so a watcher without a drainFd polls two.
    std::array<pollfd, 3> pfds {
        pollfd { .fd = _inotifyFd, .events = POLLIN, .revents = 0 },
        pollfd { .fd = _stopFd, .events = POLLIN, .revents = 0 },
        pollfd { .fd = _drainHooks.drainFd, .events = POLLIN, .revents = 0 },
    };

    // When stop is requested, write to _stopFd so poll() wakes immediately
    // instead of polling on a short timeout.
    const std::stop_callback wakeup(stop, [this] {
        const std::uint64_t one = 1;
        [[maybe_unused]] const ssize_t written = write(_stopFd, &one, sizeof(one));
    });

    while (!stop.stop_requested()) {
        const int ready = poll(pfds.data(), pfds.size(), -1);
        if (ready < 0) {
            if (errno == EINTR) {
                continue;
            }
            LOGGER() << "[InotifyWatcher] " << "poll failed: " << ErrnoToString(errno);
            break;
        }

        if ((static_cast<unsigned>(pfds[1].revents) & POLLIN) != 0U) {
            // Stop signalled — exit promptly without draining inotify.
            break;
        }

        if ((static_cast<unsigned>(pfds[0].revents) & POLLIN) == 0U && (static_cast<unsigned>(pfds[2].revents) & POLLIN) == 0U) {
            continue;
        }

        if (_drainHooks.passStart) {
            _drainHooks.passStart();
        }
        // Read until the queue is empty, then report that.
        while (true) {
            const ssize_t length = read(_inotifyFd, buf.data(), buf.size());
            if (length < 0) {
                if (errno == EINTR) {
                    continue;
                }
                if (errno == EAGAIN) {
                    {
                        const std::scoped_lock lock(_mutex);
                        EndMoves();
                    }
                    if (_drainHooks.drained) {
                        _drainHooks.drained();
                    }
                    break;
                }
                LOGGER() << "[InotifyWatcher] " << "read inotify failed: " << ErrnoToString(errno);
                return;
            }

            for (ssize_t idx = 0; idx < length;) {
                const auto* event = reinterpret_cast<const inotify_event*>(buf.data() + idx); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, cppcoreguidelines-pro-bounds-pointer-arithmetic)
                ProcessEvent(event);
                idx += static_cast<ssize_t>(sizeof(inotify_event)) + event->len;
            }
        }
    }
}

} // namespace FastTransport::FileSystem
