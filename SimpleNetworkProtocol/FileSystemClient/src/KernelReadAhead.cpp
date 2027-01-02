#include "KernelReadAhead.hpp"

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <fcntl.h>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <mutex>
#include <stop_token>
#include <sys/types.h>
#include <thread>
#include <unistd.h>
#include <utility>

#include "BlockSize.hpp"
#include "FuseRequestTracker.hpp"
#include "Logger.hpp"

#define TRACER() TRACE_LOGGER() << "[KernelReadAhead] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::FileSystem {

KernelReadAhead::KernelReadAhead(std::filesystem::path mountPoint)
    : _mountPoint(std::move(mountPoint))
{
    for (auto& thread : _threads) {
        thread = std::jthread([this](const std::stop_token& stop) { Run(stop); });
    }
}

KernelReadAhead::~KernelReadAhead()
{
    RequestStop();
    for (auto& thread : _threads) {
        thread.join();
    }
}

void KernelReadAhead::RequestStop() noexcept
{
    for (auto& thread : _threads) {
        thread.request_stop();
    }
}

void KernelReadAhead::Read(Part&& part)
{
    {
        const std::scoped_lock lock(_mutex);
        _parts.push_back(std::move(part));
    }
    _condition.notify_one();
}

bool KernelReadAhead::ReplyToOpen(fuse_req_t request, fuse_ino_t inode, const fuse_file_info& fileInfo)
{
    fuse_file_info opened = fileInfo;
    {
        const std::scoped_lock lock(_mutex);
        const auto opening = _openings.find(fuse_req_ctx(request)->pid);
        if (opening == _openings.end()) {
            return false;
        }
        opening->second.opened = opening->second.inode == inode;
        if (opening->second.opened) {
            auto handle = std::make_unique<FileHandle>(FileHandle { .remoteFile = opening->second.remoteFile, .readsAhead = true });
            opened.fh = reinterpret_cast<std::uint64_t>(handle.get()); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
            _handles.emplace(handle.get(), std::move(handle));
        }
    }
    if (opened.fh == 0) {
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), ECANCELED));
        return true;
    }
    // An application's open has dropped the pages that are old.
    opened.keep_cache = 1;
    // A close that waited for the client's own answer would keep a killed client from ending.
    opened.noflush = 1;
    FUSE_ASSERT_REPLY(fuse_reply_open(FUSE_UNTRACK(request), &opened));
    return true;
}

bool KernelReadAhead::ReplyToRelease(fuse_req_t request, const FileHandle* handle)
{
    {
        const std::scoped_lock lock(_mutex);
        if (_handles.erase(handle) == 0) {
            return false;
        }
    }
    FUSE_REPLY_SHUTDOWN(fuse_reply_err(FUSE_UNTRACK(request), 0));
    return true;
}

void KernelReadAhead::Run(const std::stop_token& stop)
{
    while (true) {
        Part part;
        {
            std::unique_lock lock(_mutex);
            if (!_condition.wait(lock, stop, [this] { return !_parts.empty(); }) || stop.stop_requested()) {
                return;
            }
            part = std::move(_parts.front());
            _parts.pop_front();
        }
        ReadPart(part);
    }
}

int KernelReadAhead::Open(const Part& part)
{
    const pid_t thread = gettid();
    {
        const std::scoped_lock lock(_mutex);
        _openings.insert_or_assign(thread, Opening { .inode = part.inode, .remoteFile = part.remoteFile });
    }
    // Not to wait if it is a pipe by now.
    const int file = open((_mountPoint / part.path).c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK | O_NOCTTY); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,hicpp-signed-bitwise,misc-include-cleaner)
    bool opened = false;
    {
        const std::scoped_lock lock(_mutex);
        opened = _openings.extract(thread).mapped().opened;
    }
    if (file >= 0 && !opened) {
        // Something else is mounted there.
        close(file);
        return -1;
    }
    return file;
}

void KernelReadAhead::ReadPart(const Part& part)
{
    const int file = Open(part);
    if (file < 0) {
        TRACER() << "not read ahead: " << part.path << " errno=" << errno;
        return;
    }
    // The kernel does not take more than some limit from one call.
    for (off_t offset = part.begin; offset < part.end; offset += CacheBlockSize) {
        (void)readahead(file, offset, static_cast<std::size_t>(std::min<off_t>(CacheBlockSize, part.end - offset)));
    }
    // At once: with an open file it cannot be unmounted. The reads go on.
    close(file);
}

} // namespace FastTransport::FileSystem
