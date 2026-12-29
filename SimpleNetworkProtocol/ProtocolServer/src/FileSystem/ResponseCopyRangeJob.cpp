#include "ResponseCopyRangeJob.hpp"

#include <Tracy.hpp>
#include <array>
#include <cerrno>
#include <cstdint>
#include <ctime>
#include <stop_token>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#include "FileTree.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "NativeFile.hpp"
#include "OwnChanges.hpp"
#include "RemoteFileHandle.hpp"
#include "RemoteFileHandleRegistry.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseCopyRangeJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

void ResponseCopyRangeJob::ReadRequest()
{
    auto& reader = GetReader();
    reader >> _copyId;
    reader >> _from;
    reader >> _fromOffset;
    reader >> _to;
    reader >> _toOffset;
    reader >> _length;
    reader >> _mtime;
}

ResponseFuseNetworkJob::Message ResponseCopyRangeJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseCopyRangeJob::ExecuteResponse");
    TRACER() << "Execute"
             << " copy: " << _copyId
             << " from: " << _from
             << " to: " << _to
             << " length: " << _length;

    writer << MessageType::ResponseCopyRange;
    writer << _copyId;
    if (GetReader().IsBad()) {
        writer << SetResult(EIO);
        return {};
    }

    if (IsDone()) {
        // How much was copied is not known any more, and later requests may have
        // changed the files. With this error the client's kernel copies itself.
        writer << EOPNOTSUPP;
        return {};
    }

    auto& handles = fileTree.GetServerFiles().GetRemoteFileHandleRegistry();
    const auto fromOwner = handles.Acquire(_from);
    const auto toOwner = handles.Acquire(_to);
    for (const auto& owner : { fromOwner, toOwner }) {
        if (owner == nullptr || owner->openError != 0) {
            writer << SetResult(owner == nullptr ? EBADF : owner->openError);
            return {};
        }
    }
    const auto* const source = dynamic_cast<const FileSystem::NativeFile*>(fromOwner->file2.get());
    const auto* const target = dynamic_cast<const FileSystem::NativeFile*>(toOwner->file2.get());
    if (source == nullptr || target == nullptr) {
        writer << SetResult(EBADF);
        return {};
    }

    // The main queue may see the events of the copy before Add.
    fileTree.GetServerFiles().GetOwnChanges().Begin(target->GetPath());
    const ssize_t copied = copy_file_range(source->GetHandle(), &_fromOffset, target->GetHandle(), &_toOffset, _length, 0);
    // ENOSYS would tell the client's kernel never to ask again.
    int error = copied >= 0 ? 0 : (errno == ENOSYS ? EOPNOTSUPP : errno); // NOLINT(readability-avoid-nested-conditional-operator)
    if (copied > 0) {
        // As for a write: the client shows this time at once.
        const std::array<timespec, 2> times { timespec { .tv_sec = 0, .tv_nsec = UTIME_OMIT }, _mtime };
        (void)futimens(target->GetHandle(), times.data());
    }
    fileTree.GetServerFiles().GetOwnChanges().End(target->GetPath());

    struct stat stbuf {};
    if (error == 0 && fstat(target->GetHandle(), &stbuf) != 0) {
        error = errno;
    }
    writer << SetResult(error);
    if (error == 0) {
        writer << static_cast<std::uint64_t>(copied);
        writer << stbuf.st_size;
        writer << stbuf.st_mtim;
    }

    return {};
}

} // namespace FastTransport::TaskQueue
