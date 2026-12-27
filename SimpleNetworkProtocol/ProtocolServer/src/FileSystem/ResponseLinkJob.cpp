#include "ResponseLinkJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <cstdint>
#include <fcntl.h>
#include <filesystem>
#include <stop_token>
#include <string>
#include <sys/stat.h>
#include <unistd.h>

#include "EntryName.hpp"
#include "FileTree.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "OwnChanges.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseLinkJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseFuseNetworkJob::Message ResponseLinkJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseLinkJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = NoWaitingRequest;
    std::uint64_t inode = 0;
    std::uint64_t parentId = 0;
    std::string name;
    reader >> requestId;
    reader >> inode;
    reader >> parentId;
    reader >> name;
    // The client told the application already that it is done.
    const bool clientWaits = requestId != NoWaitingRequest;

    TRACER() << "Execute"
             << " request: " << requestId
             << " name: " << name;

    Leaf& leaf = GetLeaf(inode, fileTree);
    Leaf& parent = GetLeaf(parentId, fileTree);
    const std::filesystem::path path = parent.GetFullPath() / name;

    writer << MessageType::ResponseMknod;
    writer << requestId;
    writer << parentId;
    writer << name;

    // Before IsDone: whether a request is repeated is the client's word.
    if (const int error = reader.IsBad() ? EIO : CheckEntryName(name); error != 0) {
        if (!clientWaits && !IsDone()) {
            // The client counts a lookup for the name in any case.
            leaf.AddRef();
        }
        writer << SetResult(error);
        return {};
    }

    if (IsDone()) {
        if (const int error = GetDoneResult(); error != 0) {
            writer << error;
        } else if (clientWaits) {
            WriteEntry(writer, parent, name, false, 0);
        } else {
            WriteKnownEntry(writer, leaf);
        }
        return {};
    }

    struct stat file {};
    const bool known = Stat(leaf, file) == 0;
    if (known) {
        fileTree.GetServerFiles().NoteFileId(leaf, file);
    }
    if (linkat(AT_FDCWD, GetFilePath(leaf).c_str(), AT_FDCWD, path.c_str(), FollowsLinks(leaf) ? AT_SYMLINK_FOLLOW : 0) != 0) {
        const int error = errno;
        struct stat there {};
        const bool exists = lstat(path.c_str(), &there) == 0;
        const bool same = exists && known && there.st_dev == file.st_dev && there.st_ino == file.st_ino;
        // The last run of the server may have done it, and removed the old name
        // after it; or someone else made the same link.
        const bool done = (error == EEXIST && same && (MayBeDone() || !clientWaits))
            || (error == ENOENT && exists && !known && MayBeDone());
        if (!done) {
            if (!clientWaits) {
                // The client counts a lookup for the name in any case.
                leaf.AddRef();
            }
            writer << SetResult(error);
            return {};
        }
    }
    fileTree.GetServerFiles().GetOwnChanges().Add(path);
    if (!leaf.IsDetached() && &leaf != &fileTree.GetServerFiles().GetStaleLeaf()) {
        parent.AddLink(name, leaf.shared_from_this());
        if (!known) {
            leaf.PreferName(parent, name);
        }
    }
    if (WriteEntry(writer, parent, name, false, 0) != &leaf && !clientWaits) {
        leaf.AddRef();
    }
    return {};
}

} // namespace FastTransport::TaskQueue
