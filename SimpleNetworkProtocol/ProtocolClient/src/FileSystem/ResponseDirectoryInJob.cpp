#include "ResponseDirectoryInJob.hpp"
#include <Tracy.hpp>

#include <cstdint>
#include <filesystem>
#include <stop_token>
#include <string>
#include <sys/stat.h>

#include "FileKind.hpp"
#include "FileTree.hpp"
#include "ITaskScheduler.hpp"
#include "Inode.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseDirectoryInJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message ResponseDirectoryInJob::ExecuteResponse(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseDirectoryInJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = 0;
    std::uint64_t serverInode = 0;
    reader >> requestId;
    reader >> serverInode;
    const auto& session = fileTree.GetClientSession();
    const auto sent = fileTree.GetClientSession().TakeSentRequest(requestId);
    const auto directory = serverInode == FileSystem::RootInode ? fileTree.GetRoot().shared_from_this() : fileTree.FindLeafByServerInode(serverInode);
    // Nothing from before then is trusted.
    const bool outdated = directory == nullptr || directory->IsDetached() || session.GetAllChangedAt() > sent.changes;

    bool more = false;
    reader >> more;
    while (more && !reader.IsBad()) {
        std::string name;
        int error = 0;
        struct stat attr {};
        bool noXattrs = false;
        std::string linkTarget;
        reader >> name;
        reader >> error;
        ReadAttributes(attr);
        reader >> noXattrs;
        reader >> linkTarget;
        reader >> more;
        if (reader.IsBad()) {
            break;
        }
        const auto known = directory != nullptr ? directory->FindChild(name) : nullptr;
        if (outdated || session.IsNameChanging(*directory, name) || (known != nullptr && known->Client().GetLastRequest() > sent.done)) {
            // The client knows better. The server counted a lookup.
            fileTree.QueueServerForget(attr.st_ino, 1);
            continue;
        }
        Leaf& leaf = directory->AddOrReplaceChild(std::filesystem::path(name), ToFileType(ToFileKind(attr.st_mode)), static_cast<std::uintmax_t>(attr.st_size), attr.st_ino);
        leaf.NoteServerLookup();
        TakeListed(scheduler, leaf, GetINode(leaf), attr, noXattrs, linkTarget, sent);
    }
    bool complete = false;
    reader >> complete;
    TRACER() << "Execute"
             << " request: " << requestId
             << " directory: " << serverInode
             << " complete: " << complete;
    // The names the client is changing are in the tree as it wants them.
    if (complete && !reader.IsBad() && !outdated) {
        directory->SetChildrenKnown(true);
    }
    return {};
}

} // namespace FastTransport::TaskQueue
