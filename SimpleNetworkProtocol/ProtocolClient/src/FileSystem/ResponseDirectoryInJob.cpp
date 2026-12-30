#include "ResponseDirectoryInJob.hpp"
#include <Tracy.hpp>

#include <cstdint>
#include <filesystem>
#include <memory>
#include <stop_token>
#include <string>
#include <sys/stat.h>
#include <utility>

#include "ClientDirectory.hpp"
#include "FileKind.hpp"
#include "FileTree.hpp"
#include "ITaskScheduler.hpp"
#include "Inode.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "RequestDirectoryJob.hpp"
#include "RequestReadDirPlusJob.hpp"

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
    FileSystem::ClientDirectory::Part part;
    reader >> part.after;
    const auto& session = fileTree.GetClientSession();
    const auto sent = fileTree.GetClientSession().TakeSentRequest(requestId);
    const auto directory = serverInode == FileSystem::RootInode ? fileTree.GetRoot().shared_from_this() : fileTree.FindLeafByServerInode(serverInode);
    // Nothing from before then is trusted.
    const bool outdated = directory == nullptr || directory->IsDetached() || session.GetAllChangedAt() > sent.changes;

    // The server watches it now, so it tells of the next change of these.
    bool hasStatus = false;
    reader >> hasStatus;
    Status status;
    if (hasStatus) {
        ReadStatus(status);
    }
    if (hasStatus && !reader.IsBad() && !outdated) {
        // The client may be creating files in it, and needs the mode to do that alone.
        directory->Client().NoteMode(status.attr.st_mode, sent.changes);
    }
    if (hasStatus && !reader.IsBad() && !outdated && !directory->Client().ChangedSince(sent.changes) && IsStatusCurrent(fileTree, *directory, status)) {
        KeepStatus(*directory, status);
    }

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
    reader >> part.all;
    reader >> part.more;
    reader >> part.next;
    TRACER() << "Execute"
             << " request: " << requestId
             << " directory: " << serverInode
             << " after: " << part.after
             << " all: " << part.all
             << " more: " << part.more;
    // The names the client is changing are in the tree as it wants them.
    for (const auto& wait : fileTree.GetClientSession().TakeListingWaits()) {
        // It looks again whether it can go on.
        if (auto* const request = TakeRequest(scheduler, wait.request); request != nullptr) {
            scheduler.Schedule(std::make_unique<RequestReadDirPlusJob>(request, wait.inode, wait.size, wait.offset, wait.handle));
        }
    }
    if (directory != nullptr) {
        if (directory->Directory().NotePart(std::move(part), outdated || reader.IsBad())) {
            if (auto next = RequestDirectoryJob::CreatePart(*directory, nullptr); next != nullptr) {
                scheduler.Schedule(std::move(next));
            }
        }
        fileTree.GetClientSession().GetDirectoryReadAhead().NoteAnswered(*directory, directory->Directory().ChildrenKnown());
        if (auto next = RequestDirectoryJob::CreateAhead(fileTree); next != nullptr) {
            scheduler.Schedule(std::move(next));
        }
    }
    return {};
}

} // namespace FastTransport::TaskQueue
