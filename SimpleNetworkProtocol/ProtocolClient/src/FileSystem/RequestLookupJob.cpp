#include "RequestLookupJob.hpp"
#include <Tracy.hpp>

#include <algorithm>
#include <chrono>
#include <climits>
#include <cstdint>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <utility>

#include "ClientLeaf.hpp"
#include "ClientMetadata.hpp"
#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "Leaf.hpp"
#include "LocalChanges.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "RequestDirectoryJob.hpp"
#include "ServerInode.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestLookupJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestLookupJob::RequestLookupJob(FileSystem::WaitingRequest request, fuse_ino_t parent, std::string&& name)
    : _request(std::move(request))
    , _parent(parent)
    , _name(std::move(name))
{
    TRACER() << "Create";
}

FuseNetworkJob::Message RequestLookupJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestLookupJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request;
    NoteUsed(_parent);

    // A name the client knows is missing (ClientDirectory::IsKnownMissing):
    // the same negative entry the server's ENOENT gives (ResponseLookupInJob).
    // Longer names go to the server, which answers ENAMETOOLONG.
    auto* const parent = GetTree() != nullptr ? LocalChanges::ToLeaf(GetTree(), _parent) : ToClientLeaf(_parent);
    if (parent != nullptr && _name.size() <= NAME_MAX && parent->Directory().IsKnownMissing(_name)) {
        TRACER() << "missing, answered by the client"
                 << " request: " << _request;
        fuse_entry_param negative {};
        negative.entry_timeout = parent->GetTree()->GetKernelTimeout();
        FUSE_ASSERT_REPLY(fuse_reply_entry(FUSE_UNTRACK(_request), &negative));
        return {};
    }

    // A name the client has, with its attributes: the entry the server would
    // give (ResponseInFuseNetworkJob::ReadEntry). The kernel asks again for
    // names it already holds, e.g. on open with O_CREAT | O_EXCL.
    std::shared_ptr<FileSystem::Leaf> known;
    if (parent != nullptr) {
        known = parent->FindChild(_name);
        if (const auto& child = known; child != nullptr && child->HasServerInode() && child->HasServerLookups()) {
            const auto inode = static_cast<fuse_ino_t>(reinterpret_cast<std::uintptr_t>(child.get())); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
            auto attr = child->Client().GetCachedStat(inode);
            auto timeout = parent->GetTree()->GetKernelTimeout();
            if (!attr) {
                attr = child->Client().GetListedStat(inode);
                timeout = std::min(timeout, std::chrono::duration<double>(FileSystem::ClientMetadata::ListedLifetime).count());
            }
            if (attr) {
                TRACER() << "found, answered by the client"
                         << " request: " << _request;
                fuse_entry_param entry {};
                entry.ino = inode;
                entry.attr = attr.value();
                entry.attr_timeout = timeout;
                entry.entry_timeout = entry.attr_timeout;
                child->AddRef();
                NoteUsed(inode);
                FUSE_ASSERT_REPLY(fuse_reply_entry(FUSE_UNTRACK(_request), &entry));
                return {};
            }
        }
    }

    if (parent != nullptr && MayOvertakeSince(parent->Client().GetLastNamesRequest()) && !GetTree()->GetClientSession().IsNameChanging(*parent, _name) && (known == nullptr || MayOvertakeSince(known->Client().GetLastRequest()))) {
        Overtake();
    }
    NoteRequestSent();
    writer << MessageType::RequestLookup;
    writer << WaitForAnswer(std::move(_request));
    writer << ToServerInode(_parent);
    writer << _name;
    if (parent != nullptr) {
        // Where one name is asked for, others follow.
        SetNext(RequestDirectoryJob::CreatePart(*parent));
    }

    return {};
}

} // namespace FastTransport::TaskQueue
