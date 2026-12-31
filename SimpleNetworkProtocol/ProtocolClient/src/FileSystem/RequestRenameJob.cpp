#include "RequestRenameJob.hpp"
#include <Tracy.hpp>
#include <climits>

#include <cstdint>
#include <cstdio>
#include <fuse3/fuse_lowlevel.h>
#include <utility>

#include "ClientLeaf.hpp"
#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "Leaf.hpp"
#include "LocalChanges.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "ServerInode.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestRenameJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestRenameJob::RequestRenameJob(fuse_req_t request, Names&& names, std::uint32_t flags)
    : _request(request)
    , _names(std::move(names))
    , _flags(flags)
{
    TRACER() << "Create";
}

FuseNetworkJob::Message RequestRenameJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestRenameJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request
             << " name: " << _names.name
             << " newName: " << _names.newName
             << " flags: " << _flags;

    NoteContext();
    auto* const parent = LocalChanges::ToLeaf(GetTree(), _names.parent);
    auto* const newParent = LocalChanges::ToLeaf(GetTree(), _names.newParent);
    for (const auto& leaf : { parent != nullptr ? parent->FindChild(_names.name) : nullptr, newParent != nullptr ? newParent->FindChild(_names.newName) : nullptr }) {
        KeepOrder(leaf.get());
    }
    const bool renamed = RenameLocally();
    KeepNamesOrder(parent, renamed);
    KeepNamesOrder(newParent, renamed);
    if (renamed) {
        WriteRequest(writer, NoWaitingRequest);
        LogRequest(writer);
        auto* const waiting = std::exchange(_request, nullptr);
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(waiting), 0));
        return {};
    }

    // The journal has it too: changes that follow are written down with the old
    // name until the answer.
    GetContext().renameWaits = true;
    // Both directories, the moved entry and the one it replaces change.
    InvalidateChildAttributes(_names.parent, _names.name);
    if ((_flags & RENAME_EXCHANGE) != 0U) {
        InvalidateChildAttributes(_names.newParent, _names.newName);
    } else {
        NoteChildUnlinked(_names.newParent, _names.newName);
    }
    InvalidateTimes(GetTree(), _names.parent);
    InvalidateTimes(GetTree(), _names.newParent);

    NoteRequestSent();
    NoteInodeSent(_names.parent);
    if (GetTree() != nullptr) {
        GetTree()->GetClientSession().NoteNewParentSent(GetRequestId(), _names.newParent);
    }
    WriteRequest(writer, WaitForAnswer(_request));
    return {};
}

void RequestRenameJob::NoteContext()
{
    auto* const parent = LocalChanges::ToLeaf(GetTree(), _names.parent);
    const auto* const newParent = LocalChanges::ToLeaf(GetTree(), _names.newParent);
    if (parent == nullptr || newParent == nullptr || parent->IsDetached() || newParent->IsDetached()) {
        return;
    }
    auto& context = GetContext();
    context.Need(*parent);
    context.Need(*newParent);
    if (const auto leaf = parent->FindChild(_names.name); leaf != nullptr && leaf->HasServerInode()) {
        context.Need(*leaf);
    }
    context.renamedParent = LocalChanges::WireInode(*parent);
    context.renamedName = _names.name;
}

bool RequestRenameJob::RenameLocally()
{
    if ((_flags & ~static_cast<std::uint32_t>(RENAME_NOREPLACE)) != 0U || _names.newName.size() > NAME_MAX) {
        return false;
    }
    auto* const parent = LocalChanges::ToLeaf(GetTree(), _names.parent);
    auto* const newParent = LocalChanges::ToLeaf(GetTree(), _names.newParent);
    if (!LocalChanges::CanChange(GetTree(), parent) || !LocalChanges::CanChange(GetTree(), newParent)) {
        return false;
    }
    const auto leaf = LocalChanges::FindChangeable(*parent, _names.name);
    const auto replaced = newParent->FindChild(_names.newName);
    // What is replaced must be known: a directory may have entries.
    const bool canReplace = replaced == nullptr
        ? newParent->Directory().IsKnownMissing(_names.newName)
        : _flags == 0U && replaced != leaf && replaced->GetType() != std::filesystem::file_type::directory;
    if (leaf == nullptr || !canReplace) {
        return false;
    }

    const bool directory = leaf->GetType() == std::filesystem::file_type::directory;
    if (replaced != nullptr) {
        // Another name of it may be left.
        replaced->Client().InvalidateAttributes();
    }
    parent->MoveChild(_names.name, *newParent, _names.newName);
    parent->Directory().NoteMissing(_names.name);
    const timespec now = LocalChanges::Now();
    leaf->Client().NoteOwnChange(now, false, 0);
    const int links = directory && parent != newParent ? 1 : 0;
    parent->Client().NoteOwnChange(now, true, -links);
    newParent->Client().NoteOwnChange(now, true, links);

    auto& change = GetChange();
    change.kind = LocalChange::Kind::Rename;
    change.leaf = leaf;
    change.parent = parent->shared_from_this();
    change.name = _names.name;
    change.newParent = newParent->shared_from_this();
    change.newName = _names.newName;
    change.replaced = replaced;
    LocalChanges::Begin(*GetTree(), change);
    return true;
}

void RequestRenameJob::WriteRequest(Writer& writer, std::uint64_t requestId) const
{
    writer << MessageType::RequestRename;
    writer << requestId;
    writer << ToServerInode(_names.parent);
    writer << _names.name;
    writer << ToServerInode(_names.newParent);
    writer << _names.newName;
    writer << _flags;
}

} // namespace FastTransport::TaskQueue
