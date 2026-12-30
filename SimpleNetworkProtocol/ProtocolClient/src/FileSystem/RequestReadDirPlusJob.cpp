#include "RequestReadDirPlusJob.hpp"
#include <Tracy.hpp>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <span>
#include <string>
#include <sys/stat.h>
#include <vector>

#include "ClientLeaf.hpp"
#include "ClientMetadata.hpp"
#include "DirectoryLimits.hpp"
#include "FileTree.hpp"
#include "FuseNetworkJob.hpp"
#include "FuseRequestTracker.hpp"
#include "Leaf.hpp"
#include "LocalChanges.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "RemoteFileHandle.hpp"
#include "RequestDirectoryJob.hpp"
#include "ServerInode.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestReadDirPlusJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

namespace {
    // The kernel takes only the bits of the type from it if it gets no attributes.
    mode_t TypeBits(std::filesystem::file_type type)
    {
        switch (type) {
        case std::filesystem::file_type::directory:
            return S_IFDIR;
        case std::filesystem::file_type::symlink:
            return S_IFLNK;
        case std::filesystem::file_type::character:
            return S_IFCHR;
        case std::filesystem::file_type::block:
            return S_IFBLK;
        case std::filesystem::file_type::fifo:
            return S_IFIFO;
        case std::filesystem::file_type::socket:
            return S_IFSOCK;
        default:
            return S_IFREG;
        }
    }

    // As RequestLookupJob answers. Without what that needs only the name and the type: then
    // `ino` is 0, and the kernel asks when it needs more.
    fuse_entry_param GetEntry(const FileSystem::Leaf& leaf)
    {
        const auto inode = reinterpret_cast<fuse_ino_t>(&leaf); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
        fuse_entry_param entry {};
        if (leaf.HasServerInode() && leaf.HasServerLookups() && leaf.GetTree() != nullptr) {
            auto attr = leaf.Client().GetCachedStat(inode);
            auto timeout = leaf.GetTree()->GetKernelTimeout();
            if (!attr) {
                attr = leaf.Client().GetListedStat(inode);
                timeout = std::min(timeout, std::chrono::duration<double>(FileSystem::ClientMetadata::ListedLifetime).count());
            }
            if (attr) {
                entry.ino = inode;
                entry.attr = *attr;
                entry.attr_timeout = timeout;
                entry.entry_timeout = timeout;
                return entry;
            }
        }
        entry.attr.st_ino = inode;
        entry.attr.st_mode = TypeBits(leaf.GetType());
        return entry;
    }
} // namespace

RequestReadDirPlusJob::RequestReadDirPlusJob(fuse_req_t request, fuse_ino_t inode, size_t size, off_t off, FileHandle* handle)
    : _request(request)
    , _inode(inode)
    , _size(size)
    , _off(off)
    , _handle(handle)
{
    TRACER() << "Create";
}

FuseNetworkJob::Message RequestReadDirPlusJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestReadDirPlusJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request;
    NoteUsed(_inode);

    if (auto* const directory = LocalChanges::ToLeaf(GetTree(), _inode); directory != nullptr && _handle != nullptr) {
        if (const auto* const names = TakeNames(*directory); names != nullptr) {
            ReplyLocally(*directory, *names);
            return {};
        }
    }

    NoteRequestSent();
    if (GetTree() != nullptr) {
        GetTree()->GetClientSession().NoteListingSent(GetRequestId(), _off);
    }
    // The files in it may still be changed by what it overtakes
    // (ResponseReadDirPlusInJob).
    OvertakeOthers(LocalChanges::ToLeaf(GetTree(), _inode));
    if (Overtakes()) {
        GetTree()->GetClientSession().NoteOvertakes(GetRequestId());
    }
    writer << MessageType::RequestReadDirPlus;
    writer << WaitForAnswer(_request);
    writer << _inode;
    writer << ToServerInode(_inode);
    writer << _size;
    writer << _off;
    writer << (_handle != nullptr ? _handle->remoteFile : FileSystem::RemoteFileId::Invalid);

    return {};
}

const std::vector<std::string>* RequestReadDirPlusJob::TakeNames(const FileSystem::Leaf& directory)
{
    if (_off > 0) {
        return _handle->names ? &*_handle->names : nullptr;
    }
    _handle->names.reset();
    if (directory.IsDetached() || !directory.Directory().ChildrenKnown()) {
        return nullptr;
    }
    const auto& children = directory.GetChildren();
    // The server would not send the attributes that are missing at once.
    if (children.size() > MaxDirectoryEntries && !std::ranges::all_of(children, [](const auto& child) { return GetEntry(*child.second).ino != 0; })) {
        return nullptr;
    }
    auto& names = _handle->names.emplace();
    names.reserve(children.size());
    for (const auto& [name, child] : children) {
        names.push_back(name);
    }
    return &names;
}

void RequestReadDirPlusJob::ReplyLocally(FileSystem::Leaf& directory, const std::vector<std::string>& names)
{
    std::vector<char> page(_size);
    std::size_t used = 0;
    // The offsets are the server's: "." has 1, ".." 2, and the first name 3. Returns whether it fits.
    const auto add = [&](const std::string& name, const fuse_entry_param& entry, off_t offset) {
        const auto rest = std::span(page).subspan(used);
        const auto needed = fuse_add_direntry_plus(_request, rest.data(), rest.size(), name.c_str(), &entry, offset);
        if (needed > rest.size()) {
            return false;
        }
        used += needed;
        return true;
    };

    bool fits = true;
    for (off_t dot = std::max<off_t>(_off, 0); dot < 2 && fits; ++dot) {
        fuse_entry_param entry {};
        entry.attr.st_ino = dot == 0 ? _inode : FUSE_ROOT_ID;
        entry.attr.st_mode = S_IFDIR;
        fits = add(dot == 0 ? "." : "..", entry, dot + 1);
    }
    bool incomplete = false;
    for (auto index = static_cast<std::size_t>(std::max<off_t>(_off - 2, 0)); index < names.size() && fits; ++index) {
        const auto child = directory.FindChild(names[index]);
        if (child == nullptr) {
            continue; // removed since the listing began
        }
        const auto entry = GetEntry(*child);
        fits = add(names[index], entry, static_cast<off_t>(index) + 3);
        if (fits && entry.ino != 0) {
            // The kernel holds it now.
            child->AddRef();
        }
        incomplete = incomplete || entry.ino == 0;
    }
    FUSE_ASSERT_REPLY(fuse_reply_buf(FUSE_UNTRACK(_request), page.data(), used));
    if (incomplete && directory.Directory().TakeRefreshTurn()) {
        // The application is likely to ask for these attributes next, one by one.
        SetNext(std::make_unique<RequestDirectoryJob>(directory.shared_from_this()));
    }
}

} // namespace FastTransport::TaskQueue
