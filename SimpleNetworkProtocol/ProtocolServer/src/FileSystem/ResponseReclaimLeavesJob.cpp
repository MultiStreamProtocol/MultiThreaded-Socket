#include "ResponseReclaimLeavesJob.hpp"

#include <cerrno>
#include <cstdint>
#include <fcntl.h>
#include <filesystem>
#include <memory>
#include <stdio.h> // NOLINT(modernize-deprecated-headers,hicpp-deprecated-headers): RENAME_EXCHANGE
#include <stop_token>
#include <string>
#include <sys/stat.h>
#include <system_error>
#include <utility>

#include "EntryName.hpp"
#include "FileKind.hpp"
#include "FileTree.hpp"
#include "Inode.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "NativeFile.hpp"
#include "RemoteFileHandle.hpp"
#include "RemoteFileHandleRegistry.hpp"
#include "ResponseFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

using FileSystem::Leaf;

namespace {
    void ReclaimName(Leaf& parent, const std::string& name, const std::shared_ptr<Leaf>& leaf)
    {
        if (leaf->GetType() == std::filesystem::file_type::directory || parent.FindChild(name) == leaf) {
            return;
        }
        struct stat there {};
        if (lstat((parent.GetFullPath() / name).c_str(), &there) != 0 || S_ISDIR(there.st_mode)) { // NOLINT(bugprone-signed-bitwise)
            return;
        }
        struct stat known {};
        const bool first = lstat(leaf->GetFullPath().c_str(), &known) == 0;
        if (first && (known.st_dev != there.st_dev || known.st_ino != there.st_ino)) {
            return;
        }
        parent.AddLink(name, leaf);
        if (!first) {
            // Removed after the link was made.
            leaf->PreferName(parent, name);
        }
    }
} // namespace

ResponseFuseNetworkJob::Message ResponseReclaimLeavesJob::ExecuteResponse(std::stop_token /*stop*/, Writer& /*writer*/, FileTree& fileTree)
{
    auto& reader = GetReader();
    std::uint32_t count = 0;
    reader >> count;
    for (std::uint32_t i = 0; i < count; ++i) {
        std::uint64_t inode = 0;
        std::uint64_t parentId = 0;
        std::uint64_t lookups = 0;
        auto kind = FileKind::Regular;
        std::string name;
        reader >> inode;
        reader >> parentId;
        reader >> lookups;
        reader >> kind;
        reader >> name;
        if (reader.IsBad()) {
            break;
        }
        if (const int error = CheckEntryName(name); error != 0) {
            LOGGER() << "[ResponseReclaimLeavesJob] " << "the client sent a wrong name for the file: " << inode << " error: " << error;
            continue;
        }
        const auto parent = parentId == FileSystem::RootInode ? fileTree.GetRoot().shared_from_this() : fileTree.FindLeafByServerInode(parentId);
        if (parent == nullptr) {
            continue;
        }
        if (const auto known = fileTree.FindLeafByServerInode(inode); known != nullptr) {
            // Told of it already: a name more, if it is there.
            ReclaimName(*parent, name, known);
            continue;
        }
        parent->RemoveChild(name);
        auto& leaf = parent->AddChild(std::filesystem::path(std::move(name)), ToFileType(kind), 0);
        fileTree.GetServerFiles().ReclaimServerInode(leaf, inode);
        for (std::uint64_t lookup = 0; lookup < lookups; ++lookup) {
            leaf.AddRef();
        }
    }
    return {};
}

ResponseFuseNetworkJob::Message ResponseReclaimRenameJob::ExecuteResponse(std::stop_token /*stop*/, Writer& /*writer*/, FileTree& fileTree)
{
    auto& reader = GetReader();
    std::uint64_t requestId = NoWaitingRequest;
    std::uint64_t clientParent = 0;
    std::uint64_t parentId = 0;
    std::string name;
    std::uint64_t clientNewParent = 0;
    std::uint64_t newParentId = 0;
    std::string newName;
    std::uint32_t flags = 0;
    reader >> requestId;
    reader >> clientParent;
    reader >> parentId;
    reader >> name;
    reader >> clientNewParent;
    reader >> newParentId;
    reader >> newName;
    reader >> flags;
    if (reader.IsBad()) {
        return {};
    }

    if (CheckEntryName(name) != 0 || CheckEntryName(newName) != 0) {
        LOGGER() << "[ResponseReclaimRenameJob] " << "the client sent a wrong name for a file in: " << parentId << " or: " << newParentId;
        return {};
    }

    Leaf& parent = GetLeaf(parentId, fileTree);
    Leaf& newParent = GetLeaf(newParentId, fileTree);
    const auto exists = [](const std::filesystem::path& path) {
        std::error_code ignored;
        return std::filesystem::symlink_status(path, ignored).type() != std::filesystem::file_type::not_found;
    };
    if ((flags & RENAME_EXCHANGE) == 0 && !exists(parent.GetFullPath() / name) && exists(newParent.GetFullPath() / newName) && parent.FindChild(name) != nullptr) {
        parent.MoveChild(name, newParent, newName);
    }
    return {};
}

ResponseFuseNetworkJob::Message ResponseReclaimFilesJob::ExecuteResponse(std::stop_token /*stop*/, Writer& /*writer*/, FileTree& fileTree)
{
    auto& reader = GetReader();
    std::uint32_t count = 0;
    reader >> count;
    for (std::uint32_t i = 0; i < count; ++i) {
        auto remoteFile = FileSystem::RemoteFileId::Invalid;
        std::uint64_t inode = 0;
        int flags = 0;
        std::uint8_t directory = 0;
        reader >> remoteFile;
        reader >> inode;
        reader >> flags;
        reader >> directory;
        if (reader.IsBad()) {
            break;
        }

        const Leaf& leaf = GetLeaf(inode, fileTree);
        auto file = std::make_unique<FileSystem::NativeFile>(leaf.GetFullPath());
        file->Open(directory != 0 ? O_RDONLY | O_DIRECTORY : (flags & O_ACCMODE) | O_NOFOLLOW); // NOLINT(bugprone-signed-bitwise)
        const int error = file->IsOpened() ? 0 : errno;
        if (error != 0) {
            LOGGER() << "[ResponseReclaimFilesJob] " << "a file the client holds open cannot be opened again: " << leaf.GetFullPath() << " error: " << error;
        }
        auto handle = std::make_shared<FileSystem::RemoteFileHandle>(std::move(file), error);
        // The release of the handle drops both.
        leaf.AddRef();
        if (&leaf == &fileTree.GetServerFiles().GetStaleLeaf()) {
            // Released without a trace.
        } else if (directory != 0) {
            GetLeaf(inode, fileTree).Server().NoteListing(1);
        }
        if (error == 0) {
            leaf.Server().NoteOpened(handle);
        }
        fileTree.GetServerFiles().GetRemoteFileHandleRegistry().Reclaim(remoteFile, std::move(handle));
    }
    return {};
}

} // namespace FastTransport::TaskQueue
