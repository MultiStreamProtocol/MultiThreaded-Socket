#include "ResponseReclaimLeavesJob.hpp"

#include <cerrno>
#include <cstdint>
#include <fcntl.h>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <stdio.h> // NOLINT(modernize-deprecated-headers,hicpp-deprecated-headers): RENAME_EXCHANGE
#include <stop_token>
#include <string>
#include <system_error>
#include <utility>

#include "FileTree.hpp"
#include "Inode.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "NativeFile.hpp"
#include "RemoteFileHandle.hpp"
#include "RemoteFileHandleRegistry.hpp"
#include "ResponseFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

ResponseFuseNetworkJob::Message ResponseReclaimLeavesJob::ExecuteResponse(std::stop_token /*stop*/, Writer& /*writer*/, FileTree& fileTree)
{
    auto& reader = GetReader();
    std::uint32_t count = 0;
    reader >> count;
    for (std::uint32_t i = 0; i < count; ++i) {
        std::uint64_t inode = 0;
        std::uint64_t parentId = 0;
        std::uint64_t lookups = 0;
        std::uint8_t directory = 0;
        std::string name;
        reader >> inode;
        reader >> parentId;
        reader >> lookups;
        reader >> directory;
        reader >> name;
        const auto parent = parentId == FileSystem::RootInode ? fileTree.GetRoot().shared_from_this() : fileTree.FindLeafByServerInode(parentId);
        if (parent == nullptr) {
            continue;
        }
        const auto type = directory != 0 ? std::filesystem::file_type::directory : std::filesystem::file_type::regular;
        parent->RemoveChild(name);
        auto& leaf = parent->AddChild(std::filesystem::path(std::move(name)), type, 0);
        fileTree.ReclaimServerInode(leaf, inode);
        for (std::uint64_t lookup = 0; lookup < lookups; ++lookup) {
            leaf.AddRef();
        }
    }
    return {};
}

ResponseFuseNetworkJob::Message ResponseReclaimRenameJob::ExecuteResponse(std::stop_token /*stop*/, Writer& /*writer*/, FileTree& fileTree)
{
    auto& reader = GetReader();
    fuse_req_t request = nullptr;
    fuse_ino_t clientParent = 0;
    fuse_ino_t parentId = 0;
    std::string name;
    fuse_ino_t clientNewParent = 0;
    fuse_ino_t newParentId = 0;
    std::string newName;
    std::uint32_t flags = 0;
    reader >> request;
    reader >> clientParent;
    reader >> parentId;
    reader >> name;
    reader >> clientNewParent;
    reader >> newParentId;
    reader >> newName;
    reader >> flags;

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

        const Leaf& leaf = GetLeaf(inode, fileTree);
        auto file = std::make_unique<FileSystem::NativeFile>(leaf.GetFullPath());
        file->Open(directory != 0 ? O_RDONLY | O_DIRECTORY : flags & O_ACCMODE); // NOLINT(bugprone-signed-bitwise)
        const int error = file->IsOpened() ? 0 : errno;
        if (error != 0) {
            LOGGER() << "[ResponseReclaimFilesJob] " << "a file the client holds open cannot be opened again: " << leaf.GetFullPath() << " error: " << error;
        }
        auto handle = std::make_shared<FileSystem::RemoteFileHandle>(std::move(file), error);
        // The release of the handle drops both.
        leaf.AddRef();
        if (&leaf == &fileTree.GetStaleLeaf()) {
            // Released without a trace.
        } else if (directory != 0) {
            GetLeaf(inode, fileTree).NoteListing(1);
        } else if (error == 0) {
            leaf.NoteOpened(handle);
        }
        fileTree.GetRemoteFileHandleRegistry().Reclaim(remoteFile, std::move(handle));
    }
    return {};
}

} // namespace FastTransport::TaskQueue
