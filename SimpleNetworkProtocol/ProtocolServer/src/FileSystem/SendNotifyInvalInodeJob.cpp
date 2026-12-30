#include "SendNotifyInvalInodeJob.hpp"

#include <cstdint>
#include <filesystem>
#include <memory>
#include <stop_token>
#include <sys/stat.h>

#include "FileTree.hpp"
#include "IDirectoryWatcher.hpp"
#include "Inode.hpp"
#include "Leaf.hpp"
#include "MessageType.hpp"
#include "ResponseFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

namespace {
    // Of a directory only while the server watches it: else the client would not hear of its next change.
    bool MayTellAttributes(const FileSystem::Leaf& leaf)
    {
        return !leaf.IsDetached() && (leaf.GetType() != std::filesystem::file_type::directory || leaf.Server().GetWatch() != FileSystem::IDirectoryWatcher::NotWatched);
    }
} // namespace

SendNotifyInvalInodeJob::SendNotifyInvalInodeJob(std::uint64_t serverInode)
    : _serverInode(serverInode)
{
}

ResponseFuseNetworkJob::Message SendNotifyInvalInodeJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    writer << MessageType::NotifyInvalInode;
    writer << _serverInode;

    const auto leaf = _serverInode == FileSystem::RootInode ? fileTree.GetRoot().shared_from_this() : fileTree.GetServerFiles().FindIssuedLeaf(_serverInode);
    if (leaf != nullptr && MayTellAttributes(*leaf)) {
        const auto path = leaf->GetFullPath();
        struct stat status {};
        // Writes of the client run on other threads. What is read during one is not sent: asked in
        // this order, so that none is missed.
        if (lstat(path.c_str(), &status) == 0 && !fileTree.GetServerFiles().GetOwnChanges().IsOwnChange(path)) {
            writer << true;
            WriteStatus(writer, _serverInode, status, path);
            return {};
        }
    }
    writer << false;
    return {};
}

} // namespace FastTransport::TaskQueue
