#include "KernelReadAheadJob.hpp"
#include <Tracy.hpp>

#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <stop_token>
#include <sys/types.h>
#include <utility>

#include "FileTree.hpp"
#include "KernelReadAhead.hpp"
#include "Leaf.hpp"
#include "RemoteFileSystem.hpp"

namespace FastTransport::TaskQueue {

KernelReadAheadJob::KernelReadAheadJob(std::shared_ptr<FileSystem::Leaf> leaf, fuse_ino_t inode, FileSystem::RemoteFileId remoteFile, off_t begin, off_t end)
    : _leaf(std::move(leaf))
    , _inode(inode)
    , _remoteFile(remoteFile)
    , _begin(begin)
    , _end(end)
{
}

FuseNetworkJob::Message KernelReadAheadJob::ExecuteMain(std::stop_token /*stop*/, Writer& /*writer*/)
{
    ZoneScopedN("KernelReadAheadJob::ExecuteMain");
    if (auto* const kernel = RemoteFileSystem::kernelReadAhead.load(); kernel != nullptr) {
        auto path = _leaf->GetFullPath().lexically_relative(GetTree()->GetRoot().GetFullPath());
        kernel->Read({ .leaf = std::move(_leaf), .inode = _inode, .path = std::move(path), .remoteFile = _remoteFile, .begin = _begin, .end = _end });
    }
    return {};
}

} // namespace FastTransport::TaskQueue
