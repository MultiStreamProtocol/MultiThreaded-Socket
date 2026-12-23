#include "ReplyWriteJob.hpp"

#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <stop_token>
#include <utility>

#include "FileTree.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "UnsyncedChanges.hpp"

namespace FastTransport::TaskQueue {

ReplyWriteJob::ReplyWriteJob(std::shared_ptr<FileSystem::Leaf> leaf, FileSystem::UnsyncedChanges::Reply reply)
    : _leaf(std::move(leaf))
    , _reply(std::move(reply))
{
}

void ReplyWriteJob::ExecuteCachedTree(ITaskScheduler& /*scheduler*/, std::stop_token /*stop*/, FileTree& /*tree*/)
{
    _reply(0);
}

fuse_ino_t ReplyWriteJob::GetInode() const noexcept
{
    return reinterpret_cast<fuse_ino_t>(_leaf.get()); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
}

} // namespace FastTransport::TaskQueue
