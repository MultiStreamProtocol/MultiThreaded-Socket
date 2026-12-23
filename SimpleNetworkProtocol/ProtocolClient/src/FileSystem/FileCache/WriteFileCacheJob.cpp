#include "WriteFileCacheJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <cstdint>
#include <memory>

#include "FileCache/FileCache.hpp"
#include "FreeRecvPacketsJob.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "NativeFile.hpp"
#include "PieceStatus.hpp"
#include "PiecesStatus.hpp"

#define TRACER() TRACE_LOGGER() << "[WriteFileCacheJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::FileCache {
WriteFileCacheJob::WriteFileCacheJob(std::uint64_t inode, size_t size, off_t offset, Message&& data, std::shared_ptr<FileSystem::Leaf> leaf)
    : _inode(inode)
    , _size(size)
    , _offset(offset)
    , _data(std::move(data))
    , _leaf(std::move(leaf))
{
    assert(!_data.empty());
}

void WriteFileCacheJob::ExecuteCachedTree(TaskQueue::ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("WriteFileCacheJob::ExecuteCachedTree");
    TRACER() << "Execute"
             << " inode=" << _inode
             << " size=" << _size
             << " offset=" << _offset
             << " data.size=" << _data.size();

    assert(_size <= Leaf::BlockSize);
    if (_size != 0) {
        Leaf& leaf = _leaf != nullptr ? *_leaf : GetLeaf(_inode, fileTree);
        const FileSystem::NativeFile::Ptr file = fileTree.GetFileCache().GetFile(fileTree.GetCacheFolder() / leaf.GetCachePath());
        const auto blockIndex = static_cast<size_t>(_offset / Leaf::BlockSize);
        if (file != nullptr) {
            // Also after a failed write: a part of it may be there.
            fileTree.NoteBlockOnDisk(leaf, blockIndex);
        }
        if (file != nullptr && file->Write(_data, _size, _offset)) {
            if (leaf.FinishEviction(blockIndex)) {
                leaf.GetPiecesStatus()->SetStatus(blockIndex, FileSystem::PieceStatus::OnDisk);
            }
        } else {
            // Leave the block NotFound: it is fetched again instead of served from a bad cache file.
            (void)leaf.FinishEviction(blockIndex);
            LOGGER() << "[WriteFileCacheJob] " << "cache write failed, inode=" << _inode << " offset=" << _offset << " errno=" << errno;
        }
    }
    const std::size_t shard = FileTree::ShardForInode(_inode);
    while (fileTree.NeedsDiskEviction() && fileTree.FreeDiskBlock(shard)) {
    }
    scheduler.ScheduleReadNetworkJob(std::make_unique<TaskQueue::FreeRecvPacketsJob>(std::move(_data)));
}

} // namespace FastTransport::FileCache
