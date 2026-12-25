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
#include "StoreBlockJob.hpp"
#include "StoredBlockCacheJob.hpp"

#define TRACER() TRACE_LOGGER() << "[WriteFileCacheJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::FileCache {
WriteFileCacheJob::WriteFileCacheJob(std::uint64_t inode, size_t size, off_t offset, Message&& data, std::shared_ptr<FileSystem::Leaf> leaf, std::uint64_t eviction)
    : _inode(inode)
    , _size(size)
    , _offset(offset)
    , _data(std::move(data))
    , _leaf(std::move(leaf))
    , _eviction(eviction)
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
        auto& blocks = leaf.Blocks();
        const auto blockIndex = static_cast<size_t>(_offset / Leaf::BlockSize);
        // Dropped or written meanwhile: these bytes are old, and newer ones may
        // be in the file already.
        if (blocks.BeginStore(blockIndex, _eviction)) {
            if (auto file = fileTree.GetFileCache().GetFile(fileTree.GetCacheFolder() / blocks.GetCachePath()); file != nullptr) {
                // Also if the write fails: a part of it may be there.
                fileTree.NoteBlockOnDisk(leaf, blockIndex);
                scheduler.ScheduleDiskJob(std::make_unique<StoreBlockJob>(leaf.shared_from_this(), _inode, std::move(file), _size, _offset, std::move(_data), _eviction));
                return;
            }
            LOGGER() << "[WriteFileCacheJob] " << "cache file cannot be opened, inode=" << _inode << " errno=" << errno;
            blocks.FinishStore(blockIndex, _eviction, false);
        }
        StoredBlockCacheJob::RunWaiting(leaf, blockIndex);
    }
    scheduler.ScheduleReadNetworkJob(std::make_unique<TaskQueue::FreeRecvPacketsJob>(std::move(_data)));
}

} // namespace FastTransport::FileCache
