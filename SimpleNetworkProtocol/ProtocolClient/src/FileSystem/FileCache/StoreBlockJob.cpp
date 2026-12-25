#include "StoreBlockJob.hpp"

#include <Tracy.hpp>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <sys/types.h>
#include <utility>

#include "FreeRecvPacketsJob.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "NativeFile.hpp"
#include "StoredBlockCacheJob.hpp"

namespace FastTransport::FileCache {

StoreBlockJob::StoreBlockJob(std::shared_ptr<FileSystem::Leaf> leaf, std::uint64_t inode, FileSystem::NativeFile::Ptr file, std::size_t size, off_t offset, Message&& data, std::uint64_t eviction)
    : _leaf(std::move(leaf))
    , _inode(inode)
    , _file(std::move(file))
    , _size(size)
    , _offset(offset)
    , _data(std::move(data))
    , _eviction(eviction)
{
}

TaskQueue::DiskJob::Data StoreBlockJob::ExecuteDisk(TaskQueue::ITaskScheduler& scheduler, Data&& free)
{
    ZoneScopedN("StoreBlockJob::ExecuteDisk");
    const bool written = _file->Write(_data, _size, _offset);
    if (!written) {
        LOGGER() << "[StoreBlockJob] " << "cache write failed, inode=" << _inode << " offset=" << _offset << " errno=" << errno;
    }
    scheduler.ScheduleReadNetworkJob(std::make_unique<TaskQueue::FreeRecvPacketsJob>(std::move(_data)));
    scheduler.ScheduleCacheTreeJob(std::make_unique<StoredBlockCacheJob>(std::move(_leaf), _inode, static_cast<std::size_t>(_offset / FileSystem::Leaf::BlockSize), _eviction, written));
    return std::move(free);
}

} // namespace FastTransport::FileCache
