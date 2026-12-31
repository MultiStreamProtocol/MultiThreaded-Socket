#pragma once

#include <fuse3/fuse_lowlevel.h>

#include "DiskJob.hpp"
#include "FileCache/PinnedFuseBufVec.hpp"
#include "WaitingRequest.hpp"

namespace FastTransport::FileSystem {
class NativeFile;
} // namespace FastTransport::FileSystem

namespace FastTransport::FileCache {

class ReadFileCacheJob : public TaskQueue::DiskJob {
public:
    ReadFileCacheJob(FileSystem::WaitingRequest request, std::shared_ptr<FileSystem::NativeFile> file, size_t size, off_t offset, std::shared_ptr<const void> diskPin);
    ReadFileCacheJob(FileSystem::WaitingRequest request, std::shared_ptr<FileSystem::NativeFile> file, size_t size, off_t offset,
        std::shared_ptr<const void> diskPin, FileSystem::FileCache::PinnedFuseBufVec appendData);
    Data ExecuteDisk(TaskQueue::ITaskScheduler& scheduler, Data&& free) override;

private:
    FileSystem::WaitingRequest _request;
    std::shared_ptr<FileSystem::NativeFile> _file;
    size_t _size;
    off_t _offset;
    std::shared_ptr<const void> _diskPin; // BlockCache::PinDisk
    FileSystem::FileCache::PinnedFuseBufVec _appendData;
};
} // namespace FastTransport::FileCache
