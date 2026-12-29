#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <sys/types.h>

#include "DiskJob.hpp"
#include "IPacket.hpp"
#include "NativeFile.hpp"

namespace FastTransport::FileSystem {
class Leaf;
} // namespace FastTransport::FileSystem

namespace FastTransport::FileCache {

// Writes a block to the cache file, between BlockCache::BeginStore and FinishStore.
class StoreBlockJob : public TaskQueue::DiskJob {
public:
    using Message = Protocol::IPacket::List;

    StoreBlockJob(std::shared_ptr<FileSystem::Leaf> leaf, std::uint64_t inode, FileSystem::NativeFile::Ptr file, std::size_t size, off_t offset, Message&& data, std::uint64_t eviction);
    [[nodiscard]] std::optional<std::uint64_t> GetWrittenInode() const override { return _inode; }
    Data ExecuteDisk(TaskQueue::ITaskScheduler& scheduler, Data&& free) override;

private:
    std::shared_ptr<FileSystem::Leaf> _leaf;
    std::uint64_t _inode;
    FileSystem::NativeFile::Ptr _file;
    std::size_t _size;
    off_t _offset;
    Message _data;
    std::uint64_t _eviction;
};

} // namespace FastTransport::FileCache
