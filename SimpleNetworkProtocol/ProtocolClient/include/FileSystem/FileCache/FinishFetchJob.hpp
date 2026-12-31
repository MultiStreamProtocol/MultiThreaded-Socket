#pragma once

#include <cstdint>
#include <stop_token>

#include "CacheIndex.hpp"
#include "CacheTreeJob.hpp"
#include "IPacket.hpp"
#include "RemoteFileHandle.hpp"

namespace FastTransport::TaskQueue {

// The server's answer to a block fetch (CacheIndex::AddFetch). Runs on the shard that has
// the fetch, which is the file's: finds the file and what was asked for, and does what the
// answer needs (ApplyBlockCacheJob, EofBlockCacheJob, FailBlockCacheJob). An answer to a
// fetch that is not known, or a second one, is dropped.
class FinishFetchJob : public CacheTreeJob {
    using Message = Protocol::IPacket::List;

public:
    // `remoteFile`: the handle the fetch used. No data without an error: the server is at EOF.
    FinishFetchJob(std::uint64_t fetchId, FileSystem::RemoteFileId remoteFile, int error, Message&& data);

    void ExecuteCachedTree(ITaskScheduler& scheduler, std::stop_token stop, FileTree& tree) override;

    [[nodiscard]] std::uint64_t GetInode() const noexcept override { return FileSystem::CacheIndex::InodeOfShard(FileSystem::CacheIndex::ShardOfFetch(_fetchId)); }

private:
    std::uint64_t _fetchId;
    FileSystem::RemoteFileId _remoteFile;
    int _error;
    Message _data;
};

} // namespace FastTransport::TaskQueue
