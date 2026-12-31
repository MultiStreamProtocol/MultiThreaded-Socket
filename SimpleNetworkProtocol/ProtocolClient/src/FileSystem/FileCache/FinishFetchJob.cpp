#include "FinishFetchJob.hpp"

#include <Tracy.hpp>
#include <cerrno>
#include <cstdint>
#include <memory>
#include <stop_token>
#include <utility>

#include "ApplyBlockCacheJob.hpp"
#include "ClientLeaf.hpp"
#include "EofBlockCacheJob.hpp"
#include "FailBlockCacheJob.hpp"
#include "FileTree.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"

namespace FastTransport::TaskQueue {

FinishFetchJob::FinishFetchJob(std::uint64_t fetchId, FileSystem::RemoteFileId remoteFile, int error, Message&& data)
    : _fetchId(fetchId)
    , _remoteFile(remoteFile)
    , _error(error)
    , _data(std::move(data))
{
}

void FinishFetchJob::ExecuteCachedTree(ITaskScheduler& scheduler, std::stop_token stop, FileTree& tree)
{
    ZoneScopedN("FinishFetchJob::ExecuteCachedTree");
    const auto fetch = tree.GetCache().TakeFetch(_fetchId).value_or(FileSystem::CacheIndex::Fetch {});
    // It is there until the last answer (BlockFetches).
    const auto leaf = fetch.leaf.lock();
    if (leaf == nullptr) {
        LOGGER() << "[FinishFetchJob] " << "answer to an unknown fetch: " << _fetchId;
        if (!_data.empty()) {
            scheduler.ReturnFreeRecvPackets(std::move(_data));
        }
        return;
    }
    const auto inode = FileInodeOf(*leaf);
    const auto fail = [&](int error) {
        FailBlockCacheJob(inode, fetch.offset + fetch.skipped, error, _remoteFile).ExecuteCachedTree(scheduler, stop, tree);
    };
    if (_error != 0) {
        fail(_error);
        if (!_data.empty()) {
            scheduler.ReturnFreeRecvPackets(std::move(_data));
        }
        return;
    }
    try {
        if (_data.empty()) {
            // The server read 0 bytes: offset + skipped is at or past its EOF.
            EofBlockCacheJob(nullptr, inode, fetch.offset, fetch.skipped).ExecuteCachedTree(scheduler, stop, tree);
        } else {
            ApplyBlockCacheJob(nullptr, inode, fetch.size, fetch.offset, fetch.skipped, std::move(_data)).ExecuteCachedTree(scheduler, stop, tree);
        }
    } catch (...) {
        // Or the reads would wait for the block forever.
        fail(EIO);
        throw;
    }
}

} // namespace FastTransport::TaskQueue
