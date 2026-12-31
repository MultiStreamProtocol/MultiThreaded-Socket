#include "FinishFetchJob.hpp"

#include <Tracy.hpp>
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
    if (_error != 0) {
        FailBlockCacheJob(inode, fetch.offset + fetch.skipped, _error, _remoteFile).ExecuteCachedTree(scheduler, std::move(stop), tree);
        if (!_data.empty()) {
            scheduler.ReturnFreeRecvPackets(std::move(_data));
        }
    } else if (_data.empty()) {
        // The server read 0 bytes: offset + skipped is at or past its EOF.
        EofBlockCacheJob(nullptr, inode, fetch.offset, fetch.skipped).ExecuteCachedTree(scheduler, std::move(stop), tree);
    } else {
        ApplyBlockCacheJob(nullptr, inode, fetch.size, fetch.offset, fetch.skipped, std::move(_data)).ExecuteCachedTree(scheduler, std::move(stop), tree);
    }
}

} // namespace FastTransport::TaskQueue
