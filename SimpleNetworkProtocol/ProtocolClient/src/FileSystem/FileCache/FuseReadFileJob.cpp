#include "FuseReadFileJob.hpp"
#include <Tracy.hpp>

#include <algorithm>
#include <array>
#include <bit>
#include <cerrno>
#include <chrono>
#include <memory>
#include <span>
#include <utility>

#include "FileCache/FileCache.hpp"
#include "FileCache/FuseReplyBufVec.hpp"
#include "FileCache/PinnedFuseBufVec.hpp"
#include "FuseReadFilePendingJob.hpp"
#include "FuseRequestTracker.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "NativeFile.hpp"
#include "PieceStatus.hpp"
#include "PrefixDiskReadFileCacheJob.hpp"
#include "ReadFileCacheJob.hpp"
#include "ReadPlan.hpp"
#include "ReadReplyJob.hpp"
#include "RequestReadFileJob.hpp"

#define TRACER() TRACE_LOGGER() << "[FuseReadFileJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::FileCache {

namespace {
    // The bytes of Zero blocks (BlockCache::Truncate); a kernel read is at most this long.
    constexpr std::array<char, FileSystem::BlockCache::MaxKernelRead> ZeroBytes {};

    // `view` with `zeros` zero bytes before it (zerosFirst) or after it.
    FileSystem::FileCache::PinnedFuseBufVec WithZeros(FileSystem::FileCache::BufferView view, size_t zeros, bool zerosFirst)
    {
        const std::size_t count = view.spans.size() + 1;
        auto bufvec = FileSystem::FileCache::AllocateFuseBufVec(count);
        bufvec->count = count;
        bufvec->idx = 0;
        bufvec->off = 0;
        const std::span<fuse_buf> bufs(static_cast<fuse_buf*>(bufvec->buf), count);
        const std::size_t zeroAt = zerosFirst ? 0 : count - 1;
        std::size_t span = 0;
        for (std::size_t i = 0; i < count; ++i) {
            bufs[i] = {}; // NOLINT(bugprone-invalid-enum-default-initialization)
            bufs[i].flags = std::bit_cast<fuse_buf_flags>(0);
            if (i == zeroAt) {
                bufs[i].mem = const_cast<char*>(ZeroBytes.data()); // NOLINT(cppcoreguidelines-pro-type-const-cast)
                bufs[i].size = zeros;
            } else {
                bufs[i].mem = const_cast<void*>(static_cast<const void*>(view.spans[span].data)); // NOLINT(cppcoreguidelines-pro-type-const-cast)
                bufs[i].size = view.spans[span].size;
                ++span;
            }
        }
        return { std::move(bufvec), std::move(view.pin) };
    }
} // namespace

FuseReadFileJob::FuseReadFileJob(fuse_req_t request, fuse_ino_t inode, size_t size, off_t offset, FileSystem::RemoteFileId remoteFile)
    : _request(request)
    , _inode(inode)
    , _size(size)
    , _offset(offset)
    , _remoteFile(remoteFile)
{
}

FuseReadFileJob::FuseReadFileJob(fuse_req_t request, fuse_ino_t inode, size_t size, off_t offset, FileSystem::RemoteFileId remoteFile,
    FileSystem::FileCache::RangePin arrivedBlockPin, FileSystem::FileCache::RangePin requestBlockPin)
    : _request(request)
    , _inode(inode)
    , _size(size)
    , _offset(offset)
    , _remoteFile(remoteFile)
    , _arrivedBlockPin(std::move(arrivedBlockPin))
    , _requestBlockPin(std::move(requestBlockPin))
{
}

FuseReadFileJob::~FuseReadFileJob() // NOLINT(bugprone-exception-escape)
{
    // Reply with EIO if this job is destroyed without executing (e.g. scheduler shut down
    // while the job was queued). Prevents the FUSE client from blocking indefinitely.
    // -ENOENT is expected: the requesting process may have died before we could reply.
    if (_request != nullptr) {
        LOGGER() << "FuseReadFileJob destroyed without executing, replying EIO to unblock client";
        FUSE_REPLY_SHUTDOWN(fuse_reply_err(FUSE_UNTRACK(_request), EIO));
    }
}

// Asks the server for [begin, end) of a block that is InFlight now.
void FuseReadFileJob::Request(FileSystem::Leaf& leaf, size_t blockIndex, std::pair<off_t, off_t> range, TaskQueue::ITaskScheduler& scheduler) const
{
    const auto blockOffset = static_cast<off_t>(blockIndex * static_cast<size_t>(Leaf::BlockSize));
    const auto [begin, end] = range;
    scheduler.Schedule(std::make_unique<TaskQueue::RequestReadFileJob>(
        nullptr, leaf.shared_from_this(), _inode, static_cast<size_t>(end - blockOffset), blockOffset, begin - blockOffset, _remoteFile));
}

// Requests blockIndex from the network and registers this job as pending so it re-runs
// when the block arrives. Reads ahead if the read is sequential (TriggerPrefetch).
// If the block is InCache, it ends before the read does: the file had another size when it
// was fetched. It is dropped and fetched again; ApplyBlockCacheJob ends the read if it is
// still short.
// If the block is already InFlight (another request is fetching it), just registers as pending.
void FuseReadFileJob::FetchBlock(FileSystem::Leaf& leaf, size_t blockIndex, FileTree& tree, TaskQueue::ITaskScheduler& scheduler)
{
    ZoneScopedN("FuseReadFileJob::FetchBlock");
    auto& blocks = leaf.Blocks();
    const auto makePendingJob = [&] {
        return std::make_unique<FuseReadFilePendingJob>(
            std::exchange(_request, nullptr), _inode, _size, _offset, _remoteFile, blockIndex, leaf, scheduler);
    };

    if (blocks.GetStatus(blockIndex) == FileSystem::PieceStatus::InCache) {
        TRACER() << "FetchBlock: blockIndex=" << blockIndex << " is short"
                 << " _offset=" << _offset << " _size=" << _size;
        if (auto freePackets = tree.GetCache().DropBlock(leaf, blockIndex); !freePackets.empty()) {
            scheduler.ReturnFreeRecvPackets(std::move(freePackets));
        }
    }

    if (blocks.SetInFlight(blockIndex)) {
        blocks.AddPendingJob(blockIndex, makePendingJob());
        // A read that runs again did not get enough with a part, or waited for
        // that of another read.
        const bool whole = _sequential || _runsAgain;
        const auto range = whole ? blocks.GetMissing(blockIndex) : blocks.GetNeeded(blockIndex, _offset, _size);
        Request(leaf, blockIndex, range, scheduler);
        if (range.second <= static_cast<off_t>(blockIndex + 1) * Leaf::BlockSize) {
            RequestRest(leaf, blockIndex, tree, scheduler);
        }

        TriggerPrefetch(leaf, blockIndex, tree, scheduler);
    } else {
        // The reader caught up with the blocks fetched ahead of it.
        if (_sequential) {
            blocks.GetReadAhead().NoteReaderWaits(blockIndex);
            TriggerPrefetch(leaf, blockIndex, tree, scheduler);
        }
        blocks.AddPendingJob(blockIndex, makePendingJob());
        RequestRest(leaf, blockIndex, tree, scheduler);
    }
}

void FuseReadFileJob::RequestRest(FileSystem::Leaf& leaf, size_t blockIndex, const FileTree& tree, TaskQueue::ITaskScheduler& scheduler) const
{
    auto& blocks = leaf.Blocks();
    const off_t readEnd = _offset + static_cast<off_t>(_size);
    const auto lastBlock = static_cast<size_t>((readEnd - 1) / Leaf::BlockSize);
    for (size_t index = blockIndex + 1; index <= lastBlock && tree.GetCache().GetFetches() < tree.GetCache().GetMaxFetches(); ++index) {
        const off_t begin = static_cast<off_t>(index) * Leaf::BlockSize;
        const off_t end = std::min(readEnd, begin + static_cast<off_t>(Leaf::BlockSize));
        if (blocks.GetStatus(index) != FileSystem::PieceStatus::NotFound || blocks.IsOnDisk(begin, static_cast<size_t>(end - begin))) {
            continue;
        }
        const auto range = blocks.GetNeeded(index, _offset, _size);
        if (range.first != range.second && blocks.SetInFlight(index)) {
            Request(leaf, index, range, scheduler);
        }
    }
}

void FuseReadFileJob::TriggerPrefetch(FileSystem::Leaf& leaf, size_t blockIndex, const FileTree& tree, TaskQueue::ITaskScheduler& scheduler)
{
    ZoneScopedN("FuseReadFileJob::TriggerPrefetch");
    auto& blocks = leaf.Blocks();
    // ReadAhead::GetBlocks ahead of a reader that goes through the file in
    // order, up to ReadAhead::Step less until that many can be asked for together;
    // nothing for random reads, which would only fetch blocks nobody reads.
    if (!_sequential) {
        return;
    }
    const int maxFetches = tree.GetCache().GetMaxFetches();
    const size_t ahead = std::min(blocks.GetReadAhead().GetBlocks(), static_cast<size_t>(maxFetches));
    bool begun = false;
    for (size_t i = 1; i <= ahead && tree.GetCache().GetFetches() < maxFetches; i++) {
        const size_t prefetchBlockIndex = blockIndex + i;
        const auto prefetchOffset = static_cast<off_t>(prefetchBlockIndex * static_cast<size_t>(Leaf::BlockSize));
        if (static_cast<size_t>(prefetchOffset) >= leaf.GetSize()) {
            break;
        }
        const auto missing = blocks.GetMissing(prefetchBlockIndex);
        if (missing.first == missing.second || blocks.GetStatus(prefetchBlockIndex) != FileSystem::PieceStatus::NotFound) {
            continue;
        }
        if (!begun && i + FileSystem::ReadAhead::Step > ahead + 1) {
            // All before it are there or on their way.
            break;
        }
        begun = true;
        if (blocks.SetInFlight(prefetchBlockIndex)) {
            Request(leaf, prefetchBlockIndex, missing, scheduler);
        }
    }
}

// The cache file holding OnDisk block blockIndex. If it cannot be opened, the
// block is marked NotFound so it is fetched from the server instead.
FileSystem::NativeFile::Ptr FuseReadFileJob::OpenCacheFile(FileSystem::Leaf& leaf, size_t blockIndex, FileTree& tree)
{
    auto file = tree.GetCache().OpenCacheFile(leaf.Blocks());
    if (file == nullptr) {
        LOGGER() << "[FuseReadFileJob] " << "cache file cannot be opened, errno=" << errno << ", fetching block " << blockIndex << " again";
        (void)leaf.Blocks().DropBlocks(blockIndex, blockIndex); // nothing of it is in memory
    }
    return file;
}

void FuseReadFileJob::ExecuteCachedTree(TaskQueue::ITaskScheduler& scheduler, std::stop_token stop, FileTree& tree)
{
    ZoneScopedN("FuseReadFileJob::ExecuteCachedTree");
    if (stop.stop_requested()) {
        TRACER() << "Job cancelled";
        FUSE_REPLY_SHUTDOWN(fuse_reply_err(FUSE_UNTRACK(std::exchange(_request, nullptr)), EIO));
        return;
    }
    TRACER() << "[read]"
             << " request: " << _request
             << " inode: " << _inode
             << " size: " << _size
             << " offset: " << _offset
             << " remoteFile: " << _remoteFile;

    auto& leaf = _inode == FUSE_ROOT_ID ? tree.GetRoot() : *(reinterpret_cast<Leaf*>(_inode)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

    if (leaf.GetSize() <= _offset) {
        // At or past EOF: 0 bytes, not an error. Reachable when the kernel's
        // size is ahead of the Leaf's (e.g. the file shrank on the server).
        TRACER() << "offset at or past EOF";
        FUSE_REPLY_SHUTDOWN(fuse_reply_buf(FUSE_UNTRACK(std::exchange(_request, nullptr)), nullptr, 0));
        return;
    }

    if (leaf.GetSize() < _offset + _size) {
        TRACER() << "Last block is not full";
        _size = leaf.GetSize() - _offset;
    }
    auto& blocks = leaf.Blocks();
    _sequential = !_runsAgain && blocks.GetReadAhead().NoteRead(_offset, _size);
    tree.GetCache().NoteDataUsed(leaf, std::chrono::steady_clock::now());

    const size_t blockIndex = static_cast<size_t>(_offset) / static_cast<size_t>(Leaf::BlockSize);
    blocks.StoreZeros(_offset, _size);
    auto plan = PlanRead(blocks, _offset, _size);
    if (plan.kind == ReadPlan::Kind::ForgetZeros) {
        for (size_t index = blockIndex; index <= (static_cast<size_t>(_offset) + _size - 1) / static_cast<size_t>(Leaf::BlockSize); ++index) {
            blocks.ForgetZeros(index);
        }
        blocks.StoreZeros(_offset, _size);
        plan = PlanRead(blocks, _offset, _size);
    }

    switch (plan.kind) {
    case ReadPlan::Kind::Memory: {
        TriggerPrefetch(leaf, blockIndex, tree, scheduler);
        auto pinned = buildPinnedBufVec(std::move(plan.memory));
        if (_size >= ReadReplyJob::MinSize) {
            scheduler.Schedule(std::make_unique<ReadReplyJob>(std::exchange(_request, nullptr), std::move(pinned)));
            break;
        }
        FUSE_REPLY_SHUTDOWN(FileSystem::FileCache::ReplyBufVec(FUSE_UNTRACK(std::exchange(_request, nullptr)), pinned.get()));
        break;
    }
    case ReadPlan::Kind::Zeros:
        FUSE_REPLY_SHUTDOWN(fuse_reply_buf(FUSE_UNTRACK(std::exchange(_request, nullptr)), ZeroBytes.data(), _size));
        break;
    case ReadPlan::Kind::ZerosThenMemory:
    case ReadPlan::Kind::MemoryThenZeros: {
        const size_t zeros = _size - plan.memory.TotalSize();
        const auto reply = WithZeros(std::move(plan.memory), zeros, plan.kind == ReadPlan::Kind::ZerosThenMemory);
        FUSE_REPLY_SHUTDOWN(FileSystem::FileCache::ReplyBufVec(FUSE_UNTRACK(std::exchange(_request, nullptr)), reply.get()));
        break;
    }
    case ReadPlan::Kind::Disk:
    case ReadPlan::Kind::DiskThenMemory:
    case ReadPlan::Kind::MemoryThenDisk:
        ReadFromDisk(leaf, plan, tree, scheduler);
        break;
    case ReadPlan::Kind::Fetch:
    case ReadPlan::Kind::ForgetZeros: // no zeros are left
        // The read runs again when the block arrives: another block it needs may
        // be evicted meanwhile.
        FetchBlock(leaf, plan.block, tree, scheduler);
        break;
    }
}

void FuseReadFileJob::ReadFromDisk(FileSystem::Leaf& leaf, ReadPlan& plan, FileTree& tree, TaskQueue::ITaskScheduler& scheduler)
{
    auto file = OpenCacheFile(leaf, plan.block, tree);
    if (file == nullptr) {
        plan.memory = {};
        FetchBlock(leaf, plan.block, tree, scheduler);
        return;
    }
    auto& blocks = leaf.Blocks();
    if (plan.kind == ReadPlan::Kind::MemoryThenDisk) {
        const size_t diskSize = _size - plan.memory.TotalSize();
        const off_t diskOffset = _offset + static_cast<off_t>(plan.memory.TotalSize());
        scheduler.Schedule(std::make_unique<PrefixDiskReadFileCacheJob>(std::exchange(_request, nullptr), buildPinnedBufVec(std::move(plan.memory)), std::move(file), diskOffset, diskSize, blocks.PinDisk(diskOffset, diskSize)));
        return;
    }
    // The blocks after those on disk may be missing.
    TriggerPrefetch(leaf, plan.block, tree, scheduler);
    auto pin = blocks.PinDisk(_offset, _size);
    if (plan.kind == ReadPlan::Kind::DiskThenMemory) {
        scheduler.Schedule(std::make_unique<ReadFileCacheJob>(std::exchange(_request, nullptr), std::move(file), _size, _offset, std::move(pin), buildPinnedBufVec(std::move(plan.memory))));
    } else {
        scheduler.Schedule(std::make_unique<ReadFileCacheJob>(std::exchange(_request, nullptr), std::move(file), _size, _offset, std::move(pin)));
    }
}

} // namespace FastTransport::FileCache
