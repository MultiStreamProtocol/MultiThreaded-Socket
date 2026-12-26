#include "FuseReadFileJob.hpp"
#include "FreeRecvPacketsJob.hpp"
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
#include "FuseRequestTracker.hpp"
#include "IClientTaskScheduler.hpp"
#include "IPendingJob.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "NativeFile.hpp"
#include "PieceStatus.hpp"
#include "PrefixDiskReadFileCacheJob.hpp"
#include "ReadFileCacheJob.hpp"
#include "RequestReadFileJob.hpp"

#define TRACER() TRACE_LOGGER() << "[FuseReadFileJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace {

// The bytes of Zero blocks (BlockCache::Truncate); a kernel read is at most this long.
constexpr std::array<char, FastTransport::FileSystem::BlockCache::MaxKernelRead> ZeroBytes {};

// `view` with `zeros` zero bytes before it (zerosFirst) or after it.
FastTransport::FileSystem::FileCache::PinnedFuseBufVec WithZeros(FastTransport::FileSystem::FileCache::BufferView view, size_t zeros, bool zerosFirst)
{
    const std::size_t count = view.spans.size() + 1;
    auto bufvec = FastTransport::FileSystem::FileCache::AllocateFuseBufVec(count);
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

// Pending job stored in Leaf when a required block is not yet in cache.
// Execute() is called by ResponseReadFileInJob when the block arrives, and reschedules
// FuseReadFileJob so it can re-evaluate the full cross-block read from scratch.
class FuseReadFilePendingJob : public FastTransport::FileSystem::IPendingJob {
public:
    FuseReadFilePendingJob(fuse_req_t request, fuse_ino_t inode, size_t size, off_t offset,
        FastTransport::FileSystem::RemoteFileId remoteFile, size_t arrivedBlockIndex,
        FastTransport::FileSystem::Leaf* leaf, FastTransport::TaskQueue::ITaskScheduler* scheduler)
        : _request(request)
        , _inode(inode)
        , _size(size)
        , _offset(offset)
        , _remoteFile(remoteFile)
        , _arrivedBlockIndex(arrivedBlockIndex)
        , _leaf(leaf)
        , _scheduler(scheduler)
    {
    }

    void Execute() override
    {
        const auto arrivedBlockOffset = static_cast<off_t>(_arrivedBlockIndex * static_cast<size_t>(FastTransport::FileSystem::Leaf::BlockSize));
        const size_t requestBlockIndex = static_cast<size_t>(_offset) / static_cast<size_t>(FastTransport::FileSystem::Leaf::BlockSize);
        const auto requestBlockOffset = static_cast<off_t>(requestBlockIndex * static_cast<size_t>(FastTransport::FileSystem::Leaf::BlockSize));
        auto arrivedPin = std::move(_leaf->Blocks().GetData(arrivedBlockOffset, static_cast<size_t>(FastTransport::FileSystem::Leaf::BlockSize)).pin);
        auto requestPin = std::move(_leaf->Blocks().GetData(requestBlockOffset, static_cast<size_t>(FastTransport::FileSystem::Leaf::BlockSize)).pin);
        // Null _request before passing it so Cancel() won't double-reply.
        auto job = std::make_unique<FastTransport::FileCache::FuseReadFileJob>(std::exchange(_request, nullptr), _inode, _size, _offset, _remoteFile, std::move(arrivedPin), std::move(requestPin));
        job->SetRunsAgain();
        dynamic_cast<FastTransport::TaskQueue::IClientTaskScheduler&>(*_scheduler).ScheduleCacheTreeJob(std::move(job));
    }

    void ExecuteNow(FastTransport::FileSystem::FileTree& tree) override
    {
        FastTransport::FileCache::FuseReadFileJob job(std::exchange(_request, nullptr), _inode, _size, _offset, _remoteFile);
        job.SetRunsAgain();
        job.ExecuteCachedTree(*_scheduler, {}, tree);
    }

    void Cancel() override
    {
        if (_request != nullptr) {
            LOGGER() << "FuseReadFilePendingJob cancelled before execution, replying EIO to unblock client";
            FUSE_REPLY_SHUTDOWN(fuse_reply_err(FUSE_UNTRACK(_request), EIO));
            _request = nullptr;
        }
    }

    void Fail(int error) override
    {
        if (_request != nullptr) {
            LOGGER() << "FuseReadFilePendingJob: block fetch failed, error=" << error;
            FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(std::exchange(_request, nullptr)), error));
        }
    }

    void Eof(off_t eofOffset) override
    {
        if (_request == nullptr) {
            return;
        }
        if (eofOffset <= _offset) {
            LOGGER() << "FuseReadFilePendingJob: read at or past server EOF " << eofOffset << ", replying 0 bytes";
            FUSE_ASSERT_REPLY(fuse_reply_buf(FUSE_UNTRACK(std::exchange(_request, nullptr)), nullptr, 0));
            return;
        }
        // Part of the read lies before EOF (in blocks before the awaited one):
        // run it again for just that part.
        const size_t sizeBeforeEof = std::min(_size, static_cast<size_t>(eofOffset - _offset));
        auto job = std::make_unique<FastTransport::FileCache::FuseReadFileJob>(std::exchange(_request, nullptr), _inode, sizeBeforeEof, _offset, _remoteFile);
        job->SetRunsAgain();
        dynamic_cast<FastTransport::TaskQueue::IClientTaskScheduler&>(*_scheduler).ScheduleCacheTreeJob(std::move(job));
    }

    [[nodiscard]] FastTransport::FileSystem::RemoteFileId GetRemoteFile() const override { return _remoteFile; }

private:
    fuse_req_t _request;
    fuse_ino_t _inode;
    size_t _size;
    off_t _offset;
    FastTransport::FileSystem::RemoteFileId _remoteFile;
    size_t _arrivedBlockIndex;
    FastTransport::FileSystem::Leaf* _leaf;
    FastTransport::TaskQueue::ITaskScheduler* _scheduler;
};

} // anonymous namespace

namespace FastTransport::FileCache {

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
            std::exchange(_request, nullptr), _inode, _size, _offset, _remoteFile, blockIndex, &leaf, &scheduler);
    };

    if (blocks.GetStatus(blockIndex) == FileSystem::PieceStatus::InCache) {
        TRACER() << "FetchBlock: blockIndex=" << blockIndex << " is short"
                 << " _offset=" << _offset << " _size=" << _size;
        if (auto freePackets = tree.GetCache().DropBlock(leaf, blockIndex); !freePackets.empty()) {
            scheduler.ScheduleReadNetworkJob(std::make_unique<TaskQueue::FreeRecvPacketsJob>(std::move(freePackets)));
        }
    }

    if (blocks.SetInFlight(blockIndex)) {
        blocks.AddPendingJob(blockIndex, makePendingJob());
        const auto blockOffset = static_cast<off_t>(blockIndex * static_cast<size_t>(Leaf::BlockSize));
        scheduler.Schedule(std::make_unique<TaskQueue::RequestReadFileJob>(
            nullptr, leaf.shared_from_this(), _inode, static_cast<size_t>(Leaf::BlockSize), blockOffset, 0, _remoteFile));

        TriggerPrefetch(leaf, blockIndex, tree, scheduler);
    } else {
        // The reader caught up with the blocks fetched ahead of it.
        if (_sequential) {
            blocks.NoteReaderWaits(blockIndex);
            TriggerPrefetch(leaf, blockIndex, tree, scheduler);
        }
        blocks.AddPendingJob(blockIndex, makePendingJob());
    }
}

bool FuseReadFileJob::ReplyZeros(FileSystem::Leaf& leaf, FileTree& tree, TaskQueue::ITaskScheduler& scheduler)
{
    auto& blocks = leaf.Blocks();
    const auto blockSize = static_cast<size_t>(Leaf::BlockSize);
    const size_t first = static_cast<size_t>(_offset) / blockSize;
    const size_t last = (static_cast<size_t>(_offset) + _size - 1) / blockSize;
    const auto isZero = [&blocks](size_t index) { return blocks.GetStatus(index) == FileSystem::PieceStatus::Zero; };
    if (!isZero(first) && !isZero(last)) {
        return false;
    }
    if (_size > ZeroBytes.size() || last > first + 1) {
        // Not a kernel read (those fit in a block and in ZeroBytes).
        for (size_t index = first; index <= last; ++index) {
            blocks.ForgetZeros(index);
        }
        return false;
    }
    if (isZero(first) && isZero(last)) {
        TRACER() << "zeros past a truncate"
                 << " request: " << _request;
        FUSE_ASSERT_REPLY(fuse_reply_buf(FUSE_UNTRACK(std::exchange(_request, nullptr)), ZeroBytes.data(), _size));
        return true;
    }

    // The read runs from a Zero block into one with data, or the other way.
    const size_t boundary = last * blockSize;
    const bool zerosFirst = isZero(first);
    const size_t zeroIndex = zerosFirst ? first : last;
    const size_t dataIndex = zerosFirst ? last : first;
    const auto dataOffset = static_cast<off_t>(zerosFirst ? boundary : static_cast<size_t>(_offset));
    const size_t dataSize = zerosFirst ? static_cast<size_t>(_offset) + _size - boundary : boundary - static_cast<size_t>(_offset);
    auto view = tree.GetData(_inode, dataOffset, dataSize);
    if (view.TotalSize() == dataSize) {
        TRACER() << "data and zeros past a truncate"
                 << " request: " << _request;
        const auto reply = WithZeros(std::move(view), _size - dataSize, zerosFirst);
        FUSE_ASSERT_REPLY(FileSystem::FileCache::ReplyBufVec(FUSE_UNTRACK(std::exchange(_request, nullptr)), reply.get()));
        return true;
    }
    view = {};
    const FileSystem::PieceStatus dataStatus = blocks.GetStatus(dataIndex);
    if ((dataStatus == FileSystem::PieceStatus::NotFound || dataStatus == FileSystem::PieceStatus::InFlight) && !blocks.IsOnDisk(dataOffset, dataSize)) {
        // Runs again when the data block arrives; the Zero block stays.
        FetchBlock(leaf, dataIndex, tree, scheduler);
        return true;
    }
    // The data is on disk or only partly in memory: read the usual way.
    blocks.ForgetZeros(zeroIndex);
    return false;
}

void FuseReadFileJob::TriggerPrefetch(FileSystem::Leaf& leaf, size_t blockIndex, const FileTree& tree, TaskQueue::ITaskScheduler& scheduler)
{
    ZoneScopedN("FuseReadFileJob::TriggerPrefetch");
    auto& blocks = leaf.Blocks();
    // BlockCache::GetReadAhead blocks ahead of a reader that goes through the file in
    // order, kept that far ahead on every read; nothing for random reads, which would only
    // fetch blocks nobody reads.
    if (!_sequential) {
        return;
    }
    const size_t ahead = blocks.GetReadAhead();
    for (size_t i = 1; i <= ahead && tree.GetCache().GetFetches() < FileSystem::CacheIndex::MaxFetches; i++) {
        const size_t prefetchBlockIndex = blockIndex + i;
        const auto prefetchOffset = static_cast<off_t>(prefetchBlockIndex * static_cast<size_t>(Leaf::BlockSize));
        if (static_cast<size_t>(prefetchOffset) >= leaf.GetSize()) {
            break;
        }
        if (blocks.SetInFlight(prefetchBlockIndex)) {
            scheduler.Schedule(std::make_unique<TaskQueue::RequestReadFileJob>(
                nullptr, leaf.shared_from_this(), _inode, static_cast<size_t>(Leaf::BlockSize), prefetchOffset, 0, _remoteFile));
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
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(std::exchange(_request, nullptr)), EIO));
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
        FUSE_ASSERT_REPLY(fuse_reply_buf(FUSE_UNTRACK(std::exchange(_request, nullptr)), nullptr, 0));
        return;
    }

    if (leaf.GetSize() < _offset + _size) {
        TRACER() << "Last block is not full";
        _size = leaf.GetSize() - _offset;
    }
    auto& blocks = leaf.Blocks();
    _sequential = !_runsAgain && blocks.NoteRead(_offset, _size);
    tree.GetCache().NoteDataUsed(leaf, std::chrono::steady_clock::now());

    if (ReplyZeros(leaf, tree, scheduler)) {
        return;
    }

    auto buffer = tree.GetData(_inode, _offset, _size);

    if (!buffer.HasData()) {
        const size_t blockIndex = static_cast<size_t>(_offset) / static_cast<size_t>(Leaf::BlockSize);

        const size_t blockEnd = (blockIndex + 1) * static_cast<size_t>(Leaf::BlockSize);
        const FileSystem::NativeFile::Ptr file = blocks.IsOnDisk(_offset, std::min(_size, blockEnd - static_cast<size_t>(_offset)))
            ? OpenCacheFile(leaf, blockIndex, tree)
            : nullptr;
        if (file != nullptr) {
            // The blocks after those on disk may be missing.
            TriggerPrefetch(leaf, blockIndex, tree, scheduler);

            if (static_cast<size_t>(_offset) + _size > blockEnd) {
                const size_t nextBlockIndex = blockEnd / static_cast<size_t>(Leaf::BlockSize);
                const auto nextStatus = blocks.GetStatus(nextBlockIndex);

                if (!blocks.IsOnDisk(static_cast<off_t>(blockEnd), static_cast<size_t>(_offset) + _size - blockEnd)) {
                    // B+1 is not on disk — try to get it from memory.
                    const size_t secondPartSize = static_cast<size_t>(_offset) + _size - blockEnd;
                    auto pinned = blocks.GetData(static_cast<off_t>(blockEnd), secondPartSize);
                    if (pinned.TotalSize() == secondPartSize) {
                        // B+1 in memory: disk B (first part) + memory B+1 (second part).
                        scheduler.Schedule(std::make_unique<ReadFileCacheJob>(std::exchange(_request, nullptr), file, _size, _offset,
                            blocks.PinDisk(_offset, _size), buildPinnedBufVec(std::move(pinned))));
                        return;
                    }

                    if (pinned.HasData()) {
                        // B+1 is shorter than the file is now: fetched again.
                        pinned = {};
                        FetchBlock(leaf, nextBlockIndex, tree, scheduler);
                        return;
                    }

                    // B+1 not in memory yet — wait for it rather than issuing a short disk read.
                    if (nextStatus == FileSystem::PieceStatus::InCache) {
                        TRACER() << "[loop-A] B=" << blockIndex << " OnDisk, B+1=" << nextBlockIndex
                                 << " InCache but GetData(blockEnd=" << blockEnd << ", secondPartSize=" << secondPartSize << ") HasData=false"
                                 << " _offset=" << _offset << " _size=" << _size;
                        dynamic_cast<TaskQueue::IClientTaskScheduler&>(scheduler).ScheduleCacheTreeJob(std::make_unique<FuseReadFileJob>(std::exchange(_request, nullptr), _inode, _size, _offset, _remoteFile));
                        return;
                    }
                    if (blocks.SetInFlight(nextBlockIndex)) {
                        blocks.AddPendingJob(nextBlockIndex, std::make_unique<FuseReadFilePendingJob>(std::exchange(_request, nullptr), _inode, _size, _offset, _remoteFile, nextBlockIndex, &leaf, &scheduler));
                        const auto nextBlockOffset = static_cast<off_t>(nextBlockIndex * static_cast<size_t>(Leaf::BlockSize));
                        scheduler.Schedule(std::make_unique<TaskQueue::RequestReadFileJob>(
                            nullptr, leaf.shared_from_this(), _inode, static_cast<size_t>(Leaf::BlockSize), nextBlockOffset, 0, _remoteFile));
                    } else if (blocks.GetStatus(nextBlockIndex) == FileSystem::PieceStatus::InCache) {
                        TRACER() << "[loop-B] B=" << blockIndex << " OnDisk, B+1=" << nextBlockIndex
                                 << " became InCache between SetInFlight check, _offset=" << _offset;
                        dynamic_cast<TaskQueue::IClientTaskScheduler&>(scheduler).ScheduleCacheTreeJob(std::make_unique<FuseReadFileJob>(std::exchange(_request, nullptr), _inode, _size, _offset, _remoteFile));
                        return;
                    } else {
                        blocks.AddPendingJob(nextBlockIndex, std::make_unique<FuseReadFilePendingJob>(std::exchange(_request, nullptr), _inode, _size, _offset, _remoteFile, nextBlockIndex, &leaf, &scheduler));
                    }
                    return;
                }
            }

            // Either no cross-block or both B and B+1 are on disk: full disk read is correct.
            scheduler.Schedule(std::make_unique<ReadFileCacheJob>(std::exchange(_request, nullptr), file, _size, _offset, blocks.PinDisk(_offset, _size)));
            return;
        }

        // Use pending mechanism so FuseReadFileJob re-runs when the block arrives. Embedding
        // _request directly in RequestReadFileJob would produce a short reply for cross-block
        // reads: replySize covers only bytes within block B, missing the B+1 tail.
        FetchBlock(leaf, blockIndex, tree, scheduler);
        return;
    }

    const size_t totalBytes = buffer.TotalSize();

    if (totalBytes < _size) {
        // Partial data: FUSE read spans two cache blocks and the next block is not yet in cache.
        TRACER() << "[partial] totalBytes=" << totalBytes << " _size=" << _size << " _offset=" << _offset;
        const auto skipped = static_cast<off_t>(totalBytes);
        const size_t nextBlockIndex = static_cast<size_t>(_offset + skipped) / static_cast<size_t>(Leaf::BlockSize);
        const FileSystem::NativeFile::Ptr file = blocks.IsOnDisk(_offset + skipped, _size - totalBytes)
            ? OpenCacheFile(leaf, nextBlockIndex, tree)
            : nullptr;
        if (file != nullptr) {
            // Block B is InCache (buffer holds it) and B+1 is OnDisk.
            // Do NOT read from disk at _offset: block B is not on disk, so the disk cache at
            // _offset is stale/empty. Use buffer as a prefix and read only the B+1 portion from disk.
            const size_t secondPartSize = _size - totalBytes;
            const off_t diskOffset = _offset + skipped;
            scheduler.Schedule(std::make_unique<PrefixDiskReadFileCacheJob>(std::exchange(_request, nullptr), buildPinnedBufVec(std::move(buffer)), file, diskOffset, secondPartSize, blocks.PinDisk(diskOffset, secondPartSize)));
            return;
        }

        // Block B may be evicted during the network round-trip for B+1. Re-running via pending
        // re-evaluates block B's state (InCache / OnDisk / NotFound) at reply time.
        FetchBlock(leaf, nextBlockIndex, tree, scheduler);
        return;
    }

    const size_t blockIndex = static_cast<size_t>(_offset) / static_cast<size_t>(Leaf::BlockSize);
    TriggerPrefetch(leaf, blockIndex, tree, scheduler);

    const auto pinned = buildPinnedBufVec(std::move(buffer));
    FUSE_ASSERT_REPLY(FileSystem::FileCache::ReplyBufVec(FUSE_UNTRACK(std::exchange(_request, nullptr)), pinned.get()));
}

} // namespace FastTransport::FileCache
