#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <sys/types.h>
#include <unordered_map>
#include <utility>
#include <vector>

#include "BlockSize.hpp"
#include "ByteRanges.hpp"
#include "DiskBlocks.hpp"
#include "FileCache/BufferView.hpp"
#include "FileCache/Range.hpp"
#include "IPendingJob.hpp"
#include "MultiList.hpp"
#include "PayloadParts.hpp"
#include "PieceStatus.hpp"
#include "PiecesStatus.hpp"
#include "ReadAhead.hpp"

namespace FastTransport::Protocol {
class IPacket;
} // namespace FastTransport::Protocol

namespace FastTransport::FileSystem {

class Leaf;
class NativeFile;

// The data of one file on the client: blocks in memory, in the cache file and on
// their way from the server. Belongs to the inode's cacheTreeQueue shard; only the
// size is read elsewhere.
class BlockCache {
    using Data = Containers::MultiList<std::unique_ptr<Protocol::IPacket>>;

public:
    BlockCache(Leaf& leaf, std::atomic<std::uintmax_t>& size);
    BlockCache(const BlockCache& that) = delete;
    BlockCache(BlockCache&& that) = delete;
    BlockCache& operator=(const BlockCache& that) = delete;
    BlockCache& operator=(BlockCache&& that) = delete;
    ~BlockCache();

    // The file was truncated or extended to `size`: takes the new size and
    // drops the cached blocks from the one holding the old end to the one
    // holding the new end. The rest of the cache stays. Runs on the Leaf's
    // cacheTreeQueue shard, like every other data-cache operation. Returns the
    // dropped packets: give them back to the receive pool (see
    // InvalidateDataCache).
    [[nodiscard]] Data Resize(std::uintmax_t size);
    // The client truncated the file to `size` itself (setattr), and the server
    // confirmed it. Like Resize, but the bytes between the two ends are zero
    // now, and so is everything past a shrunk end once the file grows again:
    // the blocks wholly in that range become Zero and are read without asking
    // the server. Blocks in flight or with a write in flight are only dropped,
    // as their data may still arrive.
    [[nodiscard]] Data Truncate(std::uintmax_t size);
    // A write of `data` at `offset` is on its way to the server: the file grows
    // at once if it ends past the end. The bytes go from the packets of the
    // message to the cache file, after the rest of the block if that is in
    // memory, and the block's ranges that are good there are noted (IsOnDisk):
    // the client reads what it wrote without the server. Until FinishWrite, the
    // touched blocks count as being written.
    [[nodiscard]] Data ApplyWriteToCache(off_t offset, const Protocol::PayloadParts& data);
    // The server answered that write: it failed (the touched blocks are
    // dropped, they may hold bytes the server does not have), or the file is
    // now `size` long (Resize).
    [[nodiscard]] Data FinishWrite(off_t offset, std::size_t length, bool failed, std::uintmax_t size);
    // The server put other bytes there, and the file is now `size` long: the
    // blocks with them are dropped.
    [[nodiscard]] Data ReplaceRange(off_t offset, std::size_t length, std::uintmax_t size);
    [[nodiscard]] bool HasPendingWrite(std::size_t blockIndex) const;
    [[nodiscard]] ReadAhead& GetReadAhead() noexcept { return _readAhead; }
    // Whether these bytes, of a block that is not in memory, are in the cache file.
    [[nodiscard]] bool IsOnDisk(off_t offset, std::size_t size) const;
    // The block is in the cache file in part: what the client wrote.
    [[nodiscard]] bool HasWrittenRanges(std::size_t blockIndex) const { return _written.contains(blockIndex); }
    // What to ask the server for, as [begin, end) in the file: the whole block, or
    // of one with written ranges what is from the first gap to the last. Empty if
    // nothing is missing.
    [[nodiscard]] std::pair<off_t, off_t> GetMissing(std::size_t blockIndex) const;
    // The server's `size` bytes at `offset` for such a block. It may have read
    // them before a write reached it, so they only fill the gaps between the
    // written ranges. `data` stays the caller's.
    enum class Merge : std::uint8_t {
        Done,
        // The server's file ends before the client's: returned with that end.
        EndsEarly,
        // The block was dropped, or a gap is left that a new fetch fills.
        FetchAgain,
    };
    [[nodiscard]] std::pair<Merge, off_t> MergeBlock(std::size_t blockIndex, off_t offset, std::size_t size, Data& data);
    // The file in the cache folder that holds this Leaf's cached blocks: one
    // per Leaf, named by a number no other Leaf of this process gets, so files
    // with the same name in different directories (or a file deleted and
    // created again) never share cached data. ~Leaf deletes it.
    std::filesystem::path GetCachePath() const;

    // The server's `size` bytes for a block, from its start: less than a block at
    // the end of the file. If the block is in memory already, the longer data stays.
    // Returns the packets that are not needed; also `data`, if it is not a block.
    Data AddData(off_t offset, size_t size, Data&& data);
    FileCache::BufferView GetData(off_t offset, size_t size) const;
    struct ExtractedBlock {
        off_t offset;
        size_t size; // from `offset`, the start of the block
        Data data;
        std::uint64_t eviction; // for FinishEviction
    } __attribute__((aligned(64)));
    ExtractedBlock ExtractBlock(size_t index);
    // The block ExtractBlock took out is about to be written to the cache file:
    // returns whether it may be. Not if it was dropped, written or fetched
    // again meanwhile: the copy is stale then, and a newer one of the same
    // block may wait behind it.
    [[nodiscard]] bool FinishEviction(size_t index, std::uint64_t eviction);
    // Another thread is about to write that copy to the cache file. Returns
    // whether it may: see FinishEviction. Until FinishStore nothing else writes
    // the block there, since the older bytes could land on top. Reads of
    // the block wait for the end (SetInFlight), unless it is dropped.
    [[nodiscard]] bool BeginStore(size_t index, std::uint64_t eviction);
    // The write is over. The block is OnDisk if it was `written` and the copy is
    // still good. After a failed write it is fetched again, not served from a bad
    // cache file.
    void FinishStore(size_t index, std::uint64_t eviction, bool written);
    // See DiskBlocks::Pin.
    [[nodiscard]] std::shared_ptr<const void> PinDisk(off_t offset, std::size_t size) { return _disk.Pin(offset, size); }
    // The blocks that take space in the cache file, also those that were
    // dropped since. CacheIndex counts them (NoteBlockOnDisk, FreeDiskBlock).
    [[nodiscard]] const DiskBlocks& GetDiskBlocks() const noexcept { return _disk; }
    // Returns whether the block is new there.
    bool AddDiskBlock(std::size_t index) { return _disk.Add(index); }
    // Its space was freed: it is NotFound now.
    void RemoveDiskBlock(std::size_t index);
    // Deletes the cache file. Its blocks are NotFound.
    void RemoveCacheFile();
    size_t GetFirstBlockIndex() const;
    // Packets of retired ranges (see _retiredRanges) whose pins are released,
    // for the caller to give back to the pool. They still count as cached
    // until then.
    Data TakeReleasedRetiredPackets();
    // Drops the cached data of blocks first..last and marks them NotFound, so
    // the next read fetches them again. Returns the free packets.
    [[nodiscard]] Data DropBlocks(std::size_t first, std::size_t last);

    static constexpr std::size_t MaxKernelRead = MaxKernelReadSize;
    static constexpr ssize_t BlockSize = CacheBlockSize;

    // NotFound past the end. It changes only in here.
    [[nodiscard]] PieceStatus GetStatus(std::size_t index) const { return index < _piecesStatus.Size() ? _piecesStatus.GetStatus(index) : PieceStatus::NotFound; }
    // The fetch of the block brought no data: it may be asked for again.
    void NoteNoData(std::size_t index);
    // A Zero block is to be read from the server like the others.
    void ForgetZeros(std::size_t index);

    // The Leaf stays alive until FinishFetch, also when the file is deleted and
    // forgotten meanwhile: the answer names it by its address.
    // False if the block need not be asked for: it is here, was asked for, or is
    // on its way to the cache file. In the last two cases a pending job runs
    // when it has arrived.
    bool SetInFlight(size_t blockIndex);
    // The answer came. Hold the result while the Leaf is used.
    [[nodiscard]] std::shared_ptr<Leaf> FinishFetch();
    // The fetch of the block was answered. If the block was dropped while the
    // fetch was on its way, the answer may predate the change: returns how
    // many of its pending jobs, the first ones, had been waiting before the
    // drop and may still have that data. The block must not stay in the cache
    // and is NotFound now. Otherwise nullopt.
    // A dropped block stays InFlight until then, so a block has one fetch at
    // a time and the answer is known to be that one's.
    [[nodiscard]] std::optional<std::size_t> TakeStaleFetch(std::size_t blockIndex);
    void AddPendingJob(size_t blockIndex, std::unique_ptr<IPendingJob> job);
    std::vector<std::unique_ptr<IPendingJob>> TakePendingJobs(size_t blockIndex);
    // Drops all cached data. Returns the packets that are free now; the caller
    // must give them back to the receive pool, or the pool shrinks and the
    // client stops receiving. Ranges a reply still points into are retired
    // instead (see _retiredRanges).
    [[nodiscard]] Data InvalidateDataCache();
    // The reads that wait for a block get EIO.
    void CancelPendingJobs();
    // At shutdown: no answer will come (FinishFetch).
    void DropFetchPin() noexcept { _fetchPin.reset(); }

private:
    // The block is InFlight and was dropped: see TakeStaleFetch.
    void MarkFetchStale(std::size_t index);
    [[nodiscard]] std::shared_ptr<NativeFile> OpenCacheFile();
    // The file grows to `size` with a write at `offset`.
    [[nodiscard]] Data Extend(off_t offset, std::uintmax_t size);
    // The block is good only up to `end`, a place in the file. Moves it to the
    // cache file.
    [[nodiscard]] Data KeepOnDisk(std::size_t index, std::uintmax_t end);
    // Moves a block from memory to the cache file, whole or not.
    [[nodiscard]] Data MoveToDisk(std::size_t index);
    // The client's own bytes. False if they are not in the cache file: the
    // block has to be dropped.
    [[nodiscard]] bool WriteToDisk(std::size_t index, off_t offset, const Protocol::PayloadParts& data);
    // These bytes of the block are good in the cache file. False if there are too many
    // pieces to remember.
    [[nodiscard]] bool AddWritten(std::size_t index, off_t begin, off_t end);
    void DropWritten(std::size_t index);
    // Truncate: the block at `index` holds only zeros now.
    [[nodiscard]] Data ZeroBlock(std::size_t index);

    Leaf& _leaf; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    // The size of the file. The Leaf has it, for the main queue too.
    std::atomic<std::uintmax_t>& _size; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    const std::uint64_t _cacheId;
    // Set once GetCachePath was asked, i.e. a cache file may exist.
    mutable std::atomic<bool> _hasCacheFile { false };

    // Block index -> its data.
    std::unordered_map<size_t, std::shared_ptr<FileCache::Range>> _data;
    PiecesStatus _piecesStatus;
    std::unordered_map<size_t, std::vector<std::unique_ptr<IPendingJob>>> _pendingJobs;
    // Block index -> its pending jobs when it was dropped (TakeStaleFetch).
    std::unordered_map<size_t, std::size_t> _staleFetches;
    // Blocks on their way to the cache file -> their last ExtractBlock.
    std::unordered_map<size_t, std::uint64_t> _evicting;
    std::uint64_t _lastEviction = 0;
    DiskBlocks _disk;
    // Fetches on their way (SetInFlight), and what keeps the Leaf until then.
    int _fetches = 0;
    std::shared_ptr<Leaf> _fetchPin;
    // Block index -> writes sent to the server and not answered yet.
    std::unordered_map<size_t, int> _pendingWrites;
    struct Written {
        ByteRanges ranges;
        // The reads that waited for the block before the first of these writes
        // (TakeStaleFetch), if it was being fetched.
        std::size_t readsBefore = 0;
    } __attribute__((aligned(64)));
    static constexpr std::size_t MaxWrittenRanges = 64;
    // Blocks NotFound or InFlight that are in the cache file in part.
    std::unordered_map<std::size_t, Written> _written;
    ReadAhead _readAhead;
    // Ranges replaced by newer data while a reply still pointed into them. Out
    // of _data, so never read or evicted; their packets go back to the pool
    // (through AddData's return value or CacheIndex::GetFreeData) once the pins
    // are released.
    std::vector<std::shared_ptr<FileCache::Range>> _retiredRanges;

    // Removes `range` from the cache. Returns its packets, or nothing if it is
    // pinned: then it is retired until the pin is released.
    Data DropRange(std::shared_ptr<FileCache::Range> range);
};

} // namespace FastTransport::FileSystem
