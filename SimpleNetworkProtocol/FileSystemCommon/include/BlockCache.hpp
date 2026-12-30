#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <sys/types.h>
#include <utility>
#include <vector>

#include "BlockFetches.hpp"
#include "BlockSize.hpp"
#include "ByteRanges.hpp"
#include "DiskBlocks.hpp"
#include "FileCache/BufferView.hpp"
#include "FileCache/CacheFile.hpp"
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
    // the server. The block holding the lower end remembers where its zeros
    // begin. Blocks in flight are only dropped, as their data may still arrive.
    [[nodiscard]] Data Truncate(std::uintmax_t size);
    // A write of `data` at `offset` is on its way to the server: the file grows
    // at once if it ends past the end. The bytes go from the packets of the
    // message to the cache file, after the rest of the block if that is in
    // memory, and the block's ranges that are good there are noted (IsOnDisk):
    // the client reads what it wrote without the server. Until FinishWrite, the
    // touched blocks count as being written.
    struct AppliedWrite {
        Data freePackets;
        // Has all the bytes, at `offset`; null if it has not. Until FinishWrite only
        // later writes change them there, so the journal needs no copy.
        std::shared_ptr<const FileCache::CacheFile> file;
    } __attribute__((aligned(64)));
    [[nodiscard]] AppliedWrite ApplyWriteToCache(off_t offset, const Protocol::PayloadParts& data);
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
    // The block is in the cache file in part: what the client wrote, or what reads
    // out of order needed (GetNeeded).
    [[nodiscard]] bool HasWrittenRanges(std::size_t blockIndex) const { return _written.contains(blockIndex); }
    // What to ask the server for, as [begin, end) in the file: the whole block, or
    // of one with written ranges what is from the first gap to the last. Empty if
    // nothing is missing.
    [[nodiscard]] std::pair<off_t, off_t> GetMissing(std::size_t blockIndex) const;
    // The same if nothing but a small read of [offset, offset + size), out of order,
    // needs the block: at least PartialReadSize from `offset` on, for the reads that
    // follow, but not a block for 4 KB. What of it is in the next block comes along
    // (KeepTail). All that is missing if a part of the block is here: more than one
    // place in it is read, and one more request gets the rest.
    [[nodiscard]] std::pair<off_t, off_t> GetNeeded(std::size_t blockIndex, off_t offset, std::size_t size) const;
    // The server's `size` bytes at `offset` for a part of a block; it was asked for
    // those up to `wanted`. It may have read them before a write reached it, so they
    // only fill the gaps between the written ranges. `data` stays the caller's. What
    // goes on into the next block is for KeepTail.
    enum class Merge : std::uint8_t {
        // All that was asked for is here.
        Done,
        // The server's file ends before the client's: returned with that end.
        EndsEarly,
        // The block was dropped, or the server had not got a write yet that comes after
        // the end it saw.
        FetchAgain,
    };
    [[nodiscard]] std::pair<Merge, off_t> MergeBlock(std::size_t blockIndex, off_t offset, std::size_t size, off_t wanted, Data& data);
    // The server sends whole packets, so that answer may end in the next block.
    // Keeps those bytes where nothing is known of the block. Not to be called
    // if it changed since (BlockFetches::Finished::nextChanged).
    void KeepTail(std::size_t blockIndex, off_t offset, std::size_t size, Data& data);
    // The file in the cache folder that holds this Leaf's cached blocks: one
    // per Leaf, with a name no other gets, so files with the same name in
    // different directories (or a file deleted and created again) never share
    // cached data. Another one after RemoveCacheFile.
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
    // The first block whose space may be freed: not one with a write the server has
    // not answered, whose bytes may be nowhere else.
    [[nodiscard]] std::optional<std::size_t> GetFirstFreeable() const;
    // Its space was freed: it is NotFound now.
    void RemoveDiskBlock(std::size_t index);
    // Gives up the cache file: it is deleted, unless the journal still needs it.
    // Its blocks are NotFound.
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
    // A larger read takes whole blocks (GetNeeded).
    static constexpr std::size_t MaxPartialRead = 32UL * 1024;
    static constexpr std::size_t PartialReadSize = 32UL * 1024;
    // More than what an answer has of the next block (KeepTail): less than a packet.
    static constexpr off_t MaxTail = 9000;

    // NotFound past the end. It changes only in here.
    [[nodiscard]] PieceStatus GetStatus(std::size_t index) const { return index < _piecesStatus.Size() ? _piecesStatus.GetStatus(index) : PieceStatus::NotFound; }
    // A Zero block is to be read from the cache file like the others: after StoreZeros.
    void ForgetZeros(std::size_t index);
    // Puts the bytes a truncate made zero into the cache file, those of
    // [offset, offset + size) in blocks that are neither Zero nor whole. To be called
    // before such a block is read.
    void StoreZeros(off_t offset, std::size_t size);

    // The block is about to be asked for. The Leaf stays alive until FinishFetch,
    // also when the file is deleted and forgotten meanwhile.
    // False if the block need not be asked for: it is here, was asked for, or is
    // on its way to the cache file. In the last two cases a pending job runs
    // when it has arrived.
    bool SetInFlight(size_t blockIndex);
    // The answer came, with or without data. The block is NotFound now and may be
    // asked for again, unless the data is added (AddData, MergeBlock).
    [[nodiscard]] BlockFetches::Finished FinishFetch(std::size_t blockIndex);
    void AddPendingJob(size_t blockIndex, std::unique_ptr<IPendingJob> job) { _fetches.AddRead(blockIndex, std::move(job)); }
    // Those that wait for the block to be stored in the cache file.
    // The first of them; nullptr: none.
    [[nodiscard]] const IPendingJob* GetPendingJob(size_t blockIndex) const { return _fetches.GetRead(blockIndex); }
    [[nodiscard]] BlockFetches::Reads TakePendingJobs(size_t blockIndex) { return _fetches.TakeReads(blockIndex); }
    // Drops all cached data. Returns the packets that are free now; the caller
    // must give them back to the receive pool, or the pool shrinks and the
    // client stops receiving. Ranges a reply still points into are retired
    // instead (see _retiredRanges).
    [[nodiscard]] Data InvalidateDataCache();
    // The reads that wait for a block get EIO.
    void CancelPendingJobs() { _fetches.CancelReads(); }
    // At shutdown: no answer will come (FinishFetch).
    void DropFetchPin() noexcept { _fetches.DropPin(); }

private:
    // Something was read or written there, besides the end of an answer for the block before.
    [[nodiscard]] bool HasMoreThanATail(std::size_t blockIndex) const;
    [[nodiscard]] std::shared_ptr<NativeFile> OpenCacheFile();
    // The file grows to `size` with a write at `offset`.
    [[nodiscard]] Data Extend(off_t offset, std::uintmax_t size);
    // The block is good only up to `end`, a place in the file. Moves it to the
    // cache file.
    [[nodiscard]] Data KeepOnDisk(std::size_t index, std::uintmax_t end);
    // Whether bytes that are not the client's own may go to the block in the cache
    // file. Not while it has some the server has not confirmed and the cache does
    // not know where any more: they would be overwritten with older ones.
    [[nodiscard]] bool MayStoreFetched(std::size_t index) const;
    // The cache does not know any more which bytes of these blocks are good.
    void ForgetPendingRanges(std::size_t first, std::size_t last);
    // Moves a block from memory to the cache file, whole or not.
    [[nodiscard]] Data MoveToDisk(std::size_t index);
    // The client's own bytes. False if they are not in the cache file.
    [[nodiscard]] bool WriteToDisk(std::size_t index, off_t offset, const Protocol::PayloadParts& data);
    // They are now. False if the block has to be dropped.
    [[nodiscard]] bool NoteWritten(std::size_t index, off_t offset, std::size_t size);
    // These bytes of the block are good in the cache file. False if there are too many
    // pieces to remember.
    [[nodiscard]] bool AddWritten(std::size_t index, off_t begin, off_t end);
    void DropWritten(std::size_t index);
    // The bytes of the block from `begin` on are zero, unless written since.
    void NoteZeros(std::size_t index, off_t begin);
    // Where the zeros of the block begin; its end if it has none.
    [[nodiscard]] off_t GetZerosFrom(std::size_t index) const;
    // The cache forgets bytes of the block, maybe the client's own: an answer
    // that is on its way for the block before may have older ones.
    void NoteForgotten(std::size_t index);
    // Truncate: the blocks first..last hold only zeros now.
    [[nodiscard]] Data ZeroBlocks(std::size_t first, std::size_t last);

    Leaf& _leaf; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    // The size of the file. The Leaf has it, for the main queue too.
    std::atomic<std::uintmax_t>& _size; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    // Set once GetCachePath was asked, i.e. a cache file may exist.
    mutable std::shared_ptr<const FileCache::CacheFile> _cacheFile;

    // The maps by block index are ordered: what drops a range of blocks goes over
    // the known ones in it, as the file may have trillions.
    // Block index -> its data.
    std::map<size_t, std::shared_ptr<FileCache::Range>> _data;
    PiecesStatus _piecesStatus;
    // Of the blocks InFlight.
    BlockFetches _fetches;
    // Blocks on their way to the cache file -> their last ExtractBlock.
    std::map<size_t, std::uint64_t> _evicting;
    std::uint64_t _lastEviction = 0;
    DiskBlocks _disk;
    // Block index -> writes sent to the server and not answered yet.
    struct PendingWrites {
        int count = 0;
        // The block was dropped since (MayStoreFetched).
        bool rangesForgotten = false;
    } __attribute__((aligned(8)));
    std::map<size_t, PendingWrites> _pendingWrites;
    struct Written {
        ByteRanges ranges;
        // The reads that waited for the block before the first of these writes
        // (BlockFetches::MarkStale), if it was being fetched.
        std::size_t readsBefore = 0;
        // From here on what is not in `ranges` is zero, since a truncate. The cache
        // file does not have these zeros (StoreZeros).
        off_t zerosFrom = std::numeric_limits<off_t>::max();
    } __attribute__((aligned(64)));
    static constexpr std::size_t MaxWrittenRanges = 64;
    // Blocks NotFound or InFlight that are in the cache file in part.
    std::map<std::size_t, Written> _written;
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
