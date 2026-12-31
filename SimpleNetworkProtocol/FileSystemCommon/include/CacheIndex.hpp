#pragma once

#include <array>
#include <atomic>
#include <bitset>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <sys/types.h>
#include <unordered_map>
#include <utility>

#include "BlockCache.hpp"
#include "FileCache/FileCache.hpp"
#include "IPacket.hpp"
#include "MultiList.hpp"
#include "PayloadParts.hpp"

namespace FastTransport::FileSystem {

class Leaf;
class NativeFile;

struct FreeData {
    std::uint64_t inode;
    off_t offset;
    size_t size; // bytes to write at `offset`; 0: the block is incomplete, only free `data`
    Containers::MultiList<std::unique_ptr<Protocol::IPacket>> data;
    // Keeps the Leaf alive until `data` is written to its cache file; null
    // when there is nothing to write.
    std::shared_ptr<Leaf> leaf;
    std::uint64_t eviction = 0; // BlockCache::FinishEviction
} __attribute__((aligned(128)));

// Which files have cached data, in memory (BlockCache) and in the cache files: counts
// it for all of them together, and finds what to evict when it is too much or not used
// any more.
//
// A file belongs to the shard of its inode, and so does its entry here: only that
// cacheTreeQueue touches them. Call with a Leaf on its shard, unless said otherwise.
class CacheIndex {
public:
    using Data = Containers::MultiList<std::unique_ptr<Protocol::IPacket>>;

    // `folder`: where the cache files are.
    explicit CacheIndex(std::filesystem::path&& folder);
    CacheIndex(const CacheIndex& that) = delete;
    CacheIndex(CacheIndex&& that) = delete;
    CacheIndex& operator=(const CacheIndex& that) = delete;
    CacheIndex& operator=(CacheIndex&& that) = delete;
    ~CacheIndex();

    static constexpr std::size_t ShardCount = 4;
    static std::size_t ShardForInode(std::uint64_t inode) noexcept
    {
        // An inode is an address: its low bits are the same for all files.
        constexpr std::uint64_t Mix = 0x9E3779B97F4A7C15ULL;
        constexpr unsigned HighBits = 32;
        return ((inode * Mix) >> HighBits) % ShardCount;
    }
    // Some inode of the shard, for a job that is about no file.
    static std::uint64_t InodeOfShard(std::size_t shardIdx) noexcept;

    // A block, or a part of one, asked of the server: [offset + skipped, offset + size)
    // of the file. The server gets only the ID, and the answer finds the file by it.
    struct Fetch { // NOLINT(altera-struct-pack-align): packing a weak_ptr would misalign it
        std::weak_ptr<Leaf> leaf;
        std::size_t size = 0;
        off_t offset = 0;
        off_t skipped = 0;
    };
    // The ID is never 0, and is not used again.
    [[nodiscard]] std::uint64_t AddFetch(Leaf& leaf, std::size_t size, off_t offset, off_t skipped);
    // The shard that has the fetch, for any number the server may send.
    static std::size_t ShardOfFetch(std::uint64_t fetchId) noexcept { return fetchId % ShardCount; }
    // On that shard. Nothing if there is no such fetch, or it was taken.
    [[nodiscard]] std::optional<Fetch> TakeFetch(std::uint64_t fetchId);

    // The calls of BlockCache that add packets or free some, with the packets
    // counted. They return those that are free: the caller gives them back to the
    // receive pool.
    Data AddData(Leaf& leaf, off_t offset, size_t size, Data&& data);
    // Also deletes the cache file.
    [[nodiscard]] Data InvalidateData(Leaf& leaf);
    // Leaf::Resize.
    [[nodiscard]] Data ResizeData(Leaf& leaf, std::uintmax_t size);
    [[nodiscard]] Data TruncateData(Leaf& leaf, std::uintmax_t size);
    [[nodiscard]] BlockCache::AppliedWrite ApplyWriteToCache(Leaf& leaf, off_t offset, const Protocol::PayloadParts& data);
    [[nodiscard]] Data FinishWrite(Leaf& leaf, off_t offset, std::size_t length, bool failed, std::uintmax_t size);
    [[nodiscard]] Data ReplaceRange(Leaf& leaf, off_t offset, std::size_t length, std::uintmax_t size);
    [[nodiscard]] Data DropBlock(Leaf& leaf, std::size_t blockIndex);

    // The file was read or written.
    void NoteDataUsed(Leaf& leaf, std::chrono::steady_clock::time_point now);
    // The block was written to the Leaf's cache file.
    void NoteBlockOnDisk(Leaf& leaf, std::size_t blockIndex);

    // On the shard `shardIdx`:
    // Takes a block of its least recently used file out of memory, or packets that
    // became free. No data: there is nothing it may free.
    FreeData GetFreeData(std::size_t shardIdx);
    // Frees one block of its least recently used file on disk. Returns false if
    // there is none it may free.
    bool FreeDiskBlock(std::size_t shardIdx);
    // Drops the data, in memory and on disk, of its files not used for
    // GetDataLifetime. Returns the packets for the receive pool.
    [[nodiscard]] Data DropUnused(std::size_t shardIdx, std::chrono::steady_clock::time_point now);

    // Any thread, from here on.
    // A Leaf is being destroyed with packets still cached: keeps them until
    // GetFreeData hands them back to the receive pool.
    void ReturnOrphanPackets(Data&& data);
    // The Leaf's cache file is gone, with this many blocks.
    void NoteCacheFileRemoved(std::size_t blocks) noexcept;

    // Bytes of file data in memory, and how many there may be. A packet counts with all it
    // can carry: the client's receive pool has room for that many bytes more
    // (ClientSettings::GetRecvPackets), and what is in the cache cannot be received into.
    static constexpr std::uint64_t DefaultMemory = 13'000'000;
    void SetMemoryLimit(std::uint64_t bytes) noexcept { _memoryLimit = bytes; }
    [[nodiscard]] int GetCachedPackets() const noexcept { return _cachedPackets; }
    [[nodiscard]] bool NeedsEviction() const;
    // Bytes the cache files may take; past that the least recently used blocks go.
    void SetDiskLimit(std::uint64_t bytes) noexcept { _diskLimit = bytes; }
    [[nodiscard]] std::uint64_t GetDiskUsage() const noexcept { return _diskUsage; }
    [[nodiscard]] bool NeedsDiskEviction() const noexcept { return _diskUsage > _diskLimit; }
    // The limits are for all shards together, but a shard frees only what is its
    // own (GetFreeData, FreeDiskBlock): the one that has the least recently used
    // file with data in memory, or on disk; nullopt if none but those in `skipped`
    // has any.
    enum class Store : std::uint8_t {
        Memory,
        Disk,
    };
    using Shards = std::bitset<ShardCount>;
    [[nodiscard]] std::optional<std::size_t> GetOldestShard(Store store, Shards skipped) const noexcept;

    // How long the data of a file is kept after its last use (DropUnused).
    void SetDataLifetime(std::chrono::steady_clock::duration lifetime) noexcept { _dataLifetime = lifetime; }
    [[nodiscard]] std::chrono::steady_clock::duration GetDataLifetime() const noexcept { return _dataLifetime; }

    // Blocks on their way from the server. Reading ahead stops at the limit:
    // their packets come out of the pools both sides created at start, and
    // other replies need some too.
    static constexpr int MaxFetches = 200;
    void SetMaxFetches(int fetches) noexcept { _maxFetches = fetches; }
    [[nodiscard]] int GetMaxFetches() const noexcept { return _maxFetches; }
    void NoteFetches(int change) noexcept { _fetches.fetch_add(change, std::memory_order_relaxed); }
    [[nodiscard]] int GetFetches() const noexcept { return _fetches.load(std::memory_order_relaxed); }

    [[nodiscard]] const std::filesystem::path& GetCacheFolder() const noexcept { return _folder; }
    // The file with its blocks, created if there is none; nullptr if it cannot be opened.
    [[nodiscard]] std::shared_ptr<NativeFile> OpenCacheFile(const BlockCache& blocks);
    // The open cache files.
    [[nodiscard]] FileCache::FileCache& GetFileCache();

private:
    // The weak_ptr tells a live Leaf from a dead one whose address (its inode)
    // may even have been reused: a dead Leaf must never be touched.
    struct CachedLeaf { // NOLINT(altera-struct-pack-align): packing a weak_ptr would misalign it
        std::weak_ptr<Leaf> leaf;
        std::chrono::steady_clock::time_point lastUse;
        int packets = 0;
        bool onDisk = false; // has blocks in its cache file
    };
    using CachedLeaves = std::unordered_map<std::uint64_t, CachedLeaf>;
    // Inodes, the least recently used first.
    using UseOrder = std::set<std::pair<std::chrono::steady_clock::time_point, std::uint64_t>>;
    struct Shard {
        CachedLeaves leaves;
        UseOrder inMemory; // those with packets
        UseOrder onDisk;
        std::unordered_map<std::uint64_t, Fetch> fetches;
        std::uint64_t lastFetch = 0;
    } __attribute__((aligned(128)));

    [[nodiscard]] Shard& ShardOf(const Leaf& leaf);
    // The entry of the Leaf, made if there is none.
    CachedLeaves::iterator GetCachedLeaf(Shard& shard, Leaf& leaf);
    // Change an entry together with the orders. An entry with neither packets
    // nor blocks on disk is erased.
    void SetCached(Shard& shard, CachedLeaves::iterator entry, int packets, bool onDisk);
    void ForgetCachedLeaf(Shard& shard, CachedLeaves::iterator entry) { SetCached(shard, entry, 0, false); }
    void UncountPackets(const Leaf& leaf, size_t packets);
    void DropCacheFile(Leaf& leaf);
    void PublishOldest(const Shard& shard) noexcept;
    Data TakeOrphanPackets();

    std::array<Shard, ShardCount> _shards;
    // When the first of Shard::inMemory and onDisk was used, for the other
    // shards; 0 if there is none.
    using OldestUse = std::array<std::atomic<std::chrono::steady_clock::rep>, ShardCount>;
    OldestUse _oldestInMemory {};
    OldestUse _oldestOnDisk {};
    std::atomic<int> _cachedPackets { 0 };
    // All packets carry the same: known since the first came.
    std::atomic<std::uint64_t> _packetCapacity { 0 };
    std::atomic<std::uint64_t> _memoryLimit { DefaultMemory };
    std::atomic<int> _maxFetches { MaxFetches };
    std::atomic<int> _fetches { 0 };
    std::atomic<std::uint64_t> _diskLimit { 10ULL * 1024 * 1024 * 1024 };
    std::atomic<std::uint64_t> _diskUsage { 0 };
    std::atomic<std::chrono::steady_clock::duration> _dataLifetime { std::chrono::minutes(30) };
    // Packets of Leaves that died with data in the cache (ReturnOrphanPackets).
    std::mutex _orphanMutex;
    Data _orphanPackets;
    std::filesystem::path _folder;
    FileCache::FileCache _fileCache;
};

} // namespace FastTransport::FileSystem
