#include "CacheIndex.hpp"

#include <algorithm>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <sys/types.h>
#include <utility>

#include "BlockCache.hpp"
#include "FileCache/FileCache.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "NativeFile.hpp"
#include "PayloadParts.hpp"

namespace FastTransport::FileSystem {

namespace {
    std::uint64_t InodeOf(const Leaf& leaf) noexcept
    {
        return reinterpret_cast<std::uint64_t>(&leaf); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    }
} // namespace

CacheIndex::CacheIndex(std::filesystem::path&& folder)
    : _folder(std::move(folder))
{
}

CacheIndex::~CacheIndex() = default;

CacheIndex::Shard& CacheIndex::ShardOf(const Leaf& leaf)
{
    return _shards.at(ShardForInode(InodeOf(leaf)));
}

std::uint64_t CacheIndex::AddFetch(Leaf& leaf, std::size_t size, off_t offset, off_t skipped)
{
    const auto shardIdx = ShardForInode(InodeOf(leaf));
    auto& shard = _shards.at(shardIdx);
    const std::uint64_t fetchId = (++shard.lastFetch * ShardCount) + shardIdx;
    shard.fetches.emplace(fetchId, Fetch { .leaf = leaf.weak_from_this(), .size = size, .offset = offset, .skipped = skipped });
    return fetchId;
}

std::optional<CacheIndex::Fetch> CacheIndex::TakeFetch(std::uint64_t fetchId)
{
    const auto node = _shards.at(ShardOfFetch(fetchId)).fetches.extract(fetchId);
    return node.empty() ? std::nullopt : std::optional(std::move(node.mapped()));
}

CacheIndex::Data CacheIndex::AddData(Leaf& leaf, off_t offset, size_t size, Data&& data)
{
    const int packetsNumber = static_cast<int>(data.size());
    if (packetsNumber != 0) {
        if (const std::uint64_t capacity = data.front()->GetCapacity(); capacity != _packetCapacity.load(std::memory_order_relaxed)) {
            _packetCapacity.store(capacity, std::memory_order_relaxed);
        }
    }
    auto freePackets = leaf.Blocks().AddData(offset, size, std::move(data));
    const int added = packetsNumber - static_cast<int>(freePackets.size());
    auto& shard = ShardOf(leaf);
    const auto entry = GetCachedLeaf(shard, leaf);
    SetCached(shard, entry, entry->second.packets + added, entry->second.onDisk);
    _cachedPackets.fetch_add(added, std::memory_order_relaxed);

    return freePackets;
}

void CacheIndex::UncountPackets(const Leaf& leaf, size_t packets)
{
    if (packets == 0) {
        return;
    }
    auto& shard = ShardOf(leaf);
    const auto entry = shard.leaves.find(InodeOf(leaf));
    assert(entry != shard.leaves.end());
    if (entry == shard.leaves.end()) {
        return;
    }
    assert(std::cmp_greater_equal(entry->second.packets, packets));
    SetCached(shard, entry, entry->second.packets - static_cast<int>(packets), entry->second.onDisk);
    _cachedPackets.fetch_sub(static_cast<int>(packets), std::memory_order_relaxed);
}

void CacheIndex::ReturnOrphanPackets(Data&& data)
{
    if (data.empty()) {
        return;
    }
    const std::scoped_lock lock(_orphanMutex);
    _orphanPackets.splice(std::move(data));
}

CacheIndex::Data CacheIndex::TakeOrphanPackets()
{
    Data data;
    const std::scoped_lock lock(_orphanMutex);
    data.swap(_orphanPackets);
    return data;
}

CacheIndex::Data CacheIndex::InvalidateData(Leaf& leaf)
{
    if (leaf.FindBlocks() == nullptr) {
        return {};
    }
    auto freePackets = leaf.Blocks().InvalidateDataCache();
    UncountPackets(leaf, freePackets.size());
    DropCacheFile(leaf);
    return freePackets;
}

CacheIndex::Data CacheIndex::ResizeData(Leaf& leaf, std::uintmax_t size)
{
    auto freePackets = leaf.Resize(size);
    UncountPackets(leaf, freePackets.size());
    return freePackets;
}

CacheIndex::Data CacheIndex::TruncateData(Leaf& leaf, std::uintmax_t size)
{
    auto freePackets = leaf.Blocks().Truncate(size);
    UncountPackets(leaf, freePackets.size());
    return freePackets;
}

BlockCache::AppliedWrite CacheIndex::ApplyWriteToCache(Leaf& leaf, off_t offset, const Protocol::PayloadParts& data)
{
    NoteDataUsed(leaf, std::chrono::steady_clock::now());
    auto applied = leaf.Blocks().ApplyWriteToCache(offset, data);
    UncountPackets(leaf, applied.freePackets.size());
    return applied;
}

CacheIndex::Data CacheIndex::FinishWrite(Leaf& leaf, off_t offset, std::size_t length, bool failed, std::uintmax_t size)
{
    auto freePackets = leaf.Blocks().FinishWrite(offset, length, failed, size);
    UncountPackets(leaf, freePackets.size());
    return freePackets;
}

CacheIndex::Data CacheIndex::ReplaceRange(Leaf& leaf, off_t offset, std::size_t length, std::uintmax_t size)
{
    auto freePackets = leaf.ReplaceRange(offset, length, size);
    UncountPackets(leaf, freePackets.size());
    return freePackets;
}

CacheIndex::Data CacheIndex::DropBlock(Leaf& leaf, std::size_t blockIndex)
{
    auto* blocks = leaf.FindBlocks();
    if (blocks == nullptr) {
        return {};
    }
    auto freePackets = blocks->DropBlocks(blockIndex, blockIndex);
    UncountPackets(leaf, freePackets.size());
    return freePackets;
}

FreeData CacheIndex::GetFreeData(size_t shardIdx)
{
    // Packets of Leaves that died while cached: their counts are dropped
    // below, when their entries are found expired.
    auto orphans = TakeOrphanPackets();
    if (!orphans.empty()) {
        return { .inode = 0, .offset = 0, .size = 0, .data = std::move(orphans), .leaf = nullptr };
    }

    auto& shard = _shards.at(shardIdx);
    for (auto oldest = shard.inMemory.begin(); oldest != shard.inMemory.end();) {
        const std::uint64_t inode = oldest->second;
        // Before the entry changes: that may erase `oldest`.
        ++oldest;
        const auto entry = shard.leaves.find(inode);
        const std::shared_ptr<Leaf> leaf = entry->second.leaf.lock();
        if (leaf == nullptr) {
            // The Leaf is gone; ~Leaf returned its packets as orphans.
            _cachedPackets.fetch_sub(entry->second.packets, std::memory_order_relaxed);
            ForgetCachedLeaf(shard, entry);
            continue;
        }

        auto& blocks = leaf->Blocks();
        // Retired ranges are out of every block, so ExtractBlock never reaches
        // them: hand their packets back here, or a Leaf that is not written to
        // again keeps them counted forever and stalls this shard's eviction.
        auto retired = blocks.TakeReleasedRetiredPackets();
        if (!retired.empty()) {
            UncountPackets(*leaf, retired.size());
            return { .inode = inode, .offset = 0, .size = 0, .data = std::move(retired), .leaf = nullptr };
        }

        const size_t blockIndex = blocks.GetFirstBlockIndex();
        if (blockIndex == SIZE_MAX) {
            // Every block is being read, or only pinned retired ranges are
            // left: nothing to free yet.
            continue;
        }
        auto [offset, size, data, eviction] = blocks.ExtractBlock(blockIndex);
        UncountPackets(*leaf, data.size());

        // Block status is all-or-nothing, so only a whole block can go to disk. A
        // shorter one is just dropped (size 0) and will be fetched again when read.
        const size_t blockStart = blockIndex * static_cast<size_t>(Leaf::BlockSize);
        const size_t blockSize = static_cast<size_t>(std::min(Leaf::BlockSize, static_cast<ssize_t>(leaf->GetSize()) - static_cast<ssize_t>(blockStart)));
        const bool complete = size >= blockSize;
        if (!complete) {
            (void)blocks.FinishEviction(blockIndex, eviction); // not written to disk
        }
        return { .inode = inode, .offset = offset, .size = complete ? blockSize : 0, .data = std::move(data), .leaf = complete ? leaf : nullptr, .eviction = eviction };
    }
    return {};
}

bool CacheIndex::NeedsEviction() const
{
    const auto packets = static_cast<std::uint64_t>(std::max(_cachedPackets.load(std::memory_order_relaxed), 0));
    return packets * _packetCapacity.load(std::memory_order_relaxed) > _memoryLimit.load(std::memory_order_relaxed);
}

std::shared_ptr<NativeFile> CacheIndex::OpenCacheFile(const BlockCache& blocks)
{
    return _fileCache.GetFile(_folder / blocks.GetCachePath());
}

FileCache::FileCache& CacheIndex::GetFileCache()
{
    return _fileCache;
}

CacheIndex::CachedLeaves::iterator CacheIndex::GetCachedLeaf(Shard& shard, Leaf& leaf)
{
    const auto inode = InodeOf(leaf);
    auto entry = shard.leaves.find(inode);
    if (entry != shard.leaves.end() && entry->second.leaf.lock().get() != &leaf) {
        // Left by a dead Leaf at the same address: its packets went to the
        // orphans, so stop counting them.
        _cachedPackets.fetch_sub(entry->second.packets, std::memory_order_relaxed);
        ForgetCachedLeaf(shard, entry);
        entry = shard.leaves.end();
    }
    if (entry == shard.leaves.end()) {
        if (leaf.GetLastDataUse() == std::chrono::steady_clock::time_point {}) {
            leaf.SetLastDataUse(std::chrono::steady_clock::now());
        }
        entry = shard.leaves.emplace(inode, CachedLeaf { .leaf = leaf.shared_from_this(), .lastUse = leaf.GetLastDataUse() }).first;
    }
    return entry;
}

void CacheIndex::SetCached(Shard& shard, CachedLeaves::iterator entry, int packets, bool onDisk)
{
    auto& cached = entry->second;
    const auto place = [&](UseOrder& order, bool was, bool now) {
        if (was && !now) {
            order.erase({ cached.lastUse, entry->first });
        } else if (!was && now) {
            order.emplace(cached.lastUse, entry->first);
        }
    };
    place(shard.inMemory, cached.packets > 0, packets > 0);
    place(shard.onDisk, cached.onDisk, onDisk);
    cached.packets = packets;
    cached.onDisk = onDisk;
    PublishOldest(shard);
    if (packets <= 0 && !onDisk) {
        shard.leaves.erase(entry);
    }
}

void CacheIndex::NoteDataUsed(Leaf& leaf, std::chrono::steady_clock::time_point now)
{
    leaf.SetLastDataUse(now);
    const auto inode = InodeOf(leaf);
    auto& shard = ShardOf(leaf);
    const auto entry = shard.leaves.find(inode);
    if (entry == shard.leaves.end() || entry->second.leaf.lock().get() != &leaf) {
        return;
    }
    auto& cached = entry->second;
    for (auto* order : { &shard.inMemory, &shard.onDisk }) {
        if (auto node = order->extract({ cached.lastUse, inode }); !node.empty()) {
            node.value().first = now;
            order->insert(std::move(node));
        }
    }
    cached.lastUse = now;
    PublishOldest(shard);
}

void CacheIndex::PublishOldest(const Shard& shard) noexcept
{
    const auto index = static_cast<std::size_t>(&shard - _shards.data());
    const auto oldest = [](const UseOrder& order) { return order.empty() ? 0 : order.begin()->first.time_since_epoch().count(); };
    _oldestInMemory.at(index).store(oldest(shard.inMemory), std::memory_order_relaxed);
    _oldestOnDisk.at(index).store(oldest(shard.onDisk), std::memory_order_relaxed);
}

std::optional<std::size_t> CacheIndex::GetOldestShard(Store store, Shards skipped) const noexcept
{
    const auto& uses = store == Store::Memory ? _oldestInMemory : _oldestOnDisk;
    std::optional<std::size_t> oldest;
    std::chrono::steady_clock::rep oldestUse = 0;
    for (std::size_t index = 0; index < ShardCount; ++index) {
        const auto use = uses.at(index).load(std::memory_order_relaxed);
        if (use != 0 && !skipped.test(index) && (!oldest || use < oldestUse)) {
            oldest = index;
            oldestUse = use;
        }
    }
    return oldest;
}

std::uint64_t CacheIndex::InodeOfShard(std::size_t shardIdx) noexcept
{
    std::uint64_t inode = 0;
    while (ShardForInode(inode) != shardIdx) {
        ++inode;
    }
    return inode;
}

void CacheIndex::NoteBlockOnDisk(Leaf& leaf, std::size_t blockIndex)
{
    if (leaf.Blocks().AddDiskBlock(blockIndex)) {
        _diskUsage.fetch_add(static_cast<std::uint64_t>(Leaf::BlockSize), std::memory_order_relaxed);
    }
    auto& shard = ShardOf(leaf);
    const auto entry = GetCachedLeaf(shard, leaf);
    SetCached(shard, entry, entry->second.packets, true);
}

void CacheIndex::NoteCacheFileRemoved(std::size_t blocks) noexcept
{
    _diskUsage.fetch_sub(blocks * static_cast<std::uint64_t>(Leaf::BlockSize), std::memory_order_relaxed);
}

void CacheIndex::DropCacheFile(Leaf& leaf)
{
    leaf.Blocks().RemoveCacheFile();
    auto& shard = ShardOf(leaf);
    const auto entry = shard.leaves.find(InodeOf(leaf));
    if (entry != shard.leaves.end() && entry->second.leaf.lock().get() == &leaf) {
        SetCached(shard, entry, entry->second.packets, false);
    }
}

bool CacheIndex::FreeDiskBlock(std::size_t shardIdx)
{
    auto& shard = _shards.at(shardIdx);
    for (auto oldest = shard.onDisk.begin(); oldest != shard.onDisk.end();) {
        const auto entry = shard.leaves.find(oldest->second);
        ++oldest;
        const std::shared_ptr<Leaf> leaf = entry->second.leaf.lock();
        if (leaf == nullptr) {
            // ~Leaf deleted the file. The entry stays while packets are counted.
            SetCached(shard, entry, entry->second.packets, false);
            continue;
        }
        auto& blocks = leaf->Blocks();
        const auto block = blocks.GetFirstFreeable();
        if (!block) {
            continue; // every block is being read or written
        }
        const auto file = OpenCacheFile(blocks);
        if (blocks.GetDiskBlocks().Count() > 1 && file != nullptr) {
            const auto [offset, size] = blocks.GetDiskBlocks().GetHole(*block);
            if (file->PunchHole(offset, size)) {
                blocks.RemoveDiskBlock(*block);
                NoteCacheFileRemoved(1);
                return true;
            }
            LOGGER() << "[CacheIndex] " << "cannot free a part of a cache file, errno=" << errno << ", deleting it";
        }
        // The last block, or holes are not supported here: the whole file. A
        // reply that still reads it has it open.
        blocks.RemoveCacheFile();
        SetCached(shard, entry, entry->second.packets, false);
        return true;
    }
    return false;
}

CacheIndex::Data CacheIndex::DropUnused(std::size_t shardIdx, std::chrono::steady_clock::time_point now)
{
    auto& shard = _shards.at(shardIdx);
    const auto usedBefore = now - GetDataLifetime();
    std::set<std::uint64_t> unused;
    for (const auto* order : { &shard.inMemory, &shard.onDisk }) {
        for (const auto& [lastUse, inode] : *order) {
            if (lastUse > usedBefore) {
                break;
            }
            unused.insert(inode);
        }
    }
    Data freePackets;
    for (const auto inode : unused) {
        const auto entry = shard.leaves.find(inode);
        // Held to the end: the main queue may drop the Leaf meanwhile.
        const std::shared_ptr<Leaf> leaf = entry->second.leaf.lock();
        if (leaf == nullptr) {
            // ~Leaf returned the packets as orphans (GetFreeData).
            _cachedPackets.fetch_sub(entry->second.packets, std::memory_order_relaxed);
            ForgetCachedLeaf(shard, entry);
            continue;
        }
        freePackets.splice(InvalidateData(*leaf));
    }
    freePackets.splice(TakeOrphanPackets());
    return freePackets;
}

} // namespace FastTransport::FileSystem
