#pragma once

#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <fuse3/fuse_lowlevel.h>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <sys/types.h>
#include <unordered_map>
#include <utility>
#include <vector>

#include "FileCache/BufferView.hpp"
#include "IDirectoryWatcher.hpp"
#include "IPacket.hpp"
#include "OwnChanges.hpp"
#include "RemoteFileHandleRegistry.hpp"
#include "UnsyncedChanges.hpp"

namespace FastTransport::FileSystem {

namespace FileCache {
    class FileCache;
} // namespace FileCache

class Leaf;

struct FreeData {
    std::uint64_t inode;
    off_t offset;
    size_t size; // bytes to write at `offset`; 0: the block is incomplete, only free `data`
    Containers::MultiList<std::unique_ptr<Protocol::IPacket>> data;
    // Keeps the Leaf alive until `data` is written to its cache file; null
    // when there is nothing to write.
    std::shared_ptr<Leaf> leaf;
} __attribute__((aligned(128)));

class File;

class FileTree { // NOLINT(clang-analyzer-optin.performance.Padding)
    using FilePtr = std::unique_ptr<File>;
    using LeafPtr = std::shared_ptr<Leaf>;
    using FileCachePtr = std::unique_ptr<FileCache::FileCache>;

public:
    using Data = Containers::MultiList<std::unique_ptr<Protocol::IPacket>>;

    explicit FileTree(std::filesystem::path&& name, std::filesystem::path&& cacheFolder);
    FileTree(const FileTree& that) = delete;
    FileTree(FileTree&& that) noexcept;
    FileTree& operator=(const FileTree& that) = delete;
    FileTree& operator=(FileTree&& that) noexcept;
    ~FileTree();

    Leaf& GetRoot();
    // Replace the root subtree (used by MergeIn after deserialising a remote
    // tree). Caller is responsible for ensuring the index is consistent: any
    // live Leaf* references and serverInodeIndex entries from the old root are
    // about to dangle, so this should only be called during initialisation.
    void SetRoot(std::shared_ptr<Leaf> root) noexcept;
    std::filesystem::path GetCacheFolder() const;

    static FileTree GetTestFileTree();

    void Scan();

    FileCache::BufferView GetData(std::uint64_t inode, off_t offset, size_t size) const;
    FileTree::Data AddData(std::uint64_t inode, off_t offset, size_t size, Data&& data);
    // Drops the Leaf's cached data (Leaf::InvalidateDataCache) and takes the
    // freed packets out of the eviction counts. Returns them: the caller gives
    // them back to the receive pool. Call on the inode's cacheTreeQueue shard.
    [[nodiscard]] FileTree::Data InvalidateData(std::uint64_t inode);
    // Same, for a file that was truncated or extended to `size` (Leaf::Resize).
    [[nodiscard]] FileTree::Data ResizeData(std::uint64_t inode, std::uintmax_t size);
    // Leaf::Truncate, same accounting.
    [[nodiscard]] FileTree::Data TruncateData(std::uint64_t inode, std::uintmax_t size);
    // Same, for the Leaf::ApplyWriteToCache, FinishWrite and DropBlocks of the
    // inode's Leaf.
    [[nodiscard]] FileTree::Data ApplyWriteToCache(std::uint64_t inode, off_t offset, std::span<const std::byte> data);
    [[nodiscard]] FileTree::Data FinishWrite(std::uint64_t inode, off_t offset, std::size_t length, bool failed, std::uintmax_t size);
    [[nodiscard]] FileTree::Data DropBlock(std::uint64_t inode, std::size_t blockIndex);
    // A Leaf is being destroyed with packets still cached: keeps them until
    // GetFreeData hands them back to the receive pool. Any thread.
    void ReturnOrphanPackets(Data&& data);

    // Eviction is sharded by inode to keep all mutations of a given Leaf on the
    // same cacheTreeQueue worker. Callers pass their own shard index (the one
    // they were dispatched on) and only entries belonging to that shard are
    // considered for eviction.
    FreeData GetFreeData(size_t shardIdx);
    bool NeedsEviction() const;

    static constexpr int MaxCachePackets = 10000;
    // In one go: the main queue has requests to serve.
    static constexpr std::size_t MaxDroppedLeaves = 10000;
    struct ServerForget {
        std::uint64_t serverInode;
        std::uint64_t nlookup;
    } __attribute__((aligned(16)));

    // Client. Any thread:
    // Bytes the cache files may take; past that the least recently used blocks go.
    void SetDiskLimit(std::uint64_t bytes) noexcept { _diskLimit = bytes; }
    [[nodiscard]] std::uint64_t GetDiskUsage() const noexcept { return _diskUsage; }
    [[nodiscard]] bool NeedsDiskEviction() const noexcept { return _diskUsage > _diskLimit; }
    // How long the data of a file is kept after its last use (DropUnused).
    void SetDataLifetime(std::chrono::steady_clock::duration lifetime) noexcept { _dataLifetime = lifetime; }
    [[nodiscard]] std::chrono::steady_clock::duration GetDataLifetime() const noexcept { return _dataLifetime; }
    // Packets of file data in memory.
    [[nodiscard]] int GetCachedPackets() const noexcept { return _grandTotalCachedPackets; }
    // How long the kernel may keep names and attributes, in seconds.
    [[nodiscard]] double GetKernelTimeout() const noexcept;

    // Main queue. Metadata lives as long as its data: a Leaf not used for
    // GetMetadataLifetime leaves the tree.
    // Client: the entry was asked for.
    void NoteUsed(Leaf& leaf, std::chrono::steady_clock::time_point now);
    // The Leaf left the tree: nobody drops it any more.
    void StopTracking(Leaf& leaf);
    // Client: drops the unused Leaves the kernel does not hold, at most
    // MaxDroppedLeaves, and returns the inodes of those it does: ask it to let them go
    // (FuseNotifier::Prune), its forgets make them droppable.
    [[nodiscard]] std::vector<std::uint64_t> DropUnusedLeaves(std::chrono::steady_clock::time_point now);
    // Client: Leaves in the tree. Any thread.
    [[nodiscard]] std::size_t GetTrackedLeaves() const noexcept { return _trackedLeaves; }
    // Client: the server's Leaf has given out `nlookup` lookups nobody holds
    // here any more.
    void QueueServerForget(std::uint64_t serverInode, std::uint64_t nlookup);
    // At most `limit`; the rest stays.
    [[nodiscard]] std::vector<ServerForget> TakeServerForgets(std::size_t limit);
    // Any thread: DropUnusedLeaves or TakeServerForgets left something.
    [[nodiscard]] bool HasMoreToDrop() const noexcept { return _moreToDrop; }
    [[nodiscard]] std::size_t ServerForgetCount() const noexcept { return _serverForgets.size(); }
    // Server: releases references of the client. Without any left the Leaf
    // leaves the tree, and then its parents. May destroy it.
    void ReleaseReferences(Leaf& leaf, std::uint64_t nlookup);
    // Server: the directory's listing is closed (Leaf::NoteListing).
    static void DropUnreferencedChildren(Leaf& directory);

    // On the inode's cacheTreeQueue shard:
    // The file was read or written.
    void NoteDataUsed(std::uint64_t inode, std::chrono::steady_clock::time_point now);
    // The block was written to the Leaf's cache file.
    void NoteBlockOnDisk(Leaf& leaf, std::size_t blockIndex);
    // The Leaf's cache file is gone, with this many blocks. Any thread.
    void NoteCacheFileRemoved(std::size_t blocks) noexcept;
    // Frees one block of the shard's least recently used file on disk.
    // Returns false if there is none it may free.
    bool FreeDiskBlock(std::size_t shardIdx);
    // Drops the data, in memory and on disk, of the shard's files not used for
    // GetDataLifetime. Returns the packets for the receive pool.
    [[nodiscard]] FileTree::Data DropUnused(std::size_t shardIdx, std::chrono::steady_clock::time_point now);

    static constexpr size_t ShardCount = 4;
    static size_t ShardForInode(std::uint64_t inode) noexcept
    {
        return std::hash<std::uint64_t> {}(inode) % ShardCount;
    }

    FileCache::FileCache& GetFileCache();

    // Per-FileTree registry that owns server-side RemoteFileHandles via
    // shared_ptr. Unused on the client side (client never opens server-side
    // file handles). Kept here rather than on the scheduler because file
    // handles are filesystem-level state — peers of the inode index.
    // Held through unique_ptr so that moving a FileTree carries the open
    // handles along (the registry itself is pinned: it owns a mutex).
    RemoteFileHandleRegistry& GetRemoteFileHandleRegistry() noexcept { return *_remoteFileHandleRegistry; }

    // Server only: see OwnChanges.
    OwnChanges& GetOwnChanges() noexcept { return *_ownChanges; }

    // Server: set before the first request.
    void SetDirectoryWatcher(std::shared_ptr<IDirectoryWatcher> watcher) noexcept { _directoryWatcher = std::move(watcher); }
    // The client is about to learn something about `leaf` or its entries: if
    // it is a directory, watches it until the client forgets it. Call before
    // reading what is sent, so no change falls in between. Returns whether
    // the watch is new.
    bool WatchDirectory(const Leaf& leaf);
    // The client has forgotten `leaf`.
    void UnwatchDirectory(const Leaf& leaf);

    // Returns nullptr if the inode is unknown OR if the corresponding Leaf has
    // already been destroyed (the index holds weak_ptrs, so a stale entry that
    // somehow outlived the Leaf surfaces cleanly as expired weak_ptr instead
    // of becoming a dangling raw pointer).
    std::shared_ptr<Leaf> FindLeafByServerInode(std::uint64_t serverInode);

    // Index maintenance hooks invoked by Leaf when the tree is mutated.
    // RegisterLeaf inserts the (serverInode, leaf) pair; UnregisterLeaf removes
    // by the inode the leaf currently reports. Callers must invoke them with
    // matching pre/post values when SetServerInode rekeys an entry.
    //
    // A Leaf with no server inode is keyed by its own address (see
    // Leaf::GetServerInode). On the client that address can equal the server
    // inode of another Leaf, because server inodes are addresses in the server
    // process. So a Leaf registered under its real server inode keeps the slot
    // against an address-keyed one, and UnregisterLeaf only removes the entry
    // if it belongs to `leaf`.
    void RegisterLeaf(std::uint64_t serverInode, const std::shared_ptr<Leaf>& leaf);
    void UnregisterLeaf(std::uint64_t serverInode, const Leaf& leaf);

    // Cancel all pending jobs across the entire file tree. Must be called after
    // stopping the scheduler (so no new jobs are being added) and before destroying
    // the filesystem session (so fuse_reply_err can still be called).
    void CancelAllPendingJobs();

    // Leaves with times set on the client only (Leaf::SetTimesLocally).
    // Main queue only, but HasPendingTimes may be asked from any thread.
    void AddPendingTimes(const std::shared_ptr<Leaf>& leaf);
    // Leaves still alive whose times were not sent yet; the list is empty after.
    std::vector<std::shared_ptr<Leaf>> TakePendingTimes();
    // How many leaves TakePendingTimes would return at most.
    [[nodiscard]] std::size_t PendingTimesCount() const noexcept { return _pendingTimes.size(); }
    [[nodiscard]] bool HasPendingTimes() const noexcept { return _hasPendingTimes.load(std::memory_order_relaxed); }

    // Client: what the application was told is done and the server has not
    // confirmed.
    [[nodiscard]] UnsyncedChanges& GetUnsyncedChanges() noexcept { return *_unsyncedChanges; }

    // Client: how long attributes and the names of a directory are trusted
    // without asking the server. Notifications drop them earlier, but one may
    // be lost. Set before the tree is used.
    void SetMetadataLifetime(std::chrono::steady_clock::duration lifetime) noexcept { _metadataLifetime = lifetime; }
    [[nodiscard]] std::chrono::steady_clock::duration GetMetadataLifetime() const noexcept { return _metadataLifetime; }

    // Client, main queue: what was true when a request was sent, for its
    // reply. Changes of files are numbered (NextChange); a reply to a request
    // sent before a file's last change must not be kept (Leaf::ChangedSince).
    struct SentRequest {
        // A request nobody noted is as good as sent just now.
        std::uint64_t changes = std::numeric_limits<std::uint64_t>::max();
        // setattr: the size it truncates the file to.
        std::optional<std::uintmax_t> truncate;
        // setattr: it changes the file's mtime.
        bool setsMtime = false;
        // open: Leaf::GetFailedWrites.
        std::uint64_t failedWrites = 0;
    } __attribute__((aligned(64)));
    std::uint64_t NextChange() noexcept { return ++_changes; }
    // Any file may have changed: no attributes, names or replies from before
    // now are trusted.
    void InvalidateMetadata() noexcept;
    [[nodiscard]] std::uint64_t GetAllChangedAt() const noexcept { return _allChangedAt; }
    [[nodiscard]] std::chrono::steady_clock::time_point GetMetadataInvalidatedAt() const noexcept { return _metadataInvalidatedAt; }
    void NoteRequestSent(fuse_req_t request);
    void NoteSetAttrSent(fuse_req_t request, std::optional<std::uintmax_t> truncate, bool setsMtime);
    void NoteOpenSent(fuse_req_t request, std::uint64_t failedWrites);
    // Called by every reply to a noted request, errors included.
    SentRequest TakeSentRequest(fuse_req_t request);

private:
    std::atomic<std::chrono::steady_clock::duration> _metadataLifetime { std::chrono::minutes(30) };
    std::atomic<std::chrono::steady_clock::duration> _dataLifetime { std::chrono::minutes(30) };
    std::atomic<std::uint64_t> _diskLimit { 10ULL * 1024 * 1024 * 1024 };
    std::atomic<std::uint64_t> _diskUsage { 0 };
    std::uint64_t _changes = 0;
    // The Leaves of the client's tree by last use, the oldest first.
    std::set<std::pair<std::chrono::steady_clock::time_point, Leaf*>> _leavesByUse;
    std::atomic<std::size_t> _trackedLeaves { 0 };
    std::vector<ServerForget> _serverForgets;
    std::uint64_t _allChangedAt = 0;
    std::chrono::steady_clock::time_point _metadataInvalidatedAt;
    std::unordered_map<fuse_req_t, SentRequest> _sentRequests;
    // Packets of Leaves that died with data in the cache (see
    // ReturnOrphanPackets). Before _root, so it outlives the Leaves that
    // ~FileTree destroys.
    struct OrphanPackets {
        std::mutex mutex;
        Data data;
    } __attribute__((aligned(128)));
    std::unique_ptr<OrphanPackets> _orphanPackets { std::make_unique<OrphanPackets>() };
    std::unique_ptr<OwnChanges> _ownChanges { std::make_unique<OwnChanges>() };
    // Before _root too: ~Leaf closes and deletes its cache file in this folder.
    std::filesystem::path _cacheFolder;
    FileCachePtr _fileCache;

    // _serverInodeIndex must outlive _root: when ~FileTree destroys _root,
    // the cascading Leaf destructors (RemoveChild paths) still need a live
    // index to update. All mutations and lookups go through _mainQueue
    // (single-threaded), so no locking is required — see CacheTreeJob
    // subclasses, which only operate on shard-affine per-Leaf state.
    // Holds weak_ptrs so a stale entry surfaces as expired-weak_ptr (clean
    // nullptr from FindLeafByServerInode) rather than a dangling raw pointer.
    std::unordered_map<std::uint64_t, std::weak_ptr<Leaf>> _serverInodeIndex;
    LeafPtr _root;

    // Per-shard cache index; each shard is owned exclusively by its
    // corresponding cacheTreeQueue worker, so no cross-shard locking is
    // required. _grandTotal is summed across shards for NeedsEviction().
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
    struct CacheShard {
        CachedLeaves leaves;
        UseOrder inMemory; // those with packets
        UseOrder onDisk;
    } __attribute__((aligned(128)));
    std::array<CacheShard, ShardCount> _cachePerShard;

    // The entry of the Leaf, made if there is none.
    CachedLeaves::iterator GetCachedLeaf(CacheShard& shard, Leaf& leaf);
    // Change an entry together with the orders. An entry with neither packets
    // nor blocks on disk is erased.
    void SetCached(CacheShard& shard, CachedLeaves::iterator entry, int packets, bool onDisk);
    void ForgetCachedLeaf(CacheShard& shard, CachedLeaves::iterator entry) { SetCached(shard, entry, 0, false); }
    void DropCacheFile(Leaf& leaf);

    Leaf& GetLeaf(std::uint64_t inode);
    void UncountCachedPackets(std::uint64_t inode, size_t packets);
    Data TakeOrphanPackets();
    std::atomic<int> _grandTotalCachedPackets { 0 };
    std::vector<std::weak_ptr<Leaf>> _pendingTimes;
    std::atomic<bool> _hasPendingTimes { false };
    std::atomic<bool> _moreToDrop { false };
    bool _moreUnusedLeaves = false;
    std::unique_ptr<UnsyncedChanges> _unsyncedChanges { std::make_unique<UnsyncedChanges>() };
    std::shared_ptr<IDirectoryWatcher> _directoryWatcher;
    std::unique_ptr<RemoteFileHandleRegistry> _remoteFileHandleRegistry { std::make_unique<RemoteFileHandleRegistry>() };

    void Scan(const std::filesystem::path& directoryPath, Leaf& root);
};

} // namespace FastTransport::FileSystem
