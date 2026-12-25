#pragma once

#include <array>
#include <atomic>
#include <bitset>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <fuse3/fuse_lowlevel.h>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <sys/types.h>
#include <unordered_map>
#include <utility>
#include <vector>

#include "FileCache/BufferView.hpp"
#include "FileHandle.hpp"
#include "IDirectoryWatcher.hpp"
#include "IPacket.hpp"
#include "OwnChanges.hpp"
#include "PayloadParts.hpp"
#include "RemoteFileHandleRegistry.hpp"
#include "RequestOrder.hpp"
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
    std::uint64_t eviction = 0; // BlockCache::FinishEviction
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
    // Drops the Leaf's cached data (BlockCache::InvalidateDataCache) and takes the
    // freed packets out of the eviction counts. Returns them: the caller gives
    // them back to the receive pool. Call on the inode's cacheTreeQueue shard.
    [[nodiscard]] FileTree::Data InvalidateData(std::uint64_t inode);
    // Same, for a file that was truncated or extended to `size` (Leaf::Resize).
    [[nodiscard]] FileTree::Data ResizeData(std::uint64_t inode, std::uintmax_t size);
    // BlockCache::Truncate, same accounting.
    [[nodiscard]] FileTree::Data TruncateData(std::uint64_t inode, std::uintmax_t size);
    // Same, for the BlockCache::ApplyWriteToCache, FinishWrite, ReplaceRange and DropBlocks of the
    // inode's Leaf.
    [[nodiscard]] FileTree::Data ApplyWriteToCache(std::uint64_t inode, off_t offset, const Protocol::PayloadParts& data);
    [[nodiscard]] FileTree::Data FinishWrite(std::uint64_t inode, off_t offset, std::size_t length, bool failed, std::uintmax_t size);
    [[nodiscard]] FileTree::Data ReplaceRange(std::uint64_t inode, off_t offset, std::size_t length, std::uintmax_t size);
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
    // Blocks on their way from the server. Reading ahead stops at the limit:
    // their packets come out of the pools both sides created at start, and
    // other replies need some too. Any thread.
    static constexpr int MaxFetches = 200;
    void NoteFetches(int change) noexcept { _fetches.fetch_add(change, std::memory_order_relaxed); }
    [[nodiscard]] int GetFetches() const noexcept { return _fetches.load(std::memory_order_relaxed); }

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
        // An inode is an address: its low bits are the same for all files.
        constexpr std::uint64_t Mix = 0x9E3779B97F4A7C15ULL;
        constexpr unsigned HighBits = 32;
        return ((inode * Mix) >> HighBits) % ShardCount;
    }
    // Some inode of the shard, for a job that is about no file.
    static std::uint64_t InodeOfShard(std::size_t shardIdx) noexcept;

    // The limits are for all shards together, but a shard frees only what is its
    // own (GetFreeData, FreeDiskBlock). Any thread: the shard that has the least
    // recently used file with data in memory, or on disk; nullopt if none but
    // those in `skipped` has any.
    enum class Store : std::uint8_t {
        Memory,
        Disk,
    };
    using Shards = std::bitset<ShardCount>;
    [[nodiscard]] std::optional<std::size_t> GetOldestShard(Store store, Shards skipped) const noexcept;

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

    // Main queue: a Leaf that left the tree while the other side still holds it
    // (Leaf::_selfPin). ~FileTree does not reach it from the root, so it is
    // kept here until its last ReleaseRef.
    void NoteDetached(const std::shared_ptr<const Leaf>& leaf);
    void ForgetDetached(const Leaf& leaf);

    // Client, main queue: the handles the kernel holds (fuse_file_info::fh).
    // The tree owns them: the answer to a release, which deletes one, may
    // never come.
    [[nodiscard]] FileHandle* NewFileHandle(RemoteFileId remoteFile, std::uint64_t failedWritesSeen);
    void DeleteFileHandle(const FileHandle* handle);

    // Cancel all pending jobs across the entire file tree. Must be called after
    // stopping the scheduler (so no new jobs are being added) and before destroying
    // the filesystem session (so fuse_reply_err can still be called).
    void CancelAllPendingJobs();

    // Leaves with times set on the client only (ClientMetadata::SetTimesLocally).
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
    [[nodiscard]] const UnsyncedChanges& GetUnsyncedChanges() const noexcept { return *_unsyncedChanges; }

    // Client, main queue.
    [[nodiscard]] RequestOrder& GetRequestOrder() noexcept { return _requestOrder; }

    // Client, main queue: the ID of a file it opens without waiting for the
    // server (RequestOpenJob).
    [[nodiscard]] RemoteFileId NewClientFileId() noexcept { return static_cast<RemoteFileId>(ClientFileIdBit | ++_lastClientFile); } // NOLINT(clang-analyzer-optin.core.EnumCastOutOfRange)

    // Client: how long attributes and the names of a directory are trusted
    // without asking the server. Notifications drop them earlier, but one may
    // be lost. Set before the tree is used.
    // Client: how long the server may be silent before fsync gives up.
    void SetServerTimeout(std::chrono::steady_clock::duration timeout) noexcept { _serverTimeout = timeout; }
    [[nodiscard]] std::chrono::steady_clock::duration GetServerTimeout() const noexcept { return _serverTimeout; }

    void SetMetadataLifetime(std::chrono::steady_clock::duration lifetime) noexcept { _metadataLifetime = lifetime; }
    [[nodiscard]] std::chrono::steady_clock::duration GetMetadataLifetime() const noexcept { return _metadataLifetime; }

    // Client, main queue: what was true when a request was sent, for its
    // reply. Changes of files are numbered (NextChange); a reply to a request
    // sent before a file's last change must not be kept (ClientMetadata::ChangedSince).
    static constexpr std::uint64_t NotOvertaking = std::numeric_limits<std::uint64_t>::max();
    struct SentRequest {
        // A request nobody noted is as good as sent just now.
        std::uint64_t changes = std::numeric_limits<std::uint64_t>::max();
        // setattr: the size it truncates the file to.
        std::optional<std::uintmax_t> truncate;
        // setattr: it changes the file's mtime.
        bool setsMtime = false;
        // open: ClientMetadata::GetFailedWrites.
        std::uint64_t failedWrites = 0;
        // readdirplus: where the page begins.
        off_t offset = -1;
        // open, opendir.
        std::uint64_t serverInode = 0;
        // Set if it went ahead of other requests: only those up to this one
        // were done by then (RequestOrder).
        std::uint64_t done = NotOvertaking;
    } __attribute__((aligned(64)));
    std::uint64_t NextChange() noexcept { return ++_changes; }
    // Any file may have changed: no attributes, names or replies from before
    // now are trusted.
    void InvalidateMetadata() noexcept;
    [[nodiscard]] std::uint64_t GetAllChangedAt() const noexcept { return _allChangedAt; }
    [[nodiscard]] std::chrono::steady_clock::time_point GetMetadataInvalidatedAt() const noexcept { return _metadataInvalidatedAt; }
    void NoteRequestSent(fuse_req_t request);
    // After NoteRequestSent.
    void NoteOvertakes(fuse_req_t request) { _sentRequests[request].done = _requestOrder.GetDone(); }
    void NoteListingSent(fuse_req_t request, off_t offset) { _sentRequests[request].offset = offset; }

    // Client, main queue: the files and directories it holds open, by the ID the
    // server knows them by. A server started anew opens them again.
    struct OpenFile {
        std::uint64_t serverInode;
        int flags;
        bool directory;
        // The request that opens it, if nobody waited for the answer; or 0.
        std::uint64_t request = 0;
    } __attribute__((aligned(32)));
    void NoteFileOpened(RemoteFileId remoteFile, OpenFile file) { _openFiles.insert_or_assign(remoteFile, file); }
    void NoteFileReleased(RemoteFileId remoteFile) { _openFiles.erase(remoteFile); }
    [[nodiscard]] const std::unordered_map<RemoteFileId, OpenFile>& GetOpenFiles() const noexcept { return _openFiles; }
    // Client, main queue: the server told its boot ID. Returns whether its system
    // was started anew since the last time.
    bool NoteServerBoot(std::string&& boot);
    // Client, main queue: whose files the server makes. Unknown until it answers
    // the client's hello; then the client can make files itself.
    struct ServerIdentity {
        uid_t uid;
        gid_t gid;
        mode_t rootMode;
        // Of the root: 1 if the file system does not count subdirectories (btrfs).
        std::uint64_t rootLinks;
        // Tells the exported directory from others. 0: the server does not know
        // the earlier client it was asked about.
        std::uint64_t share;
    } __attribute__((aligned(32)));
    void SetServerIdentity(const ServerIdentity& identity) noexcept { _serverIdentity = identity; }
    [[nodiscard]] const std::optional<ServerIdentity>& GetServerIdentity() const noexcept { return _serverIdentity; }
    // Client, main queue: the server inode of a file it creates without waiting
    // for the server. Apart from the server's (IssueServerInode) and from
    // those of another run of the client.
    [[nodiscard]] std::uint64_t NewClientInode() noexcept { return _nextClientInode++; }
    // Client, main queue: the server calls the new file by another ID, because
    // it knew it already.
    void ReplaceServerInode(Leaf& leaf, std::uint64_t serverInode);
    // Client, main queue: a change of the entry `name` of the directory is on
    // its way to the server. What the server tells of the name until then is older.
    void NoteNameChanging(const Leaf& directory, const std::string& name) { ++_changingNames[{ &directory, name }]; }
    void NoteNameChanged(const Leaf& directory, const std::string& name);
    [[nodiscard]] bool IsNameChanging(const Leaf& directory, const std::string& name) const { return _changingNames.contains({ &directory, name }); }
    // Client, main queue: a server started anew has no lookups to forget.
    void DropServerForgets();

    // Server, main queue: the ID the client knows the Leaf by. Never used
    // again, also not by the next run of the server.
    std::uint64_t IssueServerInode(Leaf& leaf);
    // Server, main queue: what `status` says is at `name`, as lstat did just now.
    // Another name of a file the tree knows gets its Leaf. `replace`: whatever the
    // tree has there is gone.
    Leaf& BindEntry(Leaf& parent, const std::string& name, const struct stat& status, std::filesystem::file_type type, bool replace);
    // Server, main queue: so that BindEntry finds the Leaf.
    void NoteFileId(Leaf& leaf, const struct stat& status);
    void ForgetFileId(Leaf& leaf);
    // Server, main queue: takes over the ID the client had from the last run.
    void ReclaimServerInode(Leaf& leaf, std::uint64_t serverInode);
    // Server, main queue: the client calls the Leaf by another ID too.
    void AddServerInodeAlias(Leaf& leaf, std::uint64_t serverInode);
    // Server, main queue: the Leaf with this ID, also when its file is unlinked
    // and the client still refers to it.
    [[nodiscard]] std::shared_ptr<Leaf> FindIssuedLeaf(std::uint64_t serverInode) const;
    // Server, main queue: stands for a file whose ID nobody knows, such as one
    // unlinked before the server was started anew. Its path does not exist.
    Leaf& GetStaleLeaf();
    // The parent of the Leaves that outlived theirs. Not nullptr, which only the
    // root has. Nothing can be opened or created by its path.
    [[nodiscard]] Leaf* GetGoneDirectory() const noexcept { return _goneDirectory.get(); }
    // Server, main queue: another client begins. Closes the files and forgets
    // the Leaves of the last one.
    void ForgetClient();
    void NoteSetAttrSent(fuse_req_t request, std::optional<std::uintmax_t> truncate, bool setsMtime);
    void NoteOpenSent(fuse_req_t request, std::uint64_t failedWrites, std::uint64_t serverInode);
    // Called by every reply to a noted request, errors included.
    SentRequest TakeSentRequest(fuse_req_t request);

private:
    std::atomic<std::chrono::steady_clock::duration> _metadataLifetime { std::chrono::minutes(30) };
    std::atomic<std::chrono::steady_clock::duration> _serverTimeout { std::chrono::seconds(30) };
    std::atomic<std::chrono::steady_clock::duration> _dataLifetime { std::chrono::minutes(30) };
    std::atomic<std::uint64_t> _diskLimit { 10ULL * 1024 * 1024 * 1024 };
    std::atomic<std::uint64_t> _diskUsage { 0 };
    std::uint64_t _changes = 0;
    std::uint64_t _lastClientFile = 0;
    // The Leaves of the client's tree by last use, the oldest first.
    std::set<std::pair<std::chrono::steady_clock::time_point, Leaf*>> _leavesByUse;
    std::atomic<std::size_t> _trackedLeaves { 0 };
    std::vector<ServerForget> _serverForgets;
    std::uint64_t _allChangedAt = 0;
    std::atomic<std::chrono::steady_clock::time_point> _metadataInvalidatedAt;
    std::unordered_map<fuse_req_t, SentRequest> _sentRequests;
    std::unordered_map<RemoteFileId, OpenFile> _openFiles;
    std::string _serverBoot;
    std::optional<ServerIdentity> _serverIdentity;
    std::uint64_t _nextClientInode = FirstClientInode();
    static std::uint64_t FirstClientInode();
    std::map<std::pair<const Leaf*, std::string>, int> _changingNames;
    std::uint64_t _nextServerInode = 0;
    // Server: _serverInodeIndex loses a Leaf when its file is unlinked.
    std::unordered_map<std::uint64_t, std::weak_ptr<Leaf>> _issuedLeaves;
    std::size_t _issuedLeavesToSweep = MinIssuedLeavesToSweep;
    static constexpr std::size_t MinIssuedLeavesToSweep = 1000;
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
    // Server: the files in the tree by device and inode (NoteFileId). Before
    // _root for the same reason.
    std::map<std::pair<dev_t, ino_t>, std::weak_ptr<Leaf>> _files;
    // The Leaf in the tree that still is this file.
    [[nodiscard]] std::shared_ptr<Leaf> FindFile(const std::pair<dev_t, ino_t>& fileId, std::filesystem::file_type type) const;
    LeafPtr _goneDirectory; // before the Leaves: they get it as they go
    LeafPtr _root;
    LeafPtr _staleLeaf;
    std::unordered_map<const Leaf*, LeafPtr> _detachedLeaves;
    std::unordered_map<const FileHandle*, std::unique_ptr<FileHandle>> _fileHandles;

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
    // When the first of CacheShard::inMemory and onDisk was used, for the other
    // shards; 0 if there is none.
    using OldestUse = std::array<std::atomic<std::chrono::steady_clock::rep>, ShardCount>;
    OldestUse _oldestInMemory {};
    OldestUse _oldestOnDisk {};
    void PublishOldest(const CacheShard& shard) noexcept;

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
    std::atomic<int> _fetches { 0 };
    std::vector<std::weak_ptr<Leaf>> _pendingTimes;
    std::atomic<bool> _hasPendingTimes { false };
    std::atomic<bool> _moreToDrop { false };
    bool _moreUnusedLeaves = false;
    RequestOrder _requestOrder;
    std::unique_ptr<UnsyncedChanges> _unsyncedChanges { std::make_unique<UnsyncedChanges>() };
    std::shared_ptr<IDirectoryWatcher> _directoryWatcher;
    std::unique_ptr<RemoteFileHandleRegistry> _remoteFileHandleRegistry { std::make_unique<RemoteFileHandleRegistry>() };

    void Scan(const std::filesystem::path& directoryPath, Leaf& root);
};

} // namespace FastTransport::FileSystem
