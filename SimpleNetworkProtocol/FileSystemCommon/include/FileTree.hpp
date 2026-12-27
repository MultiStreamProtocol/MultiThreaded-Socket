#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <set>
#include <sys/types.h>
#include <unordered_map>
#include <utility>
#include <vector>

#include "CacheIndex.hpp"
#include "ClientSession.hpp"
#include "FileCache/BufferView.hpp"
#include "ServerFiles.hpp"

namespace FastTransport::FileSystem {

class Leaf;

class File;

class FileTree { // NOLINT(clang-analyzer-optin.performance.Padding)
    using FilePtr = std::unique_ptr<File>;
    using LeafPtr = std::shared_ptr<Leaf>;

public:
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
    // The data of its files on the client.
    [[nodiscard]] CacheIndex& GetCache() noexcept { return *_cache; }
    [[nodiscard]] const CacheIndex& GetCache() const noexcept { return *_cache; }
    // What the server knows of its files and of the client. Unused on the client.
    [[nodiscard]] ServerFiles& GetServerFiles() noexcept { return *_server; }
    // The client's exchange with the server. Unused on the server.
    [[nodiscard]] ClientSession& GetClientSession() noexcept { return *_session; }
    [[nodiscard]] const ClientSession& GetClientSession() const noexcept { return *_session; }

    static FileTree GetTestFileTree();

    void Scan();

    // What the cache has of the file in memory. On the inode's shard.
    FileCache::BufferView GetData(std::uint64_t inode, off_t offset, size_t size) const;
    // In one go: the main queue has requests to serve.
    static constexpr std::size_t MaxDroppedLeaves = 10000;
    // Sent to the server as it is.
    struct ServerForget {
        std::uint64_t serverInode;
        std::uint64_t nlookup;
    } __attribute__((aligned(16)));
    static_assert(sizeof(ServerForget) == 2 * sizeof(std::uint64_t));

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

    // Cancel all pending jobs across the entire file tree. Must be called after
    // stopping the scheduler (so no new jobs are being added) and before destroying
    // the filesystem session (so fuse_reply_err can still be called).
    void CancelAllPendingJobs();

    // Client: how long attributes and the names of a directory are trusted
    // without asking the server. Notifications drop them earlier, but one may
    // be lost. Set before the tree is used.
    void SetMetadataLifetime(std::chrono::steady_clock::duration lifetime) noexcept { _metadataLifetime = lifetime; }
    [[nodiscard]] std::chrono::steady_clock::duration GetMetadataLifetime() const noexcept { return _metadataLifetime; }

    // Client, main queue: a server started anew has no lookups to forget.
    void DropServerForgets();

    // The parent of the Leaves that outlived theirs. Not nullptr, which only the
    // root has. Nothing can be opened or created by its path.
    [[nodiscard]] Leaf* GetGoneDirectory() const noexcept { return _goneDirectory.get(); }

private:
    std::atomic<std::chrono::steady_clock::duration> _metadataLifetime { std::chrono::minutes(30) };
    // The Leaves of the client's tree by last use, the oldest first.
    std::set<std::pair<std::chrono::steady_clock::time_point, Leaf*>> _leavesByUse;
    std::atomic<std::size_t> _trackedLeaves { 0 };
    std::vector<ServerForget> _serverForgets;
    // Before _root, so that it outlives the Leaves: ~Leaf gives it the packets and
    // deletes its cache file.
    std::unique_ptr<CacheIndex> _cache;
    std::unique_ptr<ServerFiles> _server;

    // _serverInodeIndex must outlive _root: when ~FileTree destroys _root,
    // the cascading Leaf destructors (RemoveChild paths) still need a live
    // index to update. All mutations and lookups go through _mainQueue
    // (single-threaded), so no locking is required — see CacheTreeJob
    // subclasses, which only operate on shard-affine per-Leaf state.
    // Holds weak_ptrs so a stale entry surfaces as expired-weak_ptr (clean
    // nullptr from FindLeafByServerInode) rather than a dangling raw pointer.
    std::unordered_map<std::uint64_t, std::weak_ptr<Leaf>> _serverInodeIndex;
    LeafPtr _goneDirectory; // before the Leaves: they get it as they go
    LeafPtr _root;
    std::unordered_map<const Leaf*, LeafPtr> _detachedLeaves;
    // After the Leaves, so that it goes first: unsynced changes hold some.
    std::unique_ptr<ClientSession> _session;
    std::atomic<bool> _moreToDrop { false };
    bool _moreUnusedLeaves = false;

    void Scan(const std::filesystem::path& directoryPath, Leaf& root);
};

} // namespace FastTransport::FileSystem
