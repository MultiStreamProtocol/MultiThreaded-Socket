#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <set>
#include <span>
#include <string>
#include <sys/types.h>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "FileCache/BufferView.hpp"
#include "FileCache/Range.hpp"
#include "IPendingJob.hpp"
#include "PiecesStatus.hpp"

namespace FastTransport::Containers {
template <class T>
class MultiList;
} // namespace FastTransport::Containers
  //
namespace FastTransport::Protocol {
class IPacket;
} // namespace FastTransport::Protocol
namespace FastTransport::FileSystem {

class File;
class FileTree;

// Lifetime model: Leaf is owned by std::shared_ptr. The parent keeps a
// shared_ptr in its `children` map. The kernel "owns" additional lookup
// references that AddRef/ReleaseRef track via _nlookup; the very first
// AddRef captures _selfPin = shared_from_this(), which keeps the Leaf
// alive even after the parent's RemoveChild has dropped its shared_ptr,
// until the matching forget(s) bring _nlookup back to zero. The last
// ReleaseRef releases _selfPin; whichever shared_ptr is the actual last
// reference (parent's or the pin) destroys the Leaf.
class Leaf : public std::enable_shared_from_this<Leaf> {
    using FilePtr = std::unique_ptr<File>;
    using Data = Containers::MultiList<std::unique_ptr<Protocol::IPacket>>;

public:
    Leaf(std::filesystem::path&& name, std::filesystem::file_type type, uintmax_t size, Leaf* parent);
    Leaf(const Leaf& that) = delete;
    Leaf(Leaf&& that) = delete;
    Leaf& operator=(const Leaf& that) = delete;
    Leaf& operator=(Leaf&& that) = delete;
    ~Leaf();

    const std::filesystem::path& GetName() const;
    std::filesystem::file_type GetType() const;
    std::uintmax_t GetSize() const;
    // The file was truncated or extended to `size`: takes the new size and
    // drops the cached blocks from the one holding the old end to the one
    // holding the new end. The rest of the cache stays. Runs on the Leaf's
    // cacheTreeQueue shard, like every other data-cache operation. Returns the
    // dropped packets: give them back to the receive pool (see
    // InvalidateDataCache).
    [[nodiscard]] Data Resize(std::uintmax_t size);
    // A write of `data` at `offset` is on its way to the server. Cached blocks
    // that hold the whole written range in memory, unpinned, take the new
    // bytes; the other blocks it touches are dropped. Until FinishWrite, the
    // touched blocks count as being written: a block fetched meanwhile may
    // predate the write on the server, so it is dropped when the last write
    // to it ends (NoteBlockArrived).
    [[nodiscard]] Data ApplyWriteToCache(off_t offset, std::span<const std::byte> data);
    // The server answered that write: it failed (the touched blocks are
    // dropped, they may hold bytes the server does not have), or the file is
    // now `size` long (Resize).
    [[nodiscard]] Data FinishWrite(off_t offset, std::size_t length, bool failed, std::uintmax_t size);
    [[nodiscard]] bool HasPendingWrite(std::size_t blockIndex) const;
    // A read of [offset, offset + size) reached the cache. Returns whether it
    // continues the previous one (at most a block further on, or at the start
    // of the file): the reader goes through the file in order, so reading
    // ahead pays off. A read run again after its block arrived does not count.
    bool NoteRead(off_t offset, std::size_t size);
    // A fetched block was added to the cache (see ApplyWriteToCache).
    void NoteBlockArrived(std::size_t blockIndex);
    bool IsDeleted() const;
    Leaf& AddChild(std::filesystem::path&& name, std::filesystem::file_type type, uintmax_t size);
    Leaf& AddChild(std::shared_ptr<Leaf> leaf);
    void RemoveChild(const std::string& name);
    // rename(2): moves child `name` to `newParent` as `newName`, replacing what
    // was there. The Leaf keeps its identity (and so its client inode).
    // Returns the moved Leaf, or nullptr if `name` is not in the tree.
    std::shared_ptr<Leaf> MoveChild(const std::string& name, Leaf& newParent, const std::string& newName);
    // rename(2) with RENAME_EXCHANGE: swaps the two children. Returns them
    // (either may be nullptr if it is not in the tree).
    std::pair<std::shared_ptr<Leaf>, std::shared_ptr<Leaf>> ExchangeChildren(const std::string& name, Leaf& otherParent, const std::string& otherName);
    // Client side: binds `name` to the server Leaf identified by
    // `serverInode`. Reuses the existing child only if it already refers to
    // that server Leaf (or has no server inode yet). If the name now refers
    // to a different server Leaf (deleted and recreated on the server), the
    // stale child is detached — it stays alive via _selfPin while the kernel
    // still references it — and a fresh child is added. This keeps every
    // client inode mapped to exactly one server Leaf, so the nlookup counts
    // the kernel forgets are released on the server Leaf that was actually
    // referenced (re-pointing an existing child made the server's nlookup
    // underflow).
    Leaf& AddOrReplaceChild(std::filesystem::path&& name, std::filesystem::file_type type, uintmax_t size, std::uint64_t serverInode);

    void AddRef() const;
    void ReleaseRef() const;
    void ReleaseRef(uint64_t nlookup) const;

    void Rescan();

    const std::map<std::string, std::shared_ptr<Leaf>>& GetChildren() const;

    std::optional<std::reference_wrapper<const Leaf>> Find(const std::string& name) const;
    // Non-const lookup — returns nullptr when not found. Returns the same
    // shared_ptr that lives in the parent's `children` map, so the caller can
    // keep the Leaf alive past a later RemoveChild that drops the map entry.
    // Structural changes still go through AddChild/RemoveChild so the
    // FileTree index stays consistent.
    std::shared_ptr<Leaf> FindChild(const std::string& name);

    std::filesystem::path GetFullPath() const;
    // The file in the cache folder that holds this Leaf's cached blocks: one
    // per Leaf, named by a number no other Leaf of this process gets, so files
    // with the same name in different directories (or a file deleted and
    // created again) never share cached data. ~Leaf deletes it.
    std::filesystem::path GetCachePath() const;

    Data AddData(off_t offset, size_t size, Data&& data);
    FileCache::BufferView GetData(off_t offset, size_t size) const;
    struct ExtractedBlock {
        off_t offset; // offset of the first range
        size_t contiguousSize; // bytes from `offset` without holes or overlaps; 0 if the ranges are not one run
        Data data;
    } __attribute__((aligned(64)));
    ExtractedBlock ExtractBlock(size_t index);
    size_t GetFirstBlockIndex() const;
    // Packets of retired ranges (see _retiredRanges) whose pins are released,
    // for the caller to give back to the pool. They still count as cached
    // until then.
    Data TakeReleasedRetiredPackets();
    // Drops the cached data of blocks first..last and marks them NotFound, so
    // the next read fetches them again. Returns the free packets.
    [[nodiscard]] Data DropBlocks(std::size_t first, std::size_t last);

private:
    // Copies `data` into the cached ranges of block `index` if they hold all
    // of [offset, offset + data.size()) and none is pinned.
    bool OverwriteCachedBlock(std::size_t index, off_t offset, std::span<const std::byte> data);

public:
    // The largest read the kernel sends: the mount sets max_read to it
    // (FileSystem::Start). Without it the kernel reads up to max_pages (1 MiB
    // and more with libfuse 3.18).
    static constexpr std::size_t MaxKernelRead = 128UL * 1024;
    // The unit the client fetches, caches and evicts: 101 packets of 1300
    // bytes. It must hold the largest read the kernel sends: the read path
    // handles a read that spans two blocks, not three.
    static constexpr ssize_t BlockSize = static_cast<const size_t>(101 * 1300U);
    static_assert(static_cast<std::size_t>(BlockSize) >= MaxKernelRead);

    std::shared_ptr<PiecesStatus> GetPiecesStatus();

    bool SetInFlight(size_t blockIndex);
    void AddPendingJob(size_t blockIndex, std::unique_ptr<IPendingJob> job);
    std::vector<std::unique_ptr<IPendingJob>> TakePendingJobs(size_t blockIndex);
    // Drops all cached data. Returns the packets that are free now; the caller
    // must give them back to the receive pool, or the pool shrinks and the
    // client stops receiving. Ranges a reply still points into are retired
    // instead (see _retiredRanges).
    [[nodiscard]] Data InvalidateDataCache();
    // Cancel all pending jobs in this leaf and all descendant leaves.
    // Call this before destroying the FUSE session so that held fuse_req_t handles
    // receive an EIO reply instead of being abandoned silently.
    void CancelAllPendingJobs();

    Leaf* GetParent() const noexcept { return _parent; }
    void SetServerInode(std::uint64_t inode);
    // Returns the inode this Leaf has on the remote server.
    // On the server itself _serverInode is never set, so it falls back to
    // reinterpret_cast<uint64_t>(this) — the same value GetINode() would return.
    std::uint64_t GetServerInode() const noexcept
    {
        if (_serverInode != 0) {
            return _serverInode;
        }
        return reinterpret_cast<std::uint64_t>(this); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
    }

    // Whether SetServerInode gave this Leaf the inode of a server Leaf.
    [[nodiscard]] bool HasServerInode() const noexcept { return _serverInode != 0; }

    void SetTree(FileTree* tree) noexcept { _tree = tree; }

    [[nodiscard]] std::uint64_t GetNlookup() const noexcept
    {
        return _nlookup.load(std::memory_order_relaxed);
    }

    // Drop _selfPin on this Leaf and every descendant. Called from ~FileTree
    // as a safety net: in normal flow each kernel forget routes through
    // ReleaseLeafRefJob and drains _selfPin, but if the scheduler is already
    // gone by the time the FUSE worker delivers forget, those releases are
    // dropped and _selfPin would otherwise leak on shutdown.
    void DropPinsRecursively() noexcept;

private:
    std::map<std::string, std::shared_ptr<Leaf>> children;
    std::filesystem::path _name;
    std::filesystem::file_type _type;
    // Read on the main queue too (getattr replies compare it).
    std::atomic<uintmax_t> _size;
    Leaf* _parent;
    // Kernel-side reference count. AddRef is called whenever we hand a
    // newly-resolved client inode to the kernel (fuse_reply_entry from a
    // lookup, each direntplus entry in readdirplus); ReleaseRef on the
    // matching forget. _selfPin is a shared_ptr to this Leaf that the very
    // first AddRef captures and the very last ReleaseRef releases — that's
    // what keeps the Leaf alive after the parent's RemoveChild has dropped
    // its shared_ptr but the kernel has not yet sent forget.
    //
    // Single-thread invariant: AddRef/ReleaseRef are only invoked from a
    // _mainQueue worker (the response-job path that handles the FUSE message
    // for this side — server's lookup/forget on the server, the equivalent
    // response-in jobs on the client). The cache invalidation path
    // (InvalidateCacheLeafJob) keeps the Leaf alive via its own shared_ptr
    // instead of touching nlookup, so it never crosses thread boundaries
    // here. _nlookup stays atomic only as a relaxed counter for
    // GetNlookup() observability, not for synchronisation.
    mutable std::atomic<std::uint64_t> _nlookup { 0 };
    mutable std::shared_ptr<const Leaf> _selfPin;
    std::uint64_t _serverInode = 0;
    FileTree* _tree = nullptr;
    const std::uint64_t _cacheId;
    // Set once GetCachePath was asked, i.e. a cache file may exist.
    mutable std::atomic<bool> _hasCacheFile { false };

    std::unordered_map<size_t, std::set<std::shared_ptr<FileCache::Range>, FileCache::RangePtrLess>> _data;
    std::shared_ptr<PiecesStatus> _piecesStatus;
    std::unordered_map<size_t, std::vector<std::unique_ptr<IPendingJob>>> _pendingJobs;
    // Block index -> writes sent to the server and not answered yet.
    std::unordered_map<size_t, int> _pendingWrites;
    // Blocks fetched while a write to them was pending: dropped when it ends.
    std::unordered_set<size_t> _arrivedDuringWrite;
    // Where the last read ended (NoteRead).
    off_t _readEnd = 0;
    // Ranges replaced by newer data while a reply still pointed into them. Out
    // of _data, so never read or evicted; their packets go back to the pool
    // (through AddData's return value or FileTree::GetFreeData) once the pins
    // are released.
    std::vector<std::shared_ptr<FileCache::Range>> _retiredRanges;

    Data AddRange(off_t offset, size_t size, Data&& data);
    // Removes `range` from the cache. Returns its packets, or nothing if it is
    // pinned: then it is retired until the pin is released.
    Data DropRange(std::shared_ptr<FileCache::Range> range);
};

} // namespace FastTransport::FileSystem
