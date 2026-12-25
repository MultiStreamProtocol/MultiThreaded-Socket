#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <deque>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <unordered_map>
#include <utility>
#include <vector>

#include "BlockCache.hpp"
#include "ClientMetadata.hpp"
#include "FileAttributes.hpp"
#include "FileCache/BufferView.hpp"
#include "FileCache/Range.hpp"
#include "IDirectoryWatcher.hpp"
#include "IPendingJob.hpp"
#include "MultiList.hpp"
#include "PayloadParts.hpp"
#include "PiecesStatus.hpp"
#include "RemoteFileHandle.hpp"

namespace FastTransport::Protocol {
class IPacket;
} // namespace FastTransport::Protocol

namespace FastTransport::FileSystem {

class File;
class NativeFile;
class FileTree;

// A file or directory in the tree: its names, its children and who refers to it. The
// data is in BlockCache, what the client knows of the attributes in ClientMetadata.
// A file may have several names (hard links): all of them
// share the Leaf, and so the data, the attributes and the inode. GetName,
// GetParent and GetFullPath tell the first one; every name works as well as
// another. Directories have one.
//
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
    bool IsDeleted() const;
    Leaf& AddChild(std::filesystem::path&& name, std::filesystem::file_type type, uintmax_t size);
    Leaf& AddChild(std::shared_ptr<Leaf> leaf);
    // Takes the name away. The Leaf leaves the tree with its last one.
    void RemoveChild(const std::string& name);
    // link(2): `name` is one more name of `leaf`, a file in the tree. Replaces what
    // was there.
    void AddLink(const std::string& name, const std::shared_ptr<Leaf>& leaf);
    // One of its names. The first one is always there.
    struct FileName {
        Leaf* parent;
        std::filesystem::path name;
    } __attribute__((aligned(64)));
    [[nodiscard]] std::vector<FileName> GetNames() const;
    [[nodiscard]] bool HasOtherNames() const noexcept { return !_otherNames.empty(); }
    // Puts this name first: the old one is gone on disk.
    void PreferName(const Leaf& parent, const std::string& name);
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
    // Client, main queue: a lookup the server answered. The server holds its
    // Leaf until the client forgets it: when the Leaf leaves the client's tree
    // and the kernel does not hold it (FileTree::QueueServerForget). A kernel
    // that forgets sooner costs neither the cached data nor the notifications.
    void AddServerLookup()
    {
        AddRef();
        ++_serverLookups;
    }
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
    // The last read or write (FileTree::NoteDataUsed), or when it was cached.
    // Read on the main queue too.
    [[nodiscard]] std::chrono::steady_clock::time_point GetLastDataUse() const noexcept { return _lastDataUse; }
    void SetLastDataUse(std::chrono::steady_clock::time_point time) noexcept { _lastDataUse = time; }
    // Cancel all pending jobs in this leaf and all descendant leaves.
    // Call this before destroying the FUSE session so that held fuse_req_t handles
    // receive an EIO reply instead of being abandoned silently.
    void CancelAllPendingJobs();

    Leaf* GetParent() const noexcept { return _parent; }
    // Removed from the tree (unlinked, or replaced by a rename) while the
    // kernel may still hold it, or in a directory that was. Main queue only.
    [[nodiscard]] bool IsDetached() const noexcept { return _detached; }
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

    // Server, main queue: the device and the inode, to find the Leaf by when the
    // file turns up under another name (FileTree::NoteFileId).
    using FileId = std::pair<dev_t, ino_t>;
    [[nodiscard]] const std::optional<FileId>& GetFileId() const noexcept { return _fileId; }
    void SetFileId(const std::optional<FileId>& fileId) noexcept { _fileId = fileId; }

    // Server, main queue: the open handles of the file or directory. An unlinked one is
    // reached through them, its name is gone or another file's.
    void NoteOpened(const std::shared_ptr<RemoteFileHandle>& handle) const;
    [[nodiscard]] std::shared_ptr<RemoteFileHandle> GetOpenHandle() const;

    // Server, main queue: opendir and releasedir. While a directory is listed
    // its entries keep their Leaves: an offset in the listing is a number of
    // Leaves.
    void NoteListing(int change) const noexcept { _listings += change; }
    [[nodiscard]] bool IsListed() const noexcept { return _listings > 0; }

    // Client, main queue: the last use of the entry (FileTree::NoteUsed).
    [[nodiscard]] std::chrono::steady_clock::time_point GetLastUse() const noexcept { return _lastUse; }
    void SetLastUse(std::chrono::steady_clock::time_point time) noexcept { _lastUse = time; }

    // Server, main queue: the directory's watch (FileTree::WatchDirectory).
    [[nodiscard]] int GetWatch() const noexcept { return _watch; }
    void SetWatch(int watch) const noexcept { _watch = watch; }

    void SetTree(FileTree* tree) noexcept { _tree = tree; }
    [[nodiscard]] FileTree* GetTree() const noexcept { return _tree; }
    // Whether an open need not wait for the server: the file is there as far as
    // the client knows, and the server holds its Leaf for the client.
    [[nodiscard]] bool CanOpenLocally() const noexcept
    {
        return _type == std::filesystem::file_type::regular && !_detached && !_client.IsOpenRefused() && HasServerInode() && HasServerLookups();
    }
    // Client, main queue: the children are every entry the directory has. It
    // was created by this client, which keeps them current with its own
    // changes and the server's notifications of the others, so a name that is
    // not among them is missing without asking the server. Holds for
    // FileTree::GetMetadataLifetime: a notification may be lost.
    void SetChildrenKnown(bool known) noexcept;
    [[nodiscard]] bool ChildrenKnown() const noexcept;
    // The server said there is no `name`, or the client removed it. Holds as
    // long as attributes do, or until something gets the name.
    void NoteMissing(const std::string& name);
    // Whether a lookup of `name` fails, without asking the server.
    [[nodiscard]] bool IsKnownMissing(const std::string& name) const;
    // A page of a listing came: it began at `offset`, ends before `next`, and was
    // asked for at `changes` (FileTree::SentRequest). At the end of a whole
    // listing the children are known.
    void NoteListed(off_t offset, off_t next, std::uint64_t changes);
    // Client, main queue: a lookup may be answered locally only while the
    // server holds a lookup of the Leaf, so that it cannot free its own.
    [[nodiscard]] bool HasServerLookups() const noexcept { return _serverLookups > 0; }
    [[nodiscard]] std::uint64_t GetServerLookups() const noexcept { return _serverLookups; }
    [[nodiscard]] std::uint64_t TakeServerLookups() noexcept { return std::exchange(_serverLookups, 0); }

    [[nodiscard]] std::uint64_t GetNlookup() const noexcept
    {
        return _nlookup.load(std::memory_order_relaxed);
    }

    // Whether metadata received at `received` may still be used.
    [[nodiscard]] bool IsFresh(std::chrono::steady_clock::time_point received) const noexcept;

    // Drop _selfPin on this Leaf and every descendant. Called from ~FileTree
    // as a safety net: in normal flow each kernel forget routes through
    // ReleaseLeafRefJob and drains _selfPin, but if the scheduler is already
    // gone by the time the FUSE worker delivers forget, those releases are
    // dropped and _selfPin would otherwise leak on shutdown.
    void DropPinsRecursively() noexcept;

    // The data of the file: see BlockCache. It is made when the file is first read
    // or written: a directory, a file nobody opened and those of the server have none.
    // Shard's queue, which makes it.
    [[nodiscard]] bool HasBlockCache() const noexcept { return _blocks != nullptr; }
    static constexpr auto MinReadAhead = BlockCache::MinReadAhead;
    static constexpr auto MaxReadAhead = BlockCache::MaxReadAhead;
    using Merge = BlockCache::Merge;
    using ExtractedBlock = BlockCache::ExtractedBlock;
    static constexpr auto MaxKernelRead = BlockCache::MaxKernelRead;
    static constexpr auto BlockSize = BlockCache::BlockSize;
    [[nodiscard]] Data Resize(std::uintmax_t size);
    [[nodiscard]] Data Truncate(std::uintmax_t size) { return Blocks().Truncate(size); }
    [[nodiscard]] Data ApplyWriteToCache(off_t offset, const Protocol::PayloadParts& data) { return Blocks().ApplyWriteToCache(offset, data); }
    [[nodiscard]] Data FinishWrite(off_t offset, std::size_t length, bool failed, std::uintmax_t size) { return Blocks().FinishWrite(offset, length, failed, size); }
    [[nodiscard]] Data ReplaceRange(off_t offset, std::size_t length, std::uintmax_t size);
    [[nodiscard]] bool HasPendingWrite(std::size_t blockIndex) const { return _blocks != nullptr && _blocks->HasPendingWrite(blockIndex); }
    bool NoteRead(off_t offset, std::size_t size) { return Blocks().NoteRead(offset, size); }
    [[nodiscard]] std::size_t GetReadAhead() const noexcept { return _blocks != nullptr ? _blocks->GetReadAhead() : MinReadAhead; }
    void NoteReaderWaits(std::size_t blockIndex) noexcept
    {
        if (_blocks != nullptr) {
            _blocks->NoteReaderWaits(blockIndex);
        }
    }
    [[nodiscard]] bool IsOnDisk(off_t offset, std::size_t size) const { return _blocks != nullptr ? _blocks->IsOnDisk(offset, size) : size == 0; }
    [[nodiscard]] bool HasWrittenRanges(std::size_t blockIndex) const { return _blocks != nullptr && _blocks->HasWrittenRanges(blockIndex); }
    [[nodiscard]] std::pair<Merge, off_t> MergeBlock(std::size_t blockIndex, off_t offset, std::size_t size, Data& data) { return Blocks().MergeBlock(blockIndex, offset, size, data); }
    std::filesystem::path GetCachePath() { return Blocks().GetCachePath(); }
    Data AddData(off_t offset, size_t size, Data&& data) { return Blocks().AddData(offset, size, std::move(data)); }
    FileCache::BufferView GetData(off_t offset, size_t size) const { return _blocks != nullptr ? _blocks->GetData(offset, size) : FileCache::BufferView {}; }
    ExtractedBlock ExtractBlock(size_t index) { return Blocks().ExtractBlock(index); }
    [[nodiscard]] bool FinishEviction(size_t index, std::uint64_t eviction) { return Blocks().FinishEviction(index, eviction); }
    [[nodiscard]] bool BeginStore(size_t index, std::uint64_t eviction) { return Blocks().BeginStore(index, eviction); }
    [[nodiscard]] bool FinishStore(size_t index, std::uint64_t eviction) { return Blocks().FinishStore(index, eviction); }
    [[nodiscard]] std::shared_ptr<const void> PinDisk(off_t offset, std::size_t size) { return Blocks().PinDisk(offset, size); }
    bool AddDiskBlock(std::size_t index) { return Blocks().AddDiskBlock(index); }
    void RemoveDiskBlock(std::size_t index) { Blocks().RemoveDiskBlock(index); }
    [[nodiscard]] std::size_t GetDiskBlockCount() const noexcept { return _blocks != nullptr ? _blocks->GetDiskBlockCount() : 0; }
    [[nodiscard]] std::optional<std::size_t> GetFirstFreeableDiskBlock() { return Blocks().GetFirstFreeableDiskBlock(); }
    [[nodiscard]] std::pair<off_t, off_t> GetDiskBlockHole(std::size_t index) { return Blocks().GetDiskBlockHole(index); }
    void RemoveCacheFile()
    {
        if (_blocks != nullptr) {
            _blocks->RemoveCacheFile();
        }
    }
    size_t GetFirstBlockIndex() const { return _blocks != nullptr ? _blocks->GetFirstBlockIndex() : SIZE_MAX; }
    Data TakeReleasedRetiredPackets() { return _blocks != nullptr ? _blocks->TakeReleasedRetiredPackets() : Data {}; }
    [[nodiscard]] Data DropBlocks(std::size_t first, std::size_t last) { return _blocks != nullptr ? _blocks->DropBlocks(first, last) : Data {}; }
    std::shared_ptr<PiecesStatus> GetPiecesStatus() { return Blocks().GetPiecesStatus(); }
    bool SetInFlight(size_t blockIndex) { return Blocks().SetInFlight(blockIndex); }
    [[nodiscard]] std::shared_ptr<Leaf> FinishFetch() { return _blocks != nullptr ? _blocks->FinishFetch() : shared_from_this(); }
    [[nodiscard]] std::optional<std::size_t> TakeStaleFetch(std::size_t blockIndex) { return _blocks != nullptr ? _blocks->TakeStaleFetch(blockIndex) : std::nullopt; }
    void AddPendingJob(size_t blockIndex, std::unique_ptr<IPendingJob> job) { Blocks().AddPendingJob(blockIndex, std::move(job)); }
    std::vector<std::unique_ptr<IPendingJob>> TakePendingJobs(size_t blockIndex) { return Blocks().TakePendingJobs(blockIndex); }
    [[nodiscard]] Data InvalidateDataCache() { return _blocks != nullptr ? _blocks->InvalidateDataCache() : Data {}; }

    // What the client knows of it: see ClientMetadata.
    void UpdateAttributes(struct stat& attr) { _client.UpdateAttributes(attr); }
    void ShowPendingTimes(struct stat& attr) const noexcept { _client.ShowPendingTimes(attr); }
    void ShowOwnChanges(struct stat& attr) const noexcept { _client.ShowOwnChanges(attr); }
    void InvalidateAttributes() noexcept { _client.InvalidateAttributes(); }
    void SetNoXattrs(bool none) noexcept { _client.SetNoXattrs(none); }
    [[nodiscard]] bool HasNoXattrs() const noexcept { return _client.HasNoXattrs(); }
    void SetLinkTarget(std::string target) { _client.SetLinkTarget(std::move(target)); }
    [[nodiscard]] const std::string* GetLinkTarget() const noexcept { return _client.GetLinkTarget(); }
    [[nodiscard]] bool ChangedSince(std::uint64_t changes) const noexcept { return _client.ChangedSince(changes); }
    [[nodiscard]] bool NoteServerMtime(const timespec& mtime) noexcept { return _client.NoteServerMtime(mtime); }
    void SetServerMtime(const timespec& mtime) noexcept { _client.SetServerMtime(mtime); }
    void NoteMtimeSent(const timespec& mtime) noexcept { _client.NoteMtimeSent(mtime); }
    void NoteForeignChange() noexcept { _client.NoteForeignChange(); }
    [[nodiscard]] bool TakeKernelPagesStale() noexcept { return _client.TakeKernelPagesStale(); }
    void NoteOpenRefused() noexcept { _client.NoteOpenRefused(); }
    void NoteWriteSent(std::uintmax_t end, const timespec& now) { _client.NoteWriteSent(end, now); }
    void NoteWriteAnswered(const timespec* mtime) noexcept { _client.NoteWriteAnswered(mtime); }
    [[nodiscard]] bool HasWritesInFlight() const noexcept { return _client.HasWritesInFlight(); }
    void NoteTruncateSent(std::uintmax_t size) { _client.NoteTruncateSent(size); }
    void NoteTruncateAnswered() noexcept { _client.NoteTruncateAnswered(); }
    [[nodiscard]] const std::optional<std::uintmax_t>& GetLocalSize() const noexcept { return _client.GetLocalSize(); }
    void NoteOwnChange(const timespec& now, bool data, int links) { _client.NoteOwnChange(now, data, links); }
    void SetAttributesLocally(struct stat& attr) { _client.SetAttributesLocally(attr); }
    void NoteWriteFailed(int error) noexcept { _client.NoteWriteFailed(error); }
    [[nodiscard]] std::uint64_t GetFailedWrites() const noexcept { return _client.GetFailedWrites(); }
    void NoteRequest(std::uint64_t request) noexcept { _client.NoteRequest(request); }
    [[nodiscard]] std::uint64_t GetLastRequest() const noexcept { return _client.GetLastRequest(); }
    void NoteChange(std::uint64_t request) { _client.NoteChange(request); }
    [[nodiscard]] std::deque<std::uint64_t>& GetChanges() { return _client.GetChanges(); }
    void NoteFixedRequest(std::uint64_t request) noexcept { _client.NoteFixedRequest(request); }
    [[nodiscard]] std::uint64_t GetLastFixedRequest() const noexcept { return _client.GetLastFixedRequest(); }
    void NoteCreateRequest(std::uint64_t request) noexcept { _client.NoteCreateRequest(request); }
    [[nodiscard]] std::uint64_t GetCreateRequest() const noexcept { return _client.GetCreateRequest(); }
    void NoteNamesRequest(std::uint64_t request) noexcept { _client.NoteNamesRequest(request); }
    [[nodiscard]] std::uint64_t GetLastNamesRequest() const noexcept { return _client.GetLastNamesRequest(); }
    void NoteSyncSent(std::uint64_t syncId) { _client.NoteSyncSent(syncId); }
    void NoteSynced(std::uint64_t syncId) { _client.NoteSynced(syncId); }
    void NoteAllSynced() noexcept { _client.NoteAllSynced(); }
    [[nodiscard]] bool HasUnsyncedWrites() const noexcept { return _client.HasUnsyncedWrites(); }
    [[nodiscard]] int TakeWriteError(std::uint64_t& seen) const noexcept { return _client.TakeWriteError(seen); }
    [[nodiscard]] const std::optional<FileAttributes>& GetAttributes() const noexcept { return _client.GetAttributes(); }
    [[nodiscard]] std::optional<struct stat> GetCachedStat(std::uint64_t inode) const { return _client.GetCachedStat(inode); }
    void SetTimesLocally(const timespec* atime, const timespec* mtime, const timespec& ctime) { _client.SetTimesLocally(atime, mtime, ctime); }
    [[nodiscard]] bool HasPendingTimes() const noexcept { return _client.HasPendingTimes(); }
    PendingTimes TakePendingTimes() noexcept { return _client.TakePendingTimes(); }

private:
    // This Leaf and what is in it left the tree, or came into a directory that
    // did: nobody finds them by the server's inode or drops them as unused. A
    // file in it that has a name elsewhere only loses this one.
    void Detach();
    // The same for the entry `name`.
    void DetachChild(const std::string& name);
    // Forgets the name, unless it is the last one. Returns whether it did.
    bool DropName(const Leaf& parent, const std::string& name) noexcept;
    void ReplaceName(const Leaf& parent, const std::string& name, Leaf& newParent, const std::string& newName);

    std::map<std::string, std::shared_ptr<Leaf>> children;
    std::filesystem::path _name;
    std::filesystem::file_type _type;
    // Read on the main queue too (getattr replies compare it).
    std::atomic<uintmax_t> _size;
    Leaf* _parent;
    std::vector<FileName> _otherNames;
    std::optional<FileId> _fileId;
    bool _detached = false;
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
    mutable std::vector<std::weak_ptr<RemoteFileHandle>> _openHandles;
    mutable int _watch = IDirectoryWatcher::NotWatched;
    static constexpr std::size_t MaxMissing = 10000;
    std::unordered_map<std::string, std::chrono::steady_clock::time_point> _missing;
    // The listing so far: when it began, and where it goes on.
    std::uint64_t _listedSince = 0;
    off_t _listedUpTo = -1;
    bool _childrenKnown = false;
    std::chrono::steady_clock::time_point _childrenKnownSince;
    std::uint64_t _serverLookups = 0;
    std::chrono::steady_clock::time_point _lastUse;
    // Server: open listings (NoteListing).
    mutable int _listings = 0;
    std::atomic<std::chrono::steady_clock::time_point> _lastDataUse;
    [[nodiscard]] BlockCache& Blocks();
    std::unique_ptr<BlockCache> _blocks;
    ClientMetadata _client;
};

} // namespace FastTransport::FileSystem
