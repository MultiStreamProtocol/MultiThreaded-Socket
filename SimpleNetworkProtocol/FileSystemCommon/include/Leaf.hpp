#pragma once

#include <algorithm>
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
#include <set>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "ByteRanges.hpp"
#include "FileAttributes.hpp"
#include "FileCache/BufferView.hpp"
#include "FileCache/Range.hpp"
#include "IDirectoryWatcher.hpp"
#include "IPendingJob.hpp"
#include "PayloadParts.hpp"
#include "PiecesStatus.hpp"
#include "RemoteFileHandle.hpp"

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
class NativeFile;
class FileTree;

// A file or directory. A file may have several names (hard links): all of them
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
    // A read of [offset, offset + size) reached the cache. Returns whether it
    // continues the previous one (at most a block further on, or at the start
    // of the file): the reader goes through the file in order, so reading
    // ahead pays off. A read run again after its block arrived does not count.
    bool NoteRead(off_t offset, std::size_t size);
    // How many blocks to fetch ahead of a sequential reader. Starts small,
    // doubles when the reader catches up with the fetches, so that a longer round
    // trip gets more blocks on their way, and starts again when the reader jumps.
    static constexpr std::size_t MinReadAhead = 32;
    static constexpr std::size_t MaxReadAhead = 192;
    [[nodiscard]] std::size_t GetReadAhead() const noexcept { return _readAhead; }
    // The reader waits for `blockIndex`, which is being fetched. Doubles at most
    // once in as many blocks as were read ahead: the kernel sends many reads at
    // once, and all of them wait.
    void NoteReaderWaits(std::size_t blockIndex) noexcept;
    // Whether these bytes, of a block that is not in memory, are in the cache file.
    [[nodiscard]] bool IsOnDisk(off_t offset, std::size_t size) const;
    // The block is in the cache file in part: what the client wrote.
    [[nodiscard]] bool HasWrittenRanges(std::size_t blockIndex) const { return _written.contains(blockIndex); }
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
    // The write is done. Returns whether the copy is still good.
    [[nodiscard]] bool FinishStore(size_t index, std::uint64_t eviction);
    // A reply is about to read [offset, offset + size) from the cache file:
    // these blocks are not freed while the returned pin lives.
    [[nodiscard]] std::shared_ptr<const void> PinDisk(off_t offset, std::size_t size);
    // The blocks that take space in the cache file, also those that were
    // dropped since. FileTree counts them (NoteBlockOnDisk, FreeDiskBlock).
    // Returns whether the block is new there.
    bool AddDiskBlock(std::size_t index) { return _diskBlocks.insert(index).second; }
    // Its space was freed: it is NotFound now.
    void RemoveDiskBlock(std::size_t index);
    [[nodiscard]] std::size_t GetDiskBlockCount() const noexcept { return _diskBlocks.size(); }
    // The first one no reply reads.
    [[nodiscard]] std::optional<std::size_t> GetFirstFreeableDiskBlock();
    // The part of the file to free with the block: offset and size. Goes up to
    // whole pages where the block's neighbours are free.
    [[nodiscard]] std::pair<off_t, off_t> GetDiskBlockHole(std::size_t index) const;
    // Deletes the cache file. Its blocks are NotFound.
    void RemoveCacheFile();
    // The last read or write (FileTree::NoteDataUsed), or when it was cached.
    // Read on the main queue too.
    [[nodiscard]] std::chrono::steady_clock::time_point GetLastDataUse() const noexcept { return _lastDataUse; }
    void SetLastDataUse(std::chrono::steady_clock::time_point time) noexcept { _lastDataUse = time; }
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

    // Client attribute cache; main queue only.
    // The server sent the file's attributes in `attr`: keep them, and put the
    // times not sent to the server yet into `attr`, so the reply shows them.
    void UpdateAttributes(struct stat& attr);
    // Puts the times not sent to the server yet into `attr`.
    void ShowPendingTimes(struct stat& attr) const noexcept;
    // `attr` came with a reply that may be older than the client's own changes:
    // puts them into it, the times and the size.
    void ShowOwnChanges(struct stat& attr) const noexcept;
    // The file changed on the server: the kept attributes may be stale, and so
    // are replies to requests sent before now (ChangedSince).
    void InvalidateAttributes() noexcept;
    // The server said whether the file has extended attributes the client may see.
    // Kept as long as the attributes are, and dropped with them. Set on the main
    // queue; HasNoXattrs is for any thread.
    void SetNoXattrs(bool none) noexcept;
    [[nodiscard]] bool HasNoXattrs() const noexcept;
    // Where a symbolic link leads; main queue only. Kept and dropped like that.
    void SetLinkTarget(std::string target);
    // nullptr if the client has to ask.
    [[nodiscard]] const std::string* GetLinkTarget() const noexcept;
    // Whether the file changed after a request was sent, `changes` being
    // FileTree::SentRequest::changes: the reply may predate the change.
    [[nodiscard]] bool ChangedSince(std::uint64_t changes) const noexcept;
    // The server's mtime tells whether someone else changed the file, even if
    // the notification was lost. The client follows it through its own
    // changes, so only the others' show as a difference.
    // `mtime` came with a reply: whether it is not the one the client knew,
    // i.e. the cached data is stale. The client knows it from now on.
    [[nodiscard]] bool NoteServerMtime(const timespec& mtime) noexcept;
    // `mtime` is the result of the client's own setattr.
    void SetServerMtime(const timespec& mtime) noexcept { _serverMtime = mtime; }
    // The client is sending `mtime` without waiting for a reply.
    void NoteMtimeSent(const timespec& mtime) noexcept;
    // Client, main queue: someone else changed the file's data. The kernel is
    // told to drop its pages (FuseNotifier), but an open may be faster.
    void NoteForeignChange() noexcept { _kernelPagesStale = true; }
    // For an open: whether the kernel must drop the pages it kept. The open
    // makes it do so.
    [[nodiscard]] bool TakeKernelPagesStale() noexcept { return std::exchange(_kernelPagesStale, false); }
    // Client, main queue: the server refused an open the application was told
    // succeeded. Later ones wait for the server, so they fail themselves.
    void NoteOpenRefused() noexcept { _openRefused = true; }
    // Whether an open need not wait for the server: the file is there as far as
    // the client knows, and the server holds its Leaf for the client.
    [[nodiscard]] bool CanOpenLocally() const noexcept
    {
        return _type == std::filesystem::file_type::regular && !_detached && !_openRefused && HasServerInode() && HasServerLookups();
    }
    // Writes sent to the server and not answered, oldest first (main queue).
    // `end`: the offset after the written bytes. `now`: the file's times from now
    // on, on the server too. Replies to requests sent before now are out of
    // date. Requests sent later reach the server after the write.
    void NoteWriteSent(std::uintmax_t end, const timespec& now);
    // The oldest one was answered. `mtime`: the file's after the write; nullptr
    // if the write failed.
    void NoteWriteAnswered(const timespec* mtime) noexcept;
    [[nodiscard]] bool HasWritesInFlight() const noexcept { return _writesInFlight > 0; }
    // The same for a truncate the application need not wait for.
    void NoteTruncateSent(std::uintmax_t size);
    void NoteTruncateAnswered() noexcept { NoteSizeAnswered(); }
    // The size the file has with the writes and truncates on their way; nullopt
    // if there are none: then the server's size counts.
    [[nodiscard]] const std::optional<std::uintmax_t>& GetLocalSize() const noexcept { return _localSize; }
    // The client changed the file, or the entries of the directory, itself: the
    // kept attributes follow it, and older replies are not kept.
    void NoteOwnChange(const timespec& now, bool data, int links);
    // The client changed the attributes itself (setattr).
    void SetAttributesLocally(struct stat& attr);
    // A write failed after the application was told it succeeded. Every handle
    // open at the time reports it once: `seen` is the handle's, and starts as
    // GetFailedWrites.
    void NoteWriteFailed(int error) noexcept;
    [[nodiscard]] std::uint64_t GetFailedWrites() const noexcept { return _failedWrites; }
    // Client, main queue: the last request about the file that kept the common
    // order (RequestOrder). What is asked of it later must not overtake it.
    void NoteRequest(std::uint64_t request) noexcept { _lastRequest = request; }
    [[nodiscard]] std::uint64_t GetLastRequest() const noexcept { return _lastRequest; }
    // Of those requests, the changes of the file itself: an fsync may have them
    // done ahead of what is about other files.
    void NoteChange(std::uint64_t request) { _changes.push_back(request); }
    [[nodiscard]] std::deque<std::uint64_t>& GetChanges() noexcept { return _changes; }
    // One that must keep its place, as it is about names or other files too.
    void NoteFixedRequest(std::uint64_t request) noexcept { _lastFixedRequest = request; }
    [[nodiscard]] std::uint64_t GetLastFixedRequest() const noexcept { return _lastFixedRequest; }
    // The one that makes the file, if the client did not wait for it.
    void NoteCreateRequest(std::uint64_t request) noexcept { _createRequest = request; }
    [[nodiscard]] std::uint64_t GetCreateRequest() const noexcept { return _createRequest; }
    // Lookups in the directory must not overtake this one: it makes the
    // directory, or changes names in it that FileTree::IsNameChanging does not
    // know of.
    void NoteNamesRequest(std::uint64_t request) noexcept { _lastNamesRequest = request; }
    [[nodiscard]] std::uint64_t GetLastNamesRequest() const noexcept { return _lastNamesRequest; }

    // An fsync was sent: it covers the writes sent before it.
    void NoteSyncSent(std::uint64_t syncId) { _syncs.emplace_back(syncId, _writesDone + _writesInFlight); }
    // It succeeded.
    void NoteSynced(std::uint64_t syncId);
    void NoteAllSynced() noexcept { _writesSynced = _writesDone; }
    // The server has answered writes that may not be on its disk.
    [[nodiscard]] bool HasUnsyncedWrites() const noexcept { return _writesDone > _writesSynced; }
    [[nodiscard]] int TakeWriteError(std::uint64_t& seen) const noexcept;
    [[nodiscard]] const std::optional<FileAttributes>& GetAttributes() const noexcept { return _attributes; }
    // The kept attributes as a getattr reply for `inode`, the file's FUSE
    // inode; nullopt when the client must ask the server: it has none, or they
    // are older than FileTree::GetMetadataLifetime.
    [[nodiscard]] std::optional<struct stat> GetCachedStat(std::uint64_t inode) const;
    // Sets times on the client only; FileTree::TakePendingTimes hands them
    // out to be sent to the server. Needs GetAttributes().
    void SetTimesLocally(const timespec* atime, const timespec* mtime, const timespec& ctime);
    [[nodiscard]] bool HasPendingTimes() const noexcept { return !_pendingTimes.Empty(); }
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
    PendingTimes TakePendingTimes() noexcept;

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
    // This Leaf and what is in it left the tree, or came into a directory that
    // did: nobody finds them by the server's inode or drops them as unused. A
    // file in it that has a name elsewhere only loses this one.
    void Detach();
    // The same for the entry `name`.
    void DetachChild(const std::string& name);
    // Forgets the name, unless it is the last one. Returns whether it did.
    bool DropName(const Leaf& parent, const std::string& name) noexcept;
    void ReplaceName(const Leaf& parent, const std::string& name, Leaf& newParent, const std::string& newName);
    // Whether metadata received at `received` may still be used.
    [[nodiscard]] bool IsFresh(std::chrono::steady_clock::time_point received) const noexcept;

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
    const std::uint64_t _cacheId;
    // Set once GetCachePath was asked, i.e. a cache file may exist.
    mutable std::atomic<bool> _hasCacheFile { false };

    std::unordered_map<size_t, std::set<std::shared_ptr<FileCache::Range>, FileCache::RangePtrLess>> _data;
    std::shared_ptr<PiecesStatus> _piecesStatus;
    std::unordered_map<size_t, std::vector<std::unique_ptr<IPendingJob>>> _pendingJobs;
    std::optional<FileAttributes> _attributes;
    std::chrono::steady_clock::time_point _attributesReceived;
    // The default value: it may have some.
    std::atomic<std::chrono::steady_clock::time_point> _noXattrsReceived;
    // Empty: not known.
    std::string _linkTarget;
    std::chrono::steady_clock::time_point _linkTargetReceived;
    // FileTree::NextChange of the last known change of the file.
    std::uint64_t _changedAt = 0;
    std::uint64_t _lastRequest = 0;
    std::uint64_t _lastNamesRequest = 0;
    std::deque<std::uint64_t> _changes;
    std::uint64_t _lastFixedRequest = 0;
    std::uint64_t _createRequest = 0;
    std::uint64_t _writesInFlight = 0;
    // Writes and truncates on their way, and the size after them.
    std::uint64_t _sizeChanges = 0;
    std::optional<std::uintmax_t> _localSize;
    void NoteSizeSent(std::uintmax_t size);
    void NoteSizeAnswered() noexcept;
    std::uint64_t _failedWrites = 0;
    std::uint64_t _writesDone = 0; // answered
    std::uint64_t _writesSynced = 0;
    // fsyncs on their way, with the writes each covers.
    std::vector<std::pair<std::uint64_t, std::uint64_t>> _syncs;
    int _writeError = 0;
    std::optional<timespec> _serverMtime;
    PendingTimes _pendingTimes;
    static constexpr std::size_t MaxMissing = 10000;
    std::unordered_map<std::string, std::chrono::steady_clock::time_point> _missing;
    // The listing so far: when it began, and where it goes on.
    std::uint64_t _listedSince = 0;
    off_t _listedUpTo = -1;
    bool _childrenKnown = false;
    std::chrono::steady_clock::time_point _childrenKnownSince;
    std::uint64_t _serverLookups = 0;
    bool _kernelPagesStale = false;
    bool _openRefused = false;
    std::chrono::steady_clock::time_point _lastUse;
    // Server: open listings (NoteListing).
    mutable int _listings = 0;
    // Block index -> its pending jobs when it was dropped (TakeStaleFetch).
    std::unordered_map<size_t, std::size_t> _staleFetches;
    // Blocks on their way to the cache file -> their last ExtractBlock.
    std::unordered_map<size_t, std::uint64_t> _evicting;
    std::uint64_t _lastEviction = 0;
    // Blocks another thread writes to the cache file now (BeginStore).
    std::set<std::size_t> _storing;
    std::set<std::size_t> _diskBlocks;
    // First and last block of the reads of the cache file (PinDisk).
    using DiskRead = std::pair<std::size_t, std::size_t>;
    std::vector<std::weak_ptr<const DiskRead>> _diskReads;
    std::atomic<std::chrono::steady_clock::time_point> _lastDataUse;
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
    // Where the last read ended (NoteRead).
    off_t _readEnd = 0;
    std::size_t _readAhead = MinReadAhead;
    // The first block whose wait widens it.
    std::size_t _widenFrom = MinReadAhead;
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
