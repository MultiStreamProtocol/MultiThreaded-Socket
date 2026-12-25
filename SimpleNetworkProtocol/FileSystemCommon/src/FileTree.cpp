#include "FileTree.hpp"

#include <algorithm>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <random>
#include <set>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <utility>
#include <vector>

#include "FileCache/FileCache.hpp"
#include "Inode.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "NativeFile.hpp"
#include "PayloadParts.hpp"

#define TRACER() TRACE_LOGGER() << "[FileTree] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::FileSystem {

FileTree::FileTree(std::filesystem::path&& name, std::filesystem::path&& cacheFolder)
    : _cacheFolder(std::move(cacheFolder))
    , _fileCache(std::make_unique<FileCache::FileCache>())
    // In a file, so there is nothing in it and nothing can be created there.
    , _goneDirectory(std::make_shared<Leaf>(std::filesystem::path("/proc/self/stat/gone"), std::filesystem::file_type::directory, 0, nullptr))
    , _root(std::make_shared<Leaf>(std::move(name), std::filesystem::file_type::directory, 0, nullptr))
{
    _goneDirectory->SetTree(this);
    _root->SetTree(this);
}

namespace {
    // Walk the subtree rooted at `root` and point every Leaf's _tree at `tree`.
    // Used by FileTree's move ctor/assignment: children copy _tree from their
    // parent at AddChild time, so after a move the descendants still reference
    // the moved-from FileTree. Without this rebind, any RegisterLeaf/
    // UnregisterLeaf from a non-root Leaf would land on the empty moved-from
    // index.
    void RebindSubtreeTree(Leaf& root, FileTree* tree) noexcept
    {
        std::vector<Leaf*> queue { &root };
        while (!queue.empty()) {
            Leaf* current = queue.back();
            queue.pop_back();
            current->SetTree(tree);
            for (const auto& [name, child] : current->GetChildren()) {
                queue.push_back(child.get());
            }
        }
    }
} // namespace

FileTree::FileTree(FileTree&& that) noexcept
    : _metadataLifetime(that._metadataLifetime.load())
    , _dataLifetime(that._dataLifetime.load())
    , _diskLimit(that._diskLimit.load())
    , _diskUsage(that._diskUsage.load())
    , _leavesByUse(std::move(that._leavesByUse))
    , _trackedLeaves(that._trackedLeaves.load())
    , _serverForgets(std::move(that._serverForgets))
    , _orphanPackets(std::move(that._orphanPackets))
    , _ownChanges(std::move(that._ownChanges))
    , _cacheFolder(std::move(that._cacheFolder))
    , _fileCache(std::move(that._fileCache))
    , _serverInodeIndex(std::move(that._serverInodeIndex))
    , _goneDirectory(std::move(that._goneDirectory))
    , _root(std::move(that._root))
    , _detachedLeaves(std::move(that._detachedLeaves))
    , _fileHandles(std::move(that._fileHandles))
    , _cachePerShard(std::move(that._cachePerShard))
    , _grandTotalCachedPackets(that._grandTotalCachedPackets.load())
    , _remoteFileHandleRegistry(std::move(that._remoteFileHandleRegistry))
{
    for (const auto& shard : _cachePerShard) {
        PublishOldest(shard);
    }
    if (_goneDirectory != nullptr) {
        _goneDirectory->SetTree(this);
    }
    if (_root != nullptr) {
        RebindSubtreeTree(*_root, this);
    }
    for (const auto& [key, leaf] : _detachedLeaves) {
        RebindSubtreeTree(*leaf, this);
    }
}

FileTree& FileTree::operator=(FileTree&& that) noexcept
{
    if (this == &that) {
        return *this;
    }
    _serverInodeIndex = std::move(that._serverInodeIndex);
    _root = std::move(that._root);
    _cacheFolder = std::move(that._cacheFolder);
    _cachePerShard = std::move(that._cachePerShard);
    for (const auto& shard : _cachePerShard) {
        PublishOldest(shard);
    }
    _grandTotalCachedPackets = that._grandTotalCachedPackets.load();
    _fileCache = std::move(that._fileCache);
    _remoteFileHandleRegistry = std::move(that._remoteFileHandleRegistry);
    _metadataLifetime = that._metadataLifetime.load();
    _dataLifetime = that._dataLifetime.load();
    _diskLimit = that._diskLimit.load();
    _diskUsage = that._diskUsage.load();
    _leavesByUse = std::move(that._leavesByUse);
    _trackedLeaves = that._trackedLeaves.load();
    _serverForgets = std::move(that._serverForgets);
    _orphanPackets = std::move(that._orphanPackets);
    _sentRequests = std::move(that._sentRequests);
    _openFiles = std::move(that._openFiles);
    _serverBoot = std::move(that._serverBoot);
    _nextServerInode = that._nextServerInode;
    _issuedLeaves = std::move(that._issuedLeaves);
    _issuedLeavesToSweep = that._issuedLeavesToSweep;
    _staleLeaf = std::move(that._staleLeaf);
    if (_staleLeaf != nullptr) {
        _staleLeaf->SetTree(this);
    }
    _ownChanges = std::move(that._ownChanges);
    _detachedLeaves = std::move(that._detachedLeaves);
    _fileHandles = std::move(that._fileHandles);
    // Swapped: Leaves this tree had until now may still have it for a parent.
    std::swap(_goneDirectory, that._goneDirectory);
    if (_goneDirectory != nullptr) {
        _goneDirectory->SetTree(this);
    }
    if (that._goneDirectory != nullptr) {
        that._goneDirectory->SetTree(&that);
    }
    if (_root != nullptr) {
        RebindSubtreeTree(*_root, this);
    }
    for (const auto& [key, leaf] : _detachedLeaves) {
        RebindSubtreeTree(*leaf, this);
    }
    return *this;
}

namespace {
    // Where a run of the server begins to count its IDs: above every address, so
    // they do not meet those of Leaves without an ID (RegisterLeaf), and apart
    // from the IDs of other runs.
    std::uint64_t RandomEpoch()
    {
        constexpr std::uint64_t AboveAddresses = 1ULL << 62U;
        constexpr std::uint64_t Epochs = 1ULL << 30U;
        return AboveAddresses | (std::random_device {}() % Epochs) << 32U | 1U;
    }
} // namespace

FileTree::~FileTree()
{
    // Safety net for shutdown: if FUSE forgets arrived after the scheduler
    // was already torn down, their ReleaseLeafRefJobs never ran and the
    // matching _selfPin'd Leaves would still hold themselves alive. Walk
    // the tree and force the pins down so the cascading shared_ptr
    // destruction frees everything.
    // Leaves that left the tree are not under the root.
    for (const auto& [key, leaf] : _detachedLeaves) {
        leaf->DropPinsRecursively();
    }
    _detachedLeaves.clear();
    if (_root != nullptr) {
        _root->DropPinsRecursively();
    }
    if (_staleLeaf != nullptr) {
        _staleLeaf->DropPinsRecursively();
    }
}

bool FileTree::NoteServerBoot(std::string&& boot)
{
    const std::string last = std::exchange(_serverBoot, std::move(boot));
    return !last.empty() && last != _serverBoot;
}

void FileTree::DropServerForgets()
{
    _serverForgets.clear();
    _moreToDrop = _moreUnusedLeaves;
}

std::uint64_t FileTree::IssueServerInode(Leaf& leaf)
{
    if (!leaf.HasServerInode()) {
        if (_nextServerInode == 0) {
            _nextServerInode = RandomEpoch();
        }
        ReclaimServerInode(leaf, _nextServerInode++);
    }
    return leaf.GetServerInode();
}

void FileTree::ReclaimServerInode(Leaf& leaf, std::uint64_t serverInode)
{
    leaf.SetServerInode(serverInode);
    if (_issuedLeaves.size() >= _issuedLeavesToSweep) {
        std::erase_if(_issuedLeaves, [](const auto& issued) { return issued.second.expired(); });
        _issuedLeavesToSweep = std::max(MinIssuedLeavesToSweep, _issuedLeaves.size() * 2);
    }
    _issuedLeaves.insert_or_assign(serverInode, leaf.weak_from_this());
}

void FileTree::NoteFileId(Leaf& leaf, const struct stat& status)
{
    const Leaf::FileId fileId { status.st_dev, status.st_ino };
    if (leaf.GetType() == std::filesystem::file_type::directory || leaf.IsDetached() || leaf.GetFileId() == fileId) {
        return;
    }
    ForgetFileId(leaf);
    leaf.SetFileId(fileId);
    _files.insert_or_assign(fileId, leaf.weak_from_this());
}

void FileTree::ForgetFileId(Leaf& leaf)
{
    if (!leaf.GetFileId()) {
        return;
    }
    if (const auto entry = _files.find(*leaf.GetFileId()); entry != _files.end()) {
        if (const auto known = entry->second.lock(); known == nullptr || known.get() == &leaf) {
            _files.erase(entry);
        }
    }
    leaf.SetFileId(std::nullopt);
}

std::shared_ptr<Leaf> FileTree::FindFile(const Leaf::FileId& fileId, std::filesystem::file_type type) const
{
    const auto entry = _files.find(fileId);
    const auto leaf = entry != _files.end() ? entry->second.lock() : nullptr;
    if (leaf == nullptr || leaf->IsDetached() || leaf->GetType() != type) {
        return nullptr;
    }
    // The file may be gone while nobody watched, and its inode used again.
    struct stat status {};
    const bool same = lstat(leaf->GetFullPath().c_str(), &status) == 0 && Leaf::FileId { status.st_dev, status.st_ino } == fileId;
    return same ? leaf : nullptr;
}

Leaf& FileTree::BindEntry(Leaf& parent, const std::string& name, const struct stat& status, std::filesystem::file_type type, bool replace)
{
    const Leaf::FileId fileId { status.st_dev, status.st_ino };
    auto child = parent.FindChild(name);
    if (child != nullptr && child->GetFileId() == fileId && child->GetType() == type && !replace) {
        return *child;
    }
    // Something else may have taken the name while nobody watched. A Leaf with
    // other names is theirs.
    if (child != nullptr && (replace || child->GetType() != type || (child->HasOtherNames() && child->GetFileId()))) {
        parent.RemoveChild(name);
        child = nullptr;
    }
    // One the client knows, of which this server has not seen the file yet,
    // stays what it is for the client.
    const bool free = child == nullptr || child->GetFileId() || child->GetNlookup() == 0;
    if (const auto known = free && type != std::filesystem::file_type::directory ? FindFile(fileId, type) : nullptr; known != nullptr) {
        parent.AddLink(name, known);
        return *known;
    }
    const std::uintmax_t size = type == std::filesystem::file_type::regular ? static_cast<std::uintmax_t>(status.st_size) : 0;
    Leaf& leaf = child != nullptr ? *child : parent.AddChild(std::filesystem::path(name), type, size);
    NoteFileId(leaf, status);
    return leaf;
}

std::shared_ptr<Leaf> FileTree::FindIssuedLeaf(std::uint64_t serverInode) const
{
    const auto issued = _issuedLeaves.find(serverInode);
    return issued != _issuedLeaves.end() ? issued->second.lock() : nullptr;
}

void FileTree::AddServerInodeAlias(Leaf& leaf, std::uint64_t serverInode)
{
    _issuedLeaves.insert_or_assign(serverInode, leaf.weak_from_this());
}

std::uint64_t FileTree::FirstClientInode()
{
    constexpr std::uint64_t ClientInodeBit = 1ULL << 63U;
    constexpr std::uint64_t Epochs = 1ULL << 31U;
    return ClientInodeBit | (std::random_device {}() % Epochs) << 32U | 1U;
}

void FileTree::ReplaceServerInode(Leaf& leaf, std::uint64_t serverInode)
{
    for (auto& [remoteFile, file] : _openFiles) {
        if (file.serverInode == leaf.GetServerInode()) {
            file.serverInode = serverInode;
        }
    }
    leaf.SetServerInode(serverInode);
}

void FileTree::NoteNameChanged(const Leaf& directory, const std::string& name)
{
    if (const auto changing = _changingNames.find({ &directory, name }); changing != _changingNames.end() && --changing->second == 0) {
        _changingNames.erase(changing);
    }
}

Leaf& FileTree::GetStaleLeaf()
{
    if (_staleLeaf == nullptr) {
        // The parent is a file, so nothing can be created there either.
        _staleLeaf = std::make_shared<Leaf>(std::filesystem::path("/proc/self/stat/stale"), std::filesystem::file_type::regular, 0, nullptr);
        _staleLeaf->SetTree(this);
    }
    return *_staleLeaf;
}

void FileTree::ForgetClient()
{
    _remoteFileHandleRegistry->Clear();
    std::vector<std::shared_ptr<Leaf>> leaves;
    while (!_root->GetChildren().empty()) {
        const auto [name, leaf] = *_root->GetChildren().begin();
        leaves.push_back(leaf);
        _root->RemoveChild(name);
    }
    // From the end: what is in a directory lets it go first.
    for (std::size_t i = 0; i < leaves.size(); ++i) {
        const auto leaf = leaves[i];
        for (const auto& [name, child] : leaf->GetChildren()) {
            leaves.push_back(child);
        }
        UnwatchDirectory(*leaf);
        if (leaf->GetNlookup() > 0) {
            leaf->ReleaseRef(leaf->GetNlookup());
        }
    }
    UnwatchDirectory(*_root);
    // Unlinked files the client had open.
    for (const auto& [serverInode, issued] : _issuedLeaves) {
        if (const auto leaf = issued.lock(); leaf != nullptr && leaf != _root && leaf->GetNlookup() > 0) {
            leaf->ReleaseRef(leaf->GetNlookup());
        }
    }
    _issuedLeaves.clear();
}

void FileTree::SetRoot(std::shared_ptr<Leaf> root) noexcept
{
    _root = std::move(root);
    if (_root != nullptr) {
        _root->SetTree(this);
    }
}

Leaf& FileTree::GetRoot()
{
    return *_root;
}

std::filesystem::path FileTree::GetCacheFolder() const
{
    return _cacheFolder;
}

FileTree FileTree::GetTestFileTree()
{
    FileTree tree("/tmp/test", "/tmp/test/cache");

    auto& root = tree.GetRoot();

    auto& folder1 = root.AddChild("folder1", std::filesystem::file_type::directory, 0);

    folder1.AddChild("file1", std::filesystem::file_type::regular, 100);

    auto& folder2 = root.AddChild("folder2", std::filesystem::file_type::directory, 0);

    folder2.AddChild("file2", std::filesystem::file_type::regular, 200);
    return tree;
}

void FileTree::Scan()
{
    Scan(_root->GetFullPath(), *_root);
}

FileCache::BufferView FileTree::GetData(std::uint64_t inode, off_t offset, size_t size) const
{
    const auto& leaf = inode == RootInode ? *_root : *(reinterpret_cast<const Leaf*>(inode)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
    const auto* blocks = leaf.FindBlocks();
    return blocks != nullptr ? blocks->GetData(offset, size) : FileCache::BufferView {};
}

FileTree::Data FileTree::AddData(std::uint64_t inode, off_t offset, size_t size, Data&& data)
{
    const int packetsNumber = static_cast<int>(data.size());
    auto& leaf = inode == RootInode ? GetRoot() : *(reinterpret_cast<Leaf*>(inode)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
    auto freePackets = leaf.Blocks().AddData(offset, size, std::move(data));
    const int added = packetsNumber - static_cast<int>(freePackets.size());
    auto& shard = _cachePerShard.at(ShardForInode(inode));
    const auto entry = GetCachedLeaf(shard, leaf);
    SetCached(shard, entry, entry->second.packets + added, entry->second.onDisk);
    _grandTotalCachedPackets.fetch_add(added, std::memory_order_relaxed);

    return freePackets;
}

Leaf& FileTree::GetLeaf(std::uint64_t inode)
{
    return inode == RootInode ? GetRoot() : *(reinterpret_cast<Leaf*>(inode)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
}

void FileTree::UncountCachedPackets(std::uint64_t inode, size_t packets)
{
    if (packets == 0) {
        return;
    }
    auto& shard = _cachePerShard.at(ShardForInode(inode));
    const auto entry = shard.leaves.find(inode);
    assert(entry != shard.leaves.end());
    if (entry == shard.leaves.end()) {
        return;
    }
    assert(std::cmp_greater_equal(entry->second.packets, packets));
    SetCached(shard, entry, entry->second.packets - static_cast<int>(packets), entry->second.onDisk);
    _grandTotalCachedPackets.fetch_sub(static_cast<int>(packets), std::memory_order_relaxed);
}

void FileTree::ReturnOrphanPackets(Data&& data)
{
    if (data.empty() || _orphanPackets == nullptr) {
        return;
    }
    const std::scoped_lock lock(_orphanPackets->mutex);
    _orphanPackets->data.splice(std::move(data));
}

FileTree::Data FileTree::TakeOrphanPackets()
{
    Data data;
    if (_orphanPackets != nullptr) {
        const std::scoped_lock lock(_orphanPackets->mutex);
        data.swap(_orphanPackets->data);
    }
    return data;
}

FileTree::Data FileTree::InvalidateData(std::uint64_t inode)
{
    if (inode == RootInode) {
        // Has no data, and its inode is not its address: the shard would be wrong.
        return {};
    }
    auto& leaf = GetLeaf(inode);
    if (leaf.FindBlocks() == nullptr) {
        return {};
    }
    auto freePackets = leaf.Blocks().InvalidateDataCache();
    UncountCachedPackets(inode, freePackets.size());
    DropCacheFile(leaf);
    return freePackets;
}

FileTree::Data FileTree::ResizeData(std::uint64_t inode, std::uintmax_t size)
{
    auto freePackets = GetLeaf(inode).Resize(size);
    UncountCachedPackets(inode, freePackets.size());
    return freePackets;
}

FileTree::Data FileTree::TruncateData(std::uint64_t inode, std::uintmax_t size)
{
    auto freePackets = GetLeaf(inode).Blocks().Truncate(size);
    UncountCachedPackets(inode, freePackets.size());
    return freePackets;
}

FileTree::Data FileTree::ApplyWriteToCache(std::uint64_t inode, off_t offset, const Protocol::PayloadParts& data)
{
    NoteDataUsed(inode, std::chrono::steady_clock::now());
    auto freePackets = GetLeaf(inode).Blocks().ApplyWriteToCache(offset, data);
    UncountCachedPackets(inode, freePackets.size());
    return freePackets;
}

FileTree::Data FileTree::FinishWrite(std::uint64_t inode, off_t offset, std::size_t length, bool failed, std::uintmax_t size)
{
    auto freePackets = GetLeaf(inode).Blocks().FinishWrite(offset, length, failed, size);
    UncountCachedPackets(inode, freePackets.size());
    return freePackets;
}

FileTree::Data FileTree::ReplaceRange(std::uint64_t inode, off_t offset, std::size_t length, std::uintmax_t size)
{
    auto freePackets = GetLeaf(inode).ReplaceRange(offset, length, size);
    UncountCachedPackets(inode, freePackets.size());
    return freePackets;
}

FileTree::Data FileTree::DropBlock(std::uint64_t inode, std::size_t blockIndex)
{
    auto* blocks = GetLeaf(inode).FindBlocks();
    if (blocks == nullptr) {
        return {};
    }
    auto freePackets = blocks->DropBlocks(blockIndex, blockIndex);
    UncountCachedPackets(inode, freePackets.size());
    return freePackets;
}

FreeData FileTree::GetFreeData(size_t shardIdx)
{
    // Packets of Leaves that died while cached: their counts are dropped
    // below, when their entries are found expired.
    auto orphans = TakeOrphanPackets();
    if (!orphans.empty()) {
        return { .inode = 0, .offset = 0, .size = 0, .data = std::move(orphans), .leaf = nullptr };
    }

    auto& shard = _cachePerShard.at(shardIdx);
    for (auto oldest = shard.inMemory.begin(); oldest != shard.inMemory.end();) {
        const std::uint64_t inode = oldest->second;
        // Before the entry changes: that may erase `oldest`.
        ++oldest;
        const auto entry = shard.leaves.find(inode);
        const std::shared_ptr<Leaf> leaf = entry->second.leaf.lock();
        if (leaf == nullptr) {
            // The Leaf is gone; ~Leaf returned its packets as orphans.
            _grandTotalCachedPackets.fetch_sub(entry->second.packets, std::memory_order_relaxed);
            ForgetCachedLeaf(shard, entry);
            continue;
        }

        auto& blocks = leaf->Blocks();
        // Retired ranges are out of every block, so ExtractBlock never reaches
        // them: hand their packets back here, or a Leaf that is not written to
        // again keeps them counted forever and stalls this shard's eviction.
        auto retired = blocks.TakeReleasedRetiredPackets();
        if (!retired.empty()) {
            UncountCachedPackets(inode, retired.size());
            return { .inode = inode, .offset = 0, .size = 0, .data = std::move(retired), .leaf = nullptr };
        }

        const size_t blockIndex = blocks.GetFirstBlockIndex();
        if (blockIndex == SIZE_MAX) {
            // Every block is being read, or only pinned retired ranges are
            // left: nothing to free yet.
            continue;
        }
        auto [offset, size, data, eviction] = blocks.ExtractBlock(blockIndex);
        UncountCachedPackets(inode, data.size());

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

bool FileTree::NeedsEviction() const
{
    return _grandTotalCachedPackets.load(std::memory_order_relaxed) > MaxCachePackets;
}

FileCache::FileCache& FileTree::GetFileCache()
{
    return *_fileCache;
}

void FileTree::Scan(const std::filesystem::path& directoryPath, Leaf& root) // NOLINT(misc-no-recursion)
{
    try {
        std::filesystem::directory_iterator itt(directoryPath);

        for (; itt != std::filesystem::directory_iterator(); itt++) {
            const std::filesystem::path& path = itt->path();
            if (itt->is_symlink()) {
                root.AddChild(path.filename(), std::filesystem::file_type::symlink, 0);
            } else if (std::filesystem::is_regular_file(path)) {
                root.AddChild(path.filename(), std::filesystem::file_type::regular, std::filesystem::file_size(path));

            } else if (std::filesystem::is_directory(path)) {
                auto& directory = root.AddChild(path.filename(), std::filesystem::file_type::directory, 0);
                Scan(path, directory);
            }
        }
    } catch (const std::filesystem::filesystem_error& e) {
        LOGGER() << "[FileTree] " << "Error: " << e.what();
        return;
    }
}

std::shared_ptr<Leaf> FileTree::FindLeafByServerInode(std::uint64_t serverInode)
{
    if (serverInode == _root->GetServerInode()) {
        return _root;
    }
    const auto entry = _serverInodeIndex.find(serverInode);
    if (entry == _serverInodeIndex.end()) {
        return nullptr;
    }
    // weak_ptr.lock() returns nullptr if the Leaf has been destroyed without
    // a matching UnregisterLeaf — defensive against stale index entries.
    return entry->second.lock();
}

void FileTree::RegisterLeaf(std::uint64_t serverInode, const std::shared_ptr<Leaf>& leaf)
{
    auto& slot = _serverInodeIndex[serverInode];
    const auto current = slot.lock();
    if (current != nullptr && current != leaf && current->HasServerInode() && !leaf->HasServerInode()) {
        return;
    }
    slot = leaf;
}

void FileTree::UnregisterLeaf(std::uint64_t serverInode, const Leaf& leaf)
{
    const auto entry = _serverInodeIndex.find(serverInode);
    if (entry == _serverInodeIndex.end()) {
        return;
    }
    const auto current = entry->second.lock();
    if (current == nullptr || current.get() == &leaf) {
        _serverInodeIndex.erase(entry);
    }
}

void FileTree::NoteDetached(const std::shared_ptr<const Leaf>& leaf)
{
    _detachedLeaves.insert_or_assign(leaf.get(), std::const_pointer_cast<Leaf>(leaf));
}

void FileTree::ForgetDetached(const Leaf& leaf)
{
    _detachedLeaves.erase(&leaf);
}

FileHandle* FileTree::NewFileHandle(RemoteFileId remoteFile, std::uint64_t failedWritesSeen)
{
    auto handle = std::make_unique<FileHandle>(FileHandle { .localFile = {}, .remoteFile = remoteFile, .failedWritesSeen = failedWritesSeen });
    auto* const key = handle.get();
    _fileHandles.emplace(key, std::move(handle));
    return key;
}

void FileTree::DeleteFileHandle(const FileHandle* handle)
{
    _fileHandles.erase(handle);
}

void FileTree::CancelAllPendingJobs()
{
    LOGGER() << "Cancelling pending jobs for all leaves";
    if (_root != nullptr) {
        _root->CancelAllPendingJobs();
    }
}

void FileTree::AddPendingTimes(const std::shared_ptr<Leaf>& leaf)
{
    _pendingTimes.push_back(leaf);
    _hasPendingTimes.store(true, std::memory_order_relaxed);
}

std::vector<std::shared_ptr<Leaf>> FileTree::TakePendingTimes()
{
    std::vector<std::shared_ptr<Leaf>> leaves;
    leaves.reserve(_pendingTimes.size());
    for (const auto& weak : _pendingTimes) {
        if (auto leaf = weak.lock(); leaf != nullptr && leaf->Client().HasPendingTimes()) {
            leaves.push_back(std::move(leaf));
        }
    }
    _pendingTimes.clear();
    _hasPendingTimes.store(false, std::memory_order_relaxed);
    return leaves;
}

void FileTree::NoteRequestSent(fuse_req_t request)
{
    NoteSetAttrSent(request, std::nullopt, false);
}

void FileTree::NoteOpenSent(fuse_req_t request, std::uint64_t failedWrites, std::uint64_t serverInode)
{
    _sentRequests.insert_or_assign(request, SentRequest { .changes = _changes, .truncate = std::nullopt, .setsMtime = false, .failedWrites = failedWrites, .offset = -1, .serverInode = serverInode, .done = NotOvertaking });
}

void FileTree::NoteSetAttrSent(fuse_req_t request, std::optional<std::uintmax_t> truncate, bool setsMtime)
{
    _sentRequests.insert_or_assign(request, SentRequest { .changes = _changes, .truncate = truncate, .setsMtime = setsMtime, .failedWrites = 0, .offset = -1, .serverInode = 0, .done = NotOvertaking });
}

void FileTree::InvalidateMetadata() noexcept
{
    _allChangedAt = NextChange();
    _metadataInvalidatedAt = std::chrono::steady_clock::now();
}

FileTree::SentRequest FileTree::TakeSentRequest(fuse_req_t request)
{
    const auto node = _sentRequests.extract(request);
    return node.empty() ? SentRequest {} : node.mapped();
}

bool FileTree::WatchDirectory(const Leaf& leaf)
{
    if (_directoryWatcher == nullptr || leaf.GetType() != std::filesystem::file_type::directory || _directoryWatcher->IsWatched(leaf.GetWatch())) {
        return false;
    }
    leaf.SetWatch(_directoryWatcher->Watch(leaf.GetFullPath()));
    return leaf.GetWatch() != IDirectoryWatcher::NotWatched;
}

void FileTree::UnwatchDirectory(const Leaf& leaf)
{
    if (_directoryWatcher != nullptr && leaf.GetWatch() != IDirectoryWatcher::NotWatched) {
        _directoryWatcher->Unwatch(leaf.GetWatch());
        leaf.SetWatch(IDirectoryWatcher::NotWatched);
    }
}

FileTree::CachedLeaves::iterator FileTree::GetCachedLeaf(CacheShard& shard, Leaf& leaf)
{
    const auto inode = reinterpret_cast<std::uint64_t>(&leaf); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    auto entry = shard.leaves.find(inode);
    if (entry != shard.leaves.end() && entry->second.leaf.lock().get() != &leaf) {
        // Left by a dead Leaf at the same address: its packets went to the
        // orphans, so stop counting them.
        _grandTotalCachedPackets.fetch_sub(entry->second.packets, std::memory_order_relaxed);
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

void FileTree::SetCached(CacheShard& shard, CachedLeaves::iterator entry, int packets, bool onDisk)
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

double FileTree::GetKernelTimeout() const noexcept
{
    constexpr double Longest = 1000.0;
    return std::min(Longest, std::chrono::duration<double>(GetMetadataLifetime()).count());
}

void FileTree::NoteDataUsed(std::uint64_t inode, std::chrono::steady_clock::time_point now)
{
    auto& leaf = GetLeaf(inode);
    leaf.SetLastDataUse(now);
    auto& shard = _cachePerShard.at(ShardForInode(inode));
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

void FileTree::PublishOldest(const CacheShard& shard) noexcept
{
    const auto index = static_cast<std::size_t>(&shard - _cachePerShard.data());
    const auto oldest = [](const UseOrder& order) { return order.empty() ? 0 : order.begin()->first.time_since_epoch().count(); };
    _oldestInMemory.at(index).store(oldest(shard.inMemory), std::memory_order_relaxed);
    _oldestOnDisk.at(index).store(oldest(shard.onDisk), std::memory_order_relaxed);
}

std::optional<std::size_t> FileTree::GetOldestShard(Store store, Shards skipped) const noexcept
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

std::uint64_t FileTree::InodeOfShard(std::size_t shardIdx) noexcept
{
    std::uint64_t inode = 0;
    while (ShardForInode(inode) != shardIdx) {
        ++inode;
    }
    return inode;
}

void FileTree::NoteBlockOnDisk(Leaf& leaf, std::size_t blockIndex)
{
    if (leaf.Blocks().AddDiskBlock(blockIndex)) {
        _diskUsage.fetch_add(static_cast<std::uint64_t>(Leaf::BlockSize), std::memory_order_relaxed);
    }
    auto& shard = _cachePerShard.at(ShardForInode(reinterpret_cast<std::uint64_t>(&leaf))); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    const auto entry = GetCachedLeaf(shard, leaf);
    SetCached(shard, entry, entry->second.packets, true);
}

void FileTree::NoteCacheFileRemoved(std::size_t blocks) noexcept
{
    _diskUsage.fetch_sub(blocks * static_cast<std::uint64_t>(Leaf::BlockSize), std::memory_order_relaxed);
}

void FileTree::DropCacheFile(Leaf& leaf)
{
    leaf.Blocks().RemoveCacheFile();
    auto& shard = _cachePerShard.at(ShardForInode(reinterpret_cast<std::uint64_t>(&leaf))); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    const auto entry = shard.leaves.find(reinterpret_cast<std::uint64_t>(&leaf)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    if (entry != shard.leaves.end() && entry->second.leaf.lock().get() == &leaf) {
        SetCached(shard, entry, entry->second.packets, false);
    }
}

bool FileTree::FreeDiskBlock(std::size_t shardIdx)
{
    auto& shard = _cachePerShard.at(shardIdx);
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
        const auto block = blocks.GetFirstFreeableDiskBlock();
        if (!block) {
            continue; // every block is being read
        }
        const auto file = _fileCache->GetFile(_cacheFolder / blocks.GetCachePath());
        if (blocks.GetDiskBlockCount() > 1 && file != nullptr) {
            const auto [offset, size] = blocks.GetDiskBlockHole(*block);
            if (file->PunchHole(offset, size)) {
                blocks.RemoveDiskBlock(*block);
                NoteCacheFileRemoved(1);
                return true;
            }
            LOGGER() << "[FileTree] " << "cannot free a part of a cache file, errno=" << errno << ", deleting it";
        }
        // The last block, or holes are not supported here: the whole file. A
        // reply that still reads it has it open.
        blocks.RemoveCacheFile();
        SetCached(shard, entry, entry->second.packets, false);
        return true;
    }
    return false;
}

FileTree::Data FileTree::DropUnused(std::size_t shardIdx, std::chrono::steady_clock::time_point now)
{
    auto& shard = _cachePerShard.at(shardIdx);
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
            _grandTotalCachedPackets.fetch_sub(entry->second.packets, std::memory_order_relaxed);
            ForgetCachedLeaf(shard, entry);
            continue;
        }
        freePackets.splice(InvalidateData(inode));
    }
    freePackets.splice(TakeOrphanPackets());
    return freePackets;
}

void FileTree::NoteUsed(Leaf& leaf, std::chrono::steady_clock::time_point now)
{
    if (leaf.GetParent() == nullptr || leaf.IsDetached()) {
        return;
    }
    if (auto node = _leavesByUse.extract({ leaf.GetLastUse(), &leaf }); !node.empty()) {
        node.value().first = now;
        _leavesByUse.insert(std::move(node));
    } else {
        _leavesByUse.emplace(now, &leaf);
        ++_trackedLeaves;
    }
    leaf.SetLastUse(now);
}

void FileTree::StopTracking(Leaf& leaf)
{
    if (_leavesByUse.erase({ leaf.GetLastUse(), &leaf }) != 0) {
        --_trackedLeaves;
    }
    if (leaf.GetNlookup() == 0) {
        QueueServerForget(leaf.GetServerInode(), leaf.TakeServerLookups());
    }
}

std::vector<std::uint64_t> FileTree::DropUnusedLeaves(std::chrono::steady_clock::time_point now)
{
    const auto usedBefore = now - GetMetadataLifetime();
    std::vector<Leaf*> usedData;
    std::vector<std::pair<int, Leaf*>> unused; // with the depth
    for (const auto& [lastUse, leaf] : _leavesByUse) {
        if (lastUse > usedBefore) {
            break;
        }
        // Reads and writes do not come through the main queue.
        if (leaf->GetLastDataUse() > usedBefore) {
            usedData.push_back(leaf);
            continue;
        }
        int depth = 0;
        for (const auto* parent = leaf->GetParent(); parent != nullptr; parent = parent->GetParent()) {
            ++depth;
        }
        unused.emplace_back(depth, leaf);
    }
    for (auto* leaf : usedData) {
        NoteUsed(*leaf, leaf->GetLastDataUse());
    }
    // What is in a directory goes before it, on the client and in the kernel.
    std::ranges::stable_sort(unused, std::ranges::greater {}, &std::pair<int, Leaf*>::first);

    std::vector<std::uint64_t> heldByKernel;
    std::size_t dropped = 0;
    _moreUnusedLeaves = false;
    for (const auto& [depth, leaf] : unused) {
        if (leaf->GetNlookup() > 0) {
            heldByKernel.push_back(reinterpret_cast<std::uint64_t>(leaf)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
            continue;
        }
        if (!leaf->GetChildren().empty() || leaf->Client().HasPendingTimes() || leaf->Client().HasWritesInFlight()) {
            continue;
        }
        if (dropped == MaxDroppedLeaves) {
            _moreUnusedLeaves = true;
            break;
        }
        ++dropped;
        for (const auto& [parent, name] : leaf->GetNames()) {
            // A name that is not there is no longer missing on the server.
            parent->SetChildrenKnown(false);
            parent->RemoveChild(name.native());
        }
    }
    _moreToDrop = _moreUnusedLeaves || !_serverForgets.empty();
    return heldByKernel;
}

void FileTree::QueueServerForget(std::uint64_t serverInode, std::uint64_t nlookup)
{
    if (nlookup > 0) {
        _serverForgets.push_back({ .serverInode = serverInode, .nlookup = nlookup });
        _moreToDrop = true;
    }
}

std::vector<FileTree::ServerForget> FileTree::TakeServerForgets(std::size_t limit)
{
    const auto count = static_cast<std::ptrdiff_t>(std::min(limit, _serverForgets.size()));
    std::vector<ServerForget> forgets(_serverForgets.end() - count, _serverForgets.end());
    _serverForgets.erase(_serverForgets.end() - count, _serverForgets.end());
    _moreToDrop = _moreUnusedLeaves || !_serverForgets.empty();
    return forgets;
}

void FileTree::ReleaseReferences(Leaf& leaf, std::uint64_t nlookup)
{
    if (&leaf == _staleLeaf.get()) {
        return;
    }
    std::vector<std::shared_ptr<Leaf>> released { leaf.shared_from_this() };
    leaf.ReleaseRef(nlookup);
    while (!released.empty()) {
        const auto current = std::move(released.back());
        released.pop_back();
        // A detached Leaf lives by its references only, and its parent may be gone.
        if (current->GetParent() == nullptr || current->IsDetached() || current->GetNlookup() != 0) {
            continue;
        }
        DropUnreferencedChildren(*current);
        if (!current->GetChildren().empty()) {
            continue;
        }
        for (const auto& [parent, name] : current->GetNames()) {
            if (!parent->IsListed()) {
                released.push_back(parent->shared_from_this());
                parent->RemoveChild(name.native());
            }
        }
    }
}

void FileTree::DropUnreferencedChildren(Leaf& directory)
{
    if (directory.IsListed()) {
        return;
    }
    std::vector<std::string> unreferenced;
    for (const auto& [name, child] : directory.GetChildren()) {
        if (child->GetNlookup() == 0 && child->GetChildren().empty()) {
            unreferenced.push_back(name);
        }
    }
    for (const auto& name : unreferenced) {
        directory.RemoveChild(name);
    }
}

} // namespace FastTransport::FileSystem
