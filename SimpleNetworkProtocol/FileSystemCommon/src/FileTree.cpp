#include "FileTree.hpp"

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <filesystem>
#include <memory>
#include <mutex>
#include <sys/types.h>
#include <utility>

#include "FileCache/FileCache.hpp"
#include "Inode.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"

#define TRACER() TRACE_LOGGER() << "[FileTree] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::FileSystem {

FileTree::FileTree(std::filesystem::path&& name, std::filesystem::path&& cacheFolder)
    : _cacheFolder(std::move(cacheFolder))
    , _root(std::make_shared<Leaf>(std::move(name), std::filesystem::file_type::directory, 0, nullptr))
    , _fileCache(std::make_unique<FileCache::FileCache>())
{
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
    : _metadataLifetime(that._metadataLifetime)
    , _orphanPackets(std::move(that._orphanPackets))
    , _ownChanges(std::move(that._ownChanges))
    , _cacheFolder(std::move(that._cacheFolder))
    , _serverInodeIndex(std::move(that._serverInodeIndex))
    , _root(std::move(that._root))
    , _cachePerShard(std::move(that._cachePerShard))
    , _grandTotalCachedPackets(that._grandTotalCachedPackets.load())
    , _fileCache(std::move(that._fileCache))
    , _remoteFileHandleRegistry(std::move(that._remoteFileHandleRegistry))
{
    if (_root != nullptr) {
        RebindSubtreeTree(*_root, this);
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
    _grandTotalCachedPackets = that._grandTotalCachedPackets.load();
    _fileCache = std::move(that._fileCache);
    _remoteFileHandleRegistry = std::move(that._remoteFileHandleRegistry);
    _metadataLifetime = that._metadataLifetime;
    _orphanPackets = std::move(that._orphanPackets);
    _ownChanges = std::move(that._ownChanges);
    if (_root != nullptr) {
        RebindSubtreeTree(*_root, this);
    }
    return *this;
}

FileTree::~FileTree()
{
    // Safety net for shutdown: if FUSE forgets arrived after the scheduler
    // was already torn down, their ReleaseLeafRefJobs never ran and the
    // matching _selfPin'd Leaves would still hold themselves alive. Walk
    // the tree and force the pins down so the cascading shared_ptr
    // destruction frees everything.
    if (_root != nullptr) {
        _root->DropPinsRecursively();
    }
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
    return leaf.GetData(offset, size);
}

FileTree::Data FileTree::AddData(std::uint64_t inode, off_t offset, size_t size, Data&& data)
{
    const int packetsNumber = static_cast<int>(data.size());
    auto& leaf = inode == RootInode ? GetRoot() : *(reinterpret_cast<Leaf*>(inode)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
    auto freePackets = leaf.AddData(offset, size, std::move(data));
    const int added = packetsNumber - static_cast<int>(freePackets.size());
    auto& entry = _cachePerShard.at(ShardForInode(inode))[inode];
    if (entry.leaf.lock().get() != &leaf) {
        // New entry, or one left by a dead Leaf at the same address: its
        // packets went to the orphans, so stop counting them.
        _grandTotalCachedPackets.fetch_sub(entry.packets, std::memory_order_relaxed);
        entry = { .leaf = leaf.shared_from_this(), .packets = 0 };
    }
    entry.packets += added;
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
    auto& shardCache = _cachePerShard.at(ShardForInode(inode));
    auto entry = shardCache.find(inode);
    assert(entry != shardCache.end());
    if (entry == shardCache.end()) {
        return;
    }
    entry->second.packets -= static_cast<int>(packets);
    assert(entry->second.packets >= 0);
    if (entry->second.packets <= 0) {
        shardCache.erase(entry);
    }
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
    auto freePackets = GetLeaf(inode).InvalidateDataCache();
    UncountCachedPackets(inode, freePackets.size());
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
    auto freePackets = GetLeaf(inode).Truncate(size);
    UncountCachedPackets(inode, freePackets.size());
    return freePackets;
}

FileTree::Data FileTree::ApplyWriteToCache(std::uint64_t inode, off_t offset, std::span<const std::byte> data)
{
    auto freePackets = GetLeaf(inode).ApplyWriteToCache(offset, data);
    UncountCachedPackets(inode, freePackets.size());
    return freePackets;
}

FileTree::Data FileTree::FinishWrite(std::uint64_t inode, off_t offset, std::size_t length, bool failed, std::uintmax_t size)
{
    auto freePackets = GetLeaf(inode).FinishWrite(offset, length, failed, size);
    UncountCachedPackets(inode, freePackets.size());
    return freePackets;
}

FileTree::Data FileTree::DropBlock(std::uint64_t inode, std::size_t blockIndex)
{
    auto freePackets = GetLeaf(inode).DropBlocks(blockIndex, blockIndex);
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

    auto& shardCache = _cachePerShard.at(shardIdx);
    while (!shardCache.empty()) {
        auto entry = shardCache.begin();
        const std::uint64_t inode = entry->first;
        const std::shared_ptr<Leaf> leaf = entry->second.leaf.lock();
        const auto forget = [&] {
            _grandTotalCachedPackets.fetch_sub(entry->second.packets, std::memory_order_relaxed);
            shardCache.erase(entry);
        };
        if (leaf == nullptr) {
            // The Leaf is gone; ~Leaf returned its packets as orphans.
            forget();
            continue;
        }
        const auto uncount = [&](size_t packets) {
            const int extracted = static_cast<int>(packets);
            entry->second.packets -= extracted;
            assert(entry->second.packets >= 0);
            _grandTotalCachedPackets.fetch_sub(extracted, std::memory_order_relaxed);
            if (entry->second.packets <= 0) {
                forget();
            }
        };

        // Retired ranges are out of every block, so ExtractBlock never reaches
        // them: hand their packets back here, or a Leaf that is not written to
        // again keeps them counted forever and stalls this shard's eviction.
        auto retired = leaf->TakeReleasedRetiredPackets();
        if (!retired.empty()) {
            uncount(retired.size());
            return { .inode = inode, .offset = 0, .size = 0, .data = std::move(retired), .leaf = nullptr };
        }

        const size_t blockIndex = leaf->GetFirstBlockIndex();
        if (blockIndex == SIZE_MAX) {
            // Only pinned retired ranges are left: nothing to free yet.
            return {};
        }
        auto [offset, contiguousSize, data] = leaf->ExtractBlock(blockIndex);
        uncount(data.size());

        // Block status is all-or-nothing, so only a block held as one run covering
        // all of it can go to disk. Anything else is just dropped (size 0) and will
        // be fetched again when read.
        const size_t blockStart = blockIndex * static_cast<size_t>(Leaf::BlockSize);
        const size_t blockSize = static_cast<size_t>(std::min(Leaf::BlockSize, static_cast<ssize_t>(leaf->GetSize()) - static_cast<ssize_t>(blockStart)));
        const bool complete = std::cmp_equal(offset, blockStart) && contiguousSize >= blockSize;
        if (!complete) {
            (void)leaf->FinishEviction(blockIndex); // not written to disk
        }
        return { .inode = inode, .offset = offset, .size = complete ? blockSize : 0, .data = std::move(data), .leaf = complete ? leaf : nullptr };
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
            if (std::filesystem::is_regular_file(path)) {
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
    auto entry = _serverInodeIndex.find(serverInode);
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
    auto entry = _serverInodeIndex.find(serverInode);
    if (entry == _serverInodeIndex.end()) {
        return;
    }
    const auto current = entry->second.lock();
    if (current == nullptr || current.get() == &leaf) {
        _serverInodeIndex.erase(entry);
    }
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
        if (auto leaf = weak.lock(); leaf != nullptr && leaf->HasPendingTimes()) {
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

void FileTree::NoteSetAttrSent(fuse_req_t request, std::optional<std::uintmax_t> truncate, bool setsMtime)
{
    _sentRequests.insert_or_assign(request, SentRequest { .changes = _changes, .truncate = truncate, .setsMtime = setsMtime });
}

void FileTree::InvalidateMetadata() noexcept
{
    _allChangedAt = NextChange();
    _metadataInvalidatedAt = std::chrono::steady_clock::now();
}

FileTree::SentRequest FileTree::TakeSentRequest(fuse_req_t request)
{
    auto node = _sentRequests.extract(request);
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

} // namespace FastTransport::FileSystem
