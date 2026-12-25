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
    : _cache(std::make_unique<CacheIndex>(std::move(cacheFolder)))
    , _server(std::make_unique<ServerFiles>(*this))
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
    , _leavesByUse(std::move(that._leavesByUse))
    , _trackedLeaves(that._trackedLeaves.load())
    , _serverForgets(std::move(that._serverForgets))
    , _cache(std::move(that._cache))
    , _server(std::move(that._server))
    , _serverInodeIndex(std::move(that._serverInodeIndex))
    , _goneDirectory(std::move(that._goneDirectory))
    , _root(std::move(that._root))
    , _detachedLeaves(std::move(that._detachedLeaves))
    , _fileHandles(std::move(that._fileHandles))
{
    if (_server != nullptr) {
        _server->SetTree(*this);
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
    _cache = std::move(that._cache);
    _metadataLifetime = that._metadataLifetime.load();
    _leavesByUse = std::move(that._leavesByUse);
    _trackedLeaves = that._trackedLeaves.load();
    _serverForgets = std::move(that._serverForgets);
    _sentRequests = std::move(that._sentRequests);
    _openFiles = std::move(that._openFiles);
    _serverBoot = std::move(that._serverBoot);
    _server = std::move(that._server);
    if (_server != nullptr) {
        _server->SetTree(*this);
    }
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
    if (_server != nullptr) {
        _server->DropPins();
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

double FileTree::GetKernelTimeout() const noexcept
{
    constexpr double Longest = 1000.0;
    return std::min(Longest, std::chrono::duration<double>(GetMetadataLifetime()).count());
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

} // namespace FastTransport::FileSystem
