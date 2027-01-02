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
    , _session(std::make_unique<ClientSession>())
{
    _goneDirectory->SetTree(this);
    _root->SetTree(this);
}

FileTree::~FileTree()
{
    // Safety net for shutdown: if FUSE forgets arrived after the scheduler
    // was already torn down, their RequestForgetMultiJobs never ran and the
    // matching _selfPin'd Leaves would still hold themselves alive. Walk
    // the tree and force the pins down so the cascading shared_ptr
    // destruction frees everything.
    // Leaves that left the tree are not under the root.
    for (const auto& [key, leaf] : _detachedLeaves) {
        leaf->DropPinsRecursively();
    }
    _detachedLeaves.clear();
    _root->DropPinsRecursively();
    _server->DropPins();
}

void FileTree::DropServerForgets()
{
    _serverForgets.clear();
    _moreToDrop = _moreUnusedLeaves;
}

Leaf& FileTree::GetRoot()
{
    return *_root;
}

FileCache::BufferView FileTree::GetData(std::uint64_t inode, off_t offset, size_t size) const
{
    const auto& leaf = inode == RootInode ? *_root : *(reinterpret_cast<const Leaf*>(inode)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
    const auto* blocks = leaf.FindBlocks();
    return blocks != nullptr ? blocks->GetData(offset, size) : FileCache::BufferView {};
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

void FileTree::CancelAllPendingJobs()
{
    LOGGER() << "Cancelling pending jobs for all leaves";
    if (_root != nullptr) {
        _root->CancelAllPendingJobs();
    }
    for (const auto& [key, leaf] : _detachedLeaves) {
        leaf->CancelAllPendingJobs();
    }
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
            parent->Directory().SetChildrenKnown(false);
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
