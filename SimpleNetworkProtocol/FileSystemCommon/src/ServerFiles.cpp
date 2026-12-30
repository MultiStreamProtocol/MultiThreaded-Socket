#include "ServerFiles.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <sys/stat.h>
#include <utility>
#include <vector>

#include "FileTree.hpp"
#include "IDirectoryWatcher.hpp"
#include "Leaf.hpp"

namespace FastTransport::FileSystem {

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

ServerFiles::ServerFiles(FileTree& tree)
    : _tree(tree)
{
}

void ServerFiles::SetTree(FileTree& tree) noexcept
{
    _tree = tree;
    if (_staleLeaf != nullptr) {
        _staleLeaf->SetTree(&tree);
    }
}

void ServerFiles::DropPins()
{
    if (_staleLeaf != nullptr) {
        _staleLeaf->DropPinsRecursively();
    }
}

std::uint64_t ServerFiles::IssueServerInode(Leaf& leaf)
{
    if (!leaf.HasServerInode()) {
        if (_nextServerInode == 0) {
            _nextServerInode = RandomEpoch();
        }
        ReclaimServerInode(leaf, _nextServerInode++);
    }
    return leaf.GetServerInode();
}

void ServerFiles::ReclaimServerInode(Leaf& leaf, std::uint64_t serverInode)
{
    leaf.SetServerInode(serverInode);
    if (_issuedLeaves.size() >= _issuedLeavesToSweep) {
        std::erase_if(_issuedLeaves, [](const auto& issued) { return issued.second.expired(); });
        _issuedLeavesToSweep = std::max(MinIssuedLeavesToSweep, _issuedLeaves.size() * 2);
    }
    _issuedLeaves.insert_or_assign(serverInode, leaf.weak_from_this());
}

void ServerFiles::AddServerInodeAlias(Leaf& leaf, std::uint64_t serverInode)
{
    _issuedLeaves.insert_or_assign(serverInode, leaf.weak_from_this());
}

std::shared_ptr<Leaf> ServerFiles::FindIssuedLeaf(std::uint64_t serverInode) const
{
    const auto issued = _issuedLeaves.find(serverInode);
    return issued != _issuedLeaves.end() ? issued->second.lock() : nullptr;
}

Leaf& ServerFiles::GetStaleLeaf()
{
    if (_staleLeaf == nullptr) {
        // The parent is a file, so nothing can be created there either.
        _staleLeaf = std::make_shared<Leaf>(std::filesystem::path("/proc/self/stat/stale"), std::filesystem::file_type::regular, 0, nullptr);
        _staleLeaf->SetTree(&_tree.get());
    }
    return *_staleLeaf;
}

void ServerFiles::NoteFileId(Leaf& leaf, const struct stat& status)
{
    const ServerFileState::FileId fileId { status.st_dev, status.st_ino };
    if (leaf.GetType() == std::filesystem::file_type::directory || leaf.IsDetached() || leaf.Server().GetFileId() == fileId) {
        return;
    }
    ForgetFileId(leaf);
    leaf.Server().SetFileId(fileId);
    _files.insert_or_assign(fileId, leaf.weak_from_this());
}

void ServerFiles::ForgetFileId(Leaf& leaf)
{
    if (!leaf.Server().GetFileId()) {
        return;
    }
    if (const auto entry = _files.find(*leaf.Server().GetFileId()); entry != _files.end()) {
        if (const auto known = entry->second.lock(); known == nullptr || known.get() == &leaf) {
            _files.erase(entry);
        }
    }
    leaf.Server().SetFileId(std::nullopt);
}

std::shared_ptr<Leaf> ServerFiles::FindFile(const ServerFileState::FileId& fileId, std::filesystem::file_type type) const
{
    const auto entry = _files.find(fileId);
    const auto leaf = entry != _files.end() ? entry->second.lock() : nullptr;
    if (leaf == nullptr || leaf->IsDetached() || leaf->GetType() != type) {
        return nullptr;
    }
    // The file may be gone while nobody watched, and its inode used again.
    struct stat status {};
    const bool same = lstat(leaf->GetFullPath().c_str(), &status) == 0 && ServerFileState::FileId { status.st_dev, status.st_ino } == fileId;
    return same ? leaf : nullptr;
}

Leaf& ServerFiles::BindEntry(Leaf& parent, const std::string& name, const struct stat& status, std::filesystem::file_type type, bool replace)
{
    const ServerFileState::FileId fileId { status.st_dev, status.st_ino };
    auto child = parent.FindChild(name);
    if (child != nullptr && child->Server().GetFileId() == fileId && child->GetType() == type && !replace) {
        return *child;
    }
    // Something else may have taken the name while nobody watched. A Leaf with
    // other names is theirs.
    if (child != nullptr && (replace || child->GetType() != type || (child->HasOtherNames() && child->Server().GetFileId()))) {
        parent.RemoveChild(name);
        child = nullptr;
    }
    // One the client knows, of which this server has not seen the file yet,
    // stays what it is for the client.
    const bool free = child == nullptr || child->Server().GetFileId() || child->GetNlookup() == 0;
    if (const auto known = free && type != std::filesystem::file_type::directory ? FindFile(fileId, type) : nullptr; known != nullptr) {
        parent.AddLink(name, known);
        return *known;
    }
    const std::uintmax_t size = type == std::filesystem::file_type::regular ? static_cast<std::uintmax_t>(status.st_size) : 0;
    Leaf& leaf = child != nullptr ? *child : parent.AddChild(std::filesystem::path(name), type, size);
    NoteFileId(leaf, status);
    return leaf;
}

bool ServerFiles::WatchDirectory(const Leaf& leaf)
{
    if (_directoryWatcher == nullptr || leaf.GetType() != std::filesystem::file_type::directory || _directoryWatcher->IsWatched(leaf.Server().GetWatch())) {
        return false;
    }
    leaf.Server().SetWatch(_directoryWatcher->Watch(leaf.GetFullPath()));
    return leaf.Server().GetWatch() != IDirectoryWatcher::NotWatched;
}

void ServerFiles::UnwatchDirectory(const Leaf& leaf)
{
    if (_directoryWatcher != nullptr && leaf.Server().GetWatch() != IDirectoryWatcher::NotWatched) {
        _directoryWatcher->Unwatch(leaf.Server().GetWatch());
        leaf.Server().SetWatch(IDirectoryWatcher::NotWatched);
    }
}

void ServerFiles::ReleaseReferences(Leaf& leaf, std::uint64_t nlookup)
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
            if (!parent->Server().IsListed()) {
                released.push_back(parent->shared_from_this());
                parent->RemoveChild(name.native());
            }
        }
    }
}

void ServerFiles::DropUnreferencedChildren(Leaf& directory)
{
    if (directory.Server().IsListed()) {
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

void ServerFiles::ForgetClient()
{
    _remoteFileHandleRegistry.Clear();
    Leaf& root = _tree.get().GetRoot();
    std::vector<std::shared_ptr<Leaf>> leaves;
    while (!root.GetChildren().empty()) {
        const auto [name, leaf] = *root.GetChildren().begin();
        leaves.push_back(leaf);
        root.RemoveChild(name);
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
    UnwatchDirectory(root);
    // Unlinked files the client had open.
    for (const auto& [serverInode, issued] : _issuedLeaves) {
        if (const auto leaf = issued.lock(); leaf != nullptr && leaf.get() != &root && leaf->GetNlookup() > 0) {
            leaf->ReleaseRef(leaf->GetNlookup());
        }
    }
    _issuedLeaves.clear();
}

} // namespace FastTransport::FileSystem
