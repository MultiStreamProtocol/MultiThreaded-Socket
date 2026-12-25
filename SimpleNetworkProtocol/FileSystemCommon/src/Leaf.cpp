#include "Leaf.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <string>
#include <utility>
#include <vector>

#include "FileTree.hpp"
#include "IPacket.hpp"
#include "Logger.hpp"

namespace FastTransport::FileSystem {

namespace {
    std::atomic<std::uint64_t> nextCacheId { 0 }; // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)
} // namespace
Leaf::Leaf(std::filesystem::path&& name, std::filesystem::file_type type, uintmax_t size, Leaf* parent)
    : _name(std::move(name))
    , _type(type)
    , _size(size)
    , _parent(parent)
    , _client(*this)
{
}

Leaf::~Leaf()
{
    // Whoever still holds a child goes on asking for its parent.
    for (const auto& [name, child] : children) {
        if (!child->DropName(*this, name)) {
            child->_parent = _tree != nullptr ? _tree->GetGoneDirectory() : nullptr;
        }
    }
    // Cached packets belong to the receive pool: give them to the FileTree,
    // which hands them back (GetFreeData). Deleting them would shrink the pool
    // for good, and a client that keeps deleting cached files runs dry. A
    // range a reply still pins is freed with its last pin instead.
    if (_tree == nullptr) {
        return;
    }
    if (_blocks != nullptr) {
        _blocks->RemoveCacheFile();
        Data freePackets = _blocks->InvalidateDataCache();
        freePackets.splice(_blocks->TakeReleasedRetiredPackets());
        if (!freePackets.empty()) {
            _tree->GetCache().ReturnOrphanPackets(std::move(freePackets));
        }
    }
}

Leaf& Leaf::AddChild(std::filesystem::path&& name, std::filesystem::file_type type, uintmax_t size)
{
    const auto leaf = std::make_shared<Leaf>(std::move(name), type, size, this);
    leaf->_tree = _tree;
    auto [insertedLeaf, result] = children.insert({ leaf->GetName().native(), leaf });
    _missing.erase(insertedLeaf->first);
    const auto& childPtr = insertedLeaf->second;
    Leaf& child = *childPtr;
    if (_tree != nullptr && result) {
        _tree->RegisterLeaf(child.GetServerInode(), childPtr);
    }
    if (_detached) {
        child.Detach();
    }
    return child;
}

Leaf& Leaf::AddChild(std::shared_ptr<Leaf> leaf)
{
    auto [insertedLeaf, result] = children.insert({ leaf->GetName().native(), std::move(leaf) });
    _missing.erase(insertedLeaf->first);
    const auto& rootPtr = insertedLeaf->second;
    Leaf& child = *rootPtr;
    if (_tree != nullptr && result) {
        // Walk the freshly-spliced subtree, fix up _tree, and register every node.
        std::vector<std::shared_ptr<Leaf>> queue { rootPtr };
        while (!queue.empty()) {
            const auto current = std::move(queue.back());
            queue.pop_back();
            current->_tree = _tree;
            _tree->RegisterLeaf(current->GetServerInode(), current);
            for (auto& [childName, grandchild] : current->children) {
                queue.push_back(grandchild);
            }
        }
    } else {
        child._tree = _tree;
    }
    if (_detached) {
        child.Detach();
    }
    return child;
}

void Leaf::RemoveChild(const std::string& name)
{
    const auto entry = children.find(name);
    if (entry == children.end()) {
        return;
    }
    // One link less, if the file is still in use.
    entry->second->Client().InvalidateAttributes();
    // Before erasing, so no stale pointers remain in the index.
    if (!entry->second->DropName(*this, name)) {
        entry->second->Detach();
    }
    // Drop the parent's shared_ptr. If the kernel still holds nlookup
    // references (_selfPin set), the Leaf survives until the last ReleaseRef
    // (routed via FuseForget → ReleaseLeafRefJob) releases the pin. Otherwise
    // the Leaf is destroyed here.
    children.erase(entry);
}

void Leaf::AddLink(const std::string& name, const std::shared_ptr<Leaf>& leaf)
{
    if (FindChild(name) == leaf) {
        return;
    }
    RemoveChild(name);
    children[name] = leaf;
    _missing.erase(name);
    leaf->_otherNames.push_back({ .parent = this, .name = name });
    if (_detached) {
        DetachChild(name);
    }
}

std::vector<Leaf::FileName> Leaf::GetNames() const
{
    std::vector<FileName> names { { .parent = _parent, .name = _name } };
    names.insert(names.end(), _otherNames.begin(), _otherNames.end());
    return names;
}

void Leaf::PreferName(const Leaf& parent, const std::string& name)
{
    const auto other = std::ranges::find_if(_otherNames, [&](const auto& known) { return known.parent == &parent && known.name.native() == name; });
    if (other != _otherNames.end()) {
        std::swap(_parent, other->parent);
        std::swap(_name, other->name);
    }
}

bool Leaf::DropName(const Leaf& parent, const std::string& name) noexcept
{
    if (_otherNames.empty()) {
        return false;
    }
    if (_parent == &parent && _name.native() == name) {
        _parent = _otherNames.back().parent;
        _name = std::move(_otherNames.back().name);
        _otherNames.pop_back();
    } else {
        std::erase_if(_otherNames, [&](const auto& known) { return known.parent == &parent && known.name.native() == name; });
    }
    return true;
}

void Leaf::ReplaceName(const Leaf& parent, const std::string& name, Leaf& newParent, const std::string& newName)
{
    for (auto& known : _otherNames) {
        if (known.parent == &parent && known.name.native() == name) {
            known = { .parent = &newParent, .name = newName };
            return;
        }
    }
    _parent = &newParent;
    _name = newName;
}

void Leaf::DetachChild(const std::string& name)
{
    const auto entry = children.find(name);
    if (entry->second->DropName(*this, name)) {
        entry->second->Client().InvalidateAttributes();
        children.erase(entry);
    } else {
        entry->second->Detach();
    }
}

void Leaf::Detach()
{
    if (_tree == nullptr) {
        return;
    }
    std::vector<Leaf*> queue { this };
    while (!queue.empty()) {
        Leaf* current = queue.back();
        queue.pop_back();
        _tree->UnregisterLeaf(current->GetServerInode(), *current);
        current->_detached = true;
        if (current->_selfPin != nullptr) {
            _tree->NoteDetached(current->_selfPin);
        }
        _tree->StopTracking(*current);
        _tree->GetServerFiles().ForgetFileId(*current);
        for (auto child = current->children.begin(); child != current->children.end();) {
            if (child->second->DropName(*current, child->first)) {
                child->second->Client().InvalidateAttributes();
                child = current->children.erase(child);
            } else {
                queue.push_back(child->second.get());
                ++child;
            }
        }
    }
}

std::shared_ptr<Leaf> Leaf::MoveChild(const std::string& name, Leaf& newParent, const std::string& newName)
{
    if (&newParent == this && name == newName) {
        return FindChild(name);
    }
    const auto entry = children.find(name);
    if (entry == children.end()) {
        // Not loaded here, but the old target is gone on disk all the same.
        newParent.RemoveChild(newName);
        return nullptr;
    }
    if (newParent.FindChild(newName) == entry->second) {
        // Two names of one file: rename(2) does nothing.
        return entry->second;
    }
    std::shared_ptr<Leaf> leaf = std::move(entry->second);
    children.erase(entry);
    newParent.RemoveChild(newName);
    leaf->ReplaceName(*this, name, newParent, newName);
    newParent.children[newName] = leaf;
    newParent._missing.erase(newName);
    if (newParent._detached) {
        newParent.DetachChild(newName);
    }
    return leaf;
}

std::pair<std::shared_ptr<Leaf>, std::shared_ptr<Leaf>> Leaf::ExchangeChildren(const std::string& name, Leaf& otherParent, const std::string& otherName)
{
    const std::shared_ptr<Leaf> first = FindChild(name);
    const std::shared_ptr<Leaf> second = otherParent.FindChild(otherName);
    if (first == second) {
        return { first, second };
    }
    children.erase(name);
    otherParent.children.erase(otherName);
    if (first != nullptr) {
        first->ReplaceName(*this, name, otherParent, otherName);
        otherParent.children[otherName] = first;
        otherParent._missing.erase(otherName);
        if (otherParent._detached) {
            otherParent.DetachChild(otherName);
        }
    }
    if (second != nullptr) {
        second->ReplaceName(otherParent, otherName, *this, name); // NOLINT(readability-suspicious-call-argument): it goes the other way
        children[name] = second;
        _missing.erase(name);
        if (_detached) {
            DetachChild(name);
        }
    }
    return { first, second };
}

Leaf& Leaf::AddOrReplaceChild(std::filesystem::path&& name, std::filesystem::file_type type, uintmax_t size, std::uint64_t serverInode)
{
    const std::string key = name.native();
    const auto existing = children.find(key);
    if (existing != children.end()) {
        Leaf& child = *existing->second;
        if (child._serverInode == serverInode || child._serverInode == 0) {
            if (child._serverInode == 0) {
                child.SetServerInode(serverInode);
            }
            if (_tree != nullptr) {
                _tree->NoteUsed(child, std::chrono::steady_clock::now());
            }
            return child;
        }
        RemoveChild(key);
    }
    if (const auto known = _tree != nullptr && type != std::filesystem::file_type::directory ? _tree->FindLeafByServerInode(serverInode) : nullptr;
        known != nullptr && known->HasServerInode() && known->GetType() == type) {
        // Another name of a file the client knows.
        AddLink(key, known);
        _tree->NoteUsed(*known, std::chrono::steady_clock::now());
        return *known;
    }
    // Set the server inode before the Leaf enters the tree, so the index never
    // holds it under its own address (see FileTree::RegisterLeaf).
    auto leaf = std::make_shared<Leaf>(std::move(name), type, size, this);
    leaf->_serverInode = serverInode;
    Leaf& child = AddChild(std::move(leaf));
    if (_tree != nullptr) {
        _tree->NoteUsed(child, std::chrono::steady_clock::now());
    }
    return child;
}

void Leaf::SetServerInode(std::uint64_t inode)
{
    if (_tree != nullptr) {
        _tree->UnregisterLeaf(GetServerInode(), *this);
    }
    _serverInode = inode;
    if (_tree != nullptr) {
        _tree->RegisterLeaf(GetServerInode(), shared_from_this());
    }
}

const std::filesystem::path& Leaf::GetName() const
{
    return _name;
}

std::filesystem::file_type Leaf::GetType() const
{
    return _type;
}

BlockCache& Leaf::Blocks()
{
    if (_blocks == nullptr) {
        _blocks = std::make_unique<BlockCache>(*this, _size);
    }
    return *_blocks;
}

Leaf::Data Leaf::Resize(std::uintmax_t size)
{
    if (_blocks != nullptr) {
        return _blocks->Resize(size);
    }
    _size = size;
    return {};
}

Leaf::Data Leaf::ReplaceRange(off_t offset, std::size_t length, std::uintmax_t size)
{
    if (_blocks != nullptr) {
        return _blocks->ReplaceRange(offset, length, size);
    }
    _size = size;
    return {};
}

std::uintmax_t Leaf::GetSize() const
{
    return _size;
}

bool Leaf::IsDeleted() const
{
    return _type == std::filesystem::file_type::not_found;
}

void Leaf::AddRef() const
{
    // Single-thread invariant: only called from _mainQueue worker. The very
    // first ref captures _selfPin so the Leaf survives any subsequent
    // RemoveChild that drops the parent's shared_ptr.
    if (_nlookup.fetch_add(1, std::memory_order_relaxed) == 0) {
        _selfPin = shared_from_this();
        if (_detached && _tree != nullptr) {
            _tree->NoteDetached(_selfPin);
        }
    }
}

void Leaf::ReleaseRef() const
{
    Leaf::ReleaseRef(1);
}

void Leaf::DropPinsRecursively() noexcept
{
    // Iterative BFS to avoid recursion (misc-no-recursion).
    std::vector<Leaf*> queue { this };
    while (!queue.empty()) {
        Leaf* current = queue.back();
        queue.pop_back();
        const std::uint64_t nlookup = current->_nlookup.load(std::memory_order_relaxed);
        if (nlookup != 0 && current->_selfPin != nullptr) {
            // Pin-balance violation: kernel still believes it holds references
            // but we're tearing the tree down. Indicates lost forget delivery.
            // Not the full path: the parent of a removed Leaf may be gone.
            try {
                LOGGER() << "[Leaf] " << "DropPinsRecursively: " << current->GetName()
                         << " still has nlookup=" << nlookup << " at shutdown";
            } catch (...) { // NOLINT(bugprone-empty-catch)
                // Logging is best-effort here: DropPinsRecursively is noexcept
                // and runs during shutdown, so a throwing logger must not
                // propagate or terminate the process.
            }
        }
        current->_selfPin.reset();
        if (current->_blocks != nullptr) {
            current->_blocks->DropFetchPin(); // the parent holds it
        }
        for (auto& [name, child] : current->children) {
            queue.push_back(child.get());
        }
    }
}

void Leaf::ReleaseRef(uint64_t nlookup) const
{
    // Single-thread invariant: only called from _mainQueue worker. Resetting
    // _selfPin may run ~Leaf if it was the last shared_ptr — `released` is
    // moved out of the field first so the destructor runs after the local
    // shared_ptr falls out of scope, with no further `this->` access.
    const uint64_t prev = _nlookup.fetch_sub(nlookup, std::memory_order_relaxed);
    if (prev < nlookup) {
        LOGGER() << "[Leaf] " << "ReleaseRef underflow: " << GetFullPath() << " nlookup=" << prev << " forget=" << nlookup;
    }
    assert(prev >= nlookup);
    if (prev == nlookup) {
        if (_tree != nullptr) {
            _tree->GetServerFiles().UnwatchDirectory(*this);
            if (_detached) {
                _tree->ForgetDetached(*this);
            }
        }
        const std::shared_ptr<const Leaf> released = std::move(_selfPin);
    }
}

void Leaf::Rescan()
{
    try {
        std::filesystem::directory_iterator itt(GetFullPath());

        for (; itt != std::filesystem::directory_iterator(); itt++) {
            const std::filesystem::path& path = itt->path();

            if (Find(path.filename().native()).has_value()) {
                continue;
            }

            // A link is an entry of its own, wherever it leads.
            const auto type = itt->symlink_status().type();
            if (type == std::filesystem::file_type::symlink) {
                AddChild(path.filename(), type, 0);
            } else if (type == std::filesystem::file_type::regular) {
                const uintmax_t size = std::filesystem::file_size(path);
                AddChild(path.filename(), std::filesystem::file_type::regular, size);

            } else if (type == std::filesystem::file_type::directory) {
                AddChild(path.filename(), std::filesystem::file_type::directory, 0);
            }
        }
    } catch (const std::filesystem::filesystem_error& e) {
        LOGGER() << "[Leaf] " << "Error: " << e.what();
        return;
    }
}

const std::map<std::string, std::shared_ptr<Leaf>>& Leaf::GetChildren() const
{
    return children;
}

std::optional<std::reference_wrapper<const Leaf>> Leaf::Find(const std::string& name) const
{
    const auto file = children.find(name);
    if (file != children.end()) {
        return std::cref(*file->second);
    }

    return {};
}

std::shared_ptr<Leaf> Leaf::FindChild(const std::string& name)
{
    const auto file = children.find(name);
    if (file == children.end()) {
        return nullptr;
    }
    return file->second;
}

std::filesystem::path Leaf::GetFullPath() const
{
    std::filesystem::path path = GetName();
    for (const auto* leaf = _parent; leaf != nullptr; leaf = leaf->_parent) {
        path = leaf->GetName() / path;
    }
    return path;
}

void Leaf::CancelAllPendingJobs()
{
    // Iterative breadth-first traversal to avoid recursion (misc-no-recursion).
    std::vector<Leaf*> queue = { this };
    while (!queue.empty()) {
        Leaf* current = queue.back();
        queue.pop_back();
        if (current->_blocks != nullptr) {
            current->_blocks->CancelPendingJobs();
        }
        for (auto& [name, child] : current->children) {
            queue.push_back(child.get());
        }
    }
}

void Leaf::NoteOpened(const std::shared_ptr<RemoteFileHandle>& handle) const
{
    std::erase_if(_openHandles, [](const auto& opened) { return opened.expired(); });
    _openHandles.push_back(handle);
}

std::shared_ptr<RemoteFileHandle> Leaf::GetOpenHandle() const
{
    for (const auto& opened : _openHandles) {
        if (auto handle = opened.lock(); handle != nullptr) {
            return handle;
        }
    }
    return nullptr;
}

void Leaf::NoteMissing(const std::string& name)
{
    if (_missing.size() >= MaxMissing) {
        _missing.clear();
    }
    _missing.insert_or_assign(name, std::chrono::steady_clock::now());
}

bool Leaf::IsKnownMissing(const std::string& name) const
{
    if (children.contains(name)) {
        return false;
    }
    const auto missing = _missing.find(name);
    return ChildrenKnown() || (missing != _missing.end() && IsFresh(missing->second));
}

void Leaf::NoteListed(off_t offset, off_t next, std::uint64_t changes)
{
    if (offset == 0) {
        _listedSince = changes;
    } else if (offset != _listedUpTo) {
        _listedUpTo = -1;
        return;
    }
    // Something that left the directory meanwhile moves the rest of the listing.
    if (_client.ChangedSince(_listedSince)) {
        _listedUpTo = -1;
        return;
    }
    if (offset != 0 && next == offset) {
        SetChildrenKnown(true);
    }
    _listedUpTo = next;
}

bool Leaf::IsFresh(std::chrono::steady_clock::time_point received) const noexcept
{
    return _tree == nullptr
        || (received > _tree->GetClientSession().GetMetadataInvalidatedAt() && std::chrono::steady_clock::now() - received < _tree->GetMetadataLifetime());
}

void Leaf::SetChildrenKnown(bool known) noexcept
{
    _childrenKnown = known;
    if (!known) {
        // Nor by the end of a listing that has begun: its pages may have had the
        // name that is gone from here.
        _listedUpTo = -1;
    }
    _childrenKnownSince = std::chrono::steady_clock::now();
}

bool Leaf::ChildrenKnown() const noexcept
{
    return _childrenKnown && IsFresh(_childrenKnownSince);
}

} // namespace FastTransport::FileSystem
