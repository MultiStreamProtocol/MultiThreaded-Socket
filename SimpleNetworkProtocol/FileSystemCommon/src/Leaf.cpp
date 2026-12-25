#include "Leaf.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <iterator>
#include <stdexcept>
#include <string>
#include <system_error>
#include <tuple>
#include <utility>
#include <vector>

#include "FileCache/FileCache.hpp"
#include "FileTree.hpp"
#include "IPacket.hpp"
#include "Logger.hpp"
#include "NativeFile.hpp"
#include "PayloadParts.hpp"

#define TRACER() TRACE_LOGGER() << "[Leaf] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::FileSystem {

namespace {
    std::atomic<std::uint64_t> nextCacheId { 0 }; // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)
} // namespace

Leaf::Leaf(std::filesystem::path&& name, std::filesystem::file_type type, uintmax_t size, Leaf* parent)
    : _name(std::move(name))
    , _type(type)
    , _size(size)
    , _parent(parent)
    , _cacheId(++nextCacheId)
    , _piecesStatus(std::make_shared<PiecesStatus>((size / BlockSize) + 1))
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
    RemoveCacheFile();
    Data freePackets = InvalidateDataCache();
    freePackets.splice(TakeReleasedRetiredPackets());
    _tree->ReturnOrphanPackets(std::move(freePackets));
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
    entry->second->InvalidateAttributes();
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
        entry->second->InvalidateAttributes();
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
        _tree->ForgetFileId(*current);
        for (auto child = current->children.begin(); child != current->children.end();) {
            if (child->second->DropName(*current, child->first)) {
                child->second->InvalidateAttributes();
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
        current->_fetchPin.reset(); // the parent holds it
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
            _tree->UnwatchDirectory(*this);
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

std::filesystem::path Leaf::GetCachePath() const
{
    _hasCacheFile = true;
    return "leaf-" + std::to_string(_cacheId);
}

Leaf::Data Leaf::AddData(off_t offset, size_t size, Data&& data)
{
    auto freePackets = AddRange(offset, size, std::move(data));
    freePackets.splice(TakeReleasedRetiredPackets());
    return freePackets;
}

Leaf::Data Leaf::DropRange(std::shared_ptr<FileCache::Range> range)
{
    if (range->IsPinned()) {
        _retiredRanges.push_back(std::move(range));
        return {};
    }
    return std::move(range->GetPackets());
}

Leaf::Data Leaf::TakeReleasedRetiredPackets()
{
    Data freePackets;
    std::erase_if(_retiredRanges, [&freePackets](const std::shared_ptr<FileCache::Range>& range) {
        if (range->IsPinned()) {
            return false;
        }
        freePackets.splice(std::move(range->GetPackets()));
        return true;
    });
    return freePackets;
}

Leaf::Data Leaf::AddRange(off_t offset, size_t size, Data&& data)
{
    const auto block = _data.find(offset / BlockSize);
    if (block == _data.end()) {
        std::set<std::shared_ptr<FileCache::Range>, FileCache::RangePtrLess> blocks;
        blocks.insert(std::make_shared<FileCache::Range>(offset, size, std::move(data)));
        _data.insert({ offset / BlockSize, std::move(blocks) });
        _piecesStatus->SetStatus(offset / BlockSize, PieceStatus::InCache);
        return {};
    }

    auto& blocks = block->second;
    auto oldData = blocks.upper_bound(FileCache::Range(offset, size, Data {}));

    // A pinned Range (see GetData) has a reply pointing into its packets: they
    // must stay in that Range object, which keeps the block from being evicted
    // and the packets from being reused until the pin is released.
    if (oldData != blocks.end() && (*oldData)->GetOffset() == offset + size) {
        auto& nextRange = **oldData;
        Data replaced;
        bool canPrepend = true;
        if (oldData != blocks.begin()) {
            const auto prevIt = std::prev(oldData);
            auto& prevRange = **prevIt;
            if (prevRange.GetOffset() + prevRange.GetSize() == offset) {
                prevRange.GetPackets().splice(std::move(data));
                prevRange.SetSize(prevRange.GetSize() + size);
                if (!nextRange.IsPinned()) {
                    prevRange.GetPackets().splice(std::move(nextRange.GetPackets()));
                    prevRange.SetSize(prevRange.GetSize() + nextRange.GetSize());
                    blocks.erase(oldData);
                }
                return {};
            }
            if (prevRange.GetOffset() == offset) {
                // Moving the following range to `offset` would give two ranges
                // the same key. If the previous range lies within the new data,
                // drop it; otherwise it already holds all of the new data.
                canPrepend = prevRange.GetOffset() + prevRange.GetSize() <= nextRange.GetOffset() + nextRange.GetSize();
                if (canPrepend) {
                    replaced = DropRange(std::move(blocks.extract(prevIt).value()));
                }
            }
        }
        if (canPrepend) {
            // Prepend to the following range: its packets stay in the same Range.
            data.splice(std::move(nextRange.GetPackets()));
            nextRange.GetPackets() = std::move(data);
            nextRange.SetSize(nextRange.GetSize() + size);
            nextRange.SetOffset(offset);
            return replaced;
        }
    }

    if (oldData == blocks.begin()) {
        blocks.insert(std::make_shared<FileCache::Range>(offset, size, std::move(data)));
        if (!(*oldData)->IsPinned() && (*oldData)->GetOffset() >= offset && (*oldData)->GetOffset() + (*oldData)->GetSize() <= offset + size) {
            const auto removedNode = blocks.extract(oldData);
            return std::move(removedNode.value()->GetPackets());
        }
        return {};
    }

    --oldData;
    if ((*oldData)->GetOffset() <= offset && offset <= (*oldData)->GetOffset() + (*oldData)->GetSize()) {
        auto& prevRange = **oldData;

        if (prevRange.GetOffset() + prevRange.GetSize() == offset) {
            prevRange.GetPackets().splice(std::move(data));
            prevRange.SetSize(prevRange.GetSize() + size);
            return {};
        }

        assert(prevRange.GetOffset() + prevRange.GetSize() > offset);

        const size_t skipSize = prevRange.GetOffset() + prevRange.GetSize() - offset;
        if (skipSize >= size) {
            // Already cached in full.
            return std::move(data);
        }

        // Drop the overlapping packets and append the rest, but only when the
        // overlap ends on a packet boundary: a packet cannot be cut at the front
        // without copying. Otherwise keep the new data as its own, overlapping
        // range; GetData reads every offset from the range that starts last
        // before it, which holds the right bytes either way.
        const size_t packetSize = data.front()->GetPayload().size();
        if (skipSize % packetSize == 0) {
            auto skipData = data.TryGenerate(skipSize / packetSize);
            prevRange.GetPackets().splice(std::move(data));
            prevRange.SetSize(prevRange.GetSize() + size - skipSize);
            return skipData;
        }
    }

    auto range = std::make_shared<FileCache::Range>(offset, size, std::move(data));
    auto [existing, inserted] = blocks.insert(range);
    if (!inserted) {
        // A range already starts at `offset` and is shorter than the new data
        // by a partial packet. Replace it, or the bytes past its end are lost
        // while the block counts as cached.
        auto replaced = DropRange(std::move(blocks.extract(existing).value()));
        blocks.insert(std::move(range));
        return replaced;
    }
    return {};
}

Leaf::ExtractedBlock Leaf::ExtractBlock(size_t index)
{
    Leaf::Data extractedData;
    const auto block = _data.find(index);

    if (block == _data.end()) {
        return { .offset = 0, .contiguousSize = 0, .data = {}, .eviction = 0 };
    }

    _piecesStatus->SetStatus(index, PieceStatus::NotFound);
    _evicting[index] = ++_lastEviction;

    const auto& ranges = block->second;

    const off_t offset = (*ranges.begin())->GetOffset();
    off_t end = offset;
    bool contiguous = true;
    for (const auto& range : ranges) {
        contiguous = contiguous && range->GetOffset() == end;
        end = range->GetOffset() + static_cast<off_t>(range->GetSize());
        extractedData.splice(std::move(range->GetPackets()));
    }

    _data.erase(block);
    return { .offset = offset, .contiguousSize = contiguous ? static_cast<size_t>(end - offset) : 0, .data = std::move(extractedData), .eviction = _lastEviction };
}

bool Leaf::FinishEviction(size_t index, std::uint64_t eviction)
{
    const auto last = _evicting.find(index);
    if (last == _evicting.end() || last->second != eviction) {
        return false;
    }
    _evicting.erase(last);
    return true;
}

bool Leaf::BeginStore(size_t index, std::uint64_t eviction)
{
    if (_storing.contains(index)) {
        // An older copy.
        (void)FinishEviction(index, eviction);
        return false;
    }
    const auto last = _evicting.find(index);
    if (last == _evicting.end() || last->second != eviction) {
        return false;
    }
    _storing.insert(index);
    return true;
}

bool Leaf::FinishStore(size_t index, std::uint64_t eviction)
{
    _storing.erase(index);
    return FinishEviction(index, eviction);
}

size_t Leaf::GetFirstBlockIndex() const
{
    if (_data.empty()) {
        return SIZE_MAX;
    }
    size_t minIndex = SIZE_MAX;
    for (const auto& [index, ranges] : _data) {
        const bool anyPinned = std::ranges::any_of(ranges,
            [](const std::shared_ptr<FileCache::Range>& range) { return range->IsPinned(); });
        if (!anyPinned) {
            minIndex = std::min(minIndex, index);
        }
    }
    return minIndex;
}

FileCache::BufferView Leaf::GetData(off_t offset, size_t size) const
{
    std::vector<FileCache::Span> spans;
    std::vector<std::shared_ptr<const FileCache::Range>> pinnedRanges;

    if (std::cmp_greater_equal(offset, _size.load())) {
        return {};
    }
    size_t readed = std::min(size, _size - static_cast<size_t>(offset));

    while (readed > 0) {
        const auto block = _data.find(offset / BlockSize);
        if (block == _data.end()) {
            return { .spans = std::move(spans), .pin = FileCache::RangePin(std::move(pinnedRanges)) };
        }

        const auto& blocks = block->second;
        auto dataIt = blocks.upper_bound(FileCache::Range(offset, size, Data {}));
        if (dataIt == blocks.begin()) {
            return { .spans = std::move(spans), .pin = FileCache::RangePin(std::move(pinnedRanges)) };
        }

        --dataIt;

        const auto& dataRange = **dataIt;
        if (offset >= dataRange.GetOffset() && offset <= dataRange.GetOffset() + dataRange.GetSize()) {
            // Pin this range so GetFirstBlockIndex skips it until the job is done.
            dataRange.Pin();
            pinnedRanges.push_back(*dataIt);

            const auto& packets = dataRange.GetPackets();

            if (packets.empty()) {
                throw std::runtime_error("Data not found");
            }

            size_t start = offset - dataRange.GetOffset();

            auto packet = packets.begin();
            while (start >= (*packet)->GetPayload().size()) {
                start -= (*packet)->GetPayload().size();
                packet++;
                if (packet == packets.end()) {
                    return { .spans = std::move(spans), .pin = FileCache::RangePin(std::move(pinnedRanges)) };
                }
            }

            const auto firstPayload = (*packet)->GetPayload().subspan(start);
            const size_t firstSize = std::min(firstPayload.size(), readed);
            spans.push_back({ .data = reinterpret_cast<const std::byte*>(firstPayload.data()), .size = firstSize }); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
            readed -= firstSize;
            offset += static_cast<off_t>(firstSize);
            packet++;

            for (; packet != packets.end() && readed != 0; packet++) {
                const auto payload = (*packet)->GetPayload();
                const size_t spanSize = std::min(payload.size(), readed);
                spans.push_back({ .data = reinterpret_cast<const std::byte*>(payload.data()), .size = spanSize }); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
                readed -= spanSize;
                offset += static_cast<off_t>(spanSize);
            }
        } else {
            return { .spans = std::move(spans), .pin = FileCache::RangePin(std::move(pinnedRanges)) };
        }
    }

    return { .spans = std::move(spans), .pin = FileCache::RangePin(std::move(pinnedRanges)) };
}

std::shared_ptr<PiecesStatus> Leaf::GetPiecesStatus()
{
    return _piecesStatus;
}

void Leaf::MarkFetchStale(std::size_t index)
{
    const auto pending = _pendingJobs.find(index);
    // Dropped twice: the reads after the first change need a new fetch.
    _staleFetches.try_emplace(index, pending == _pendingJobs.end() ? 0 : pending->second.size());
}

std::optional<std::size_t> Leaf::TakeStaleFetch(std::size_t blockIndex)
{
    const auto node = _staleFetches.extract(blockIndex);
    if (node.empty()) {
        return std::nullopt;
    }
    _piecesStatus->SetStatus(blockIndex, PieceStatus::NotFound);
    return node.mapped();
}

bool Leaf::SetInFlight(size_t blockIndex)
{
    if (_piecesStatus->GetStatus(blockIndex) == PieceStatus::NotFound && !_evicting.contains(blockIndex)) {
        _piecesStatus->SetStatus(blockIndex, PieceStatus::InFlight);
        if (++_fetches == 1) {
            _fetchPin = shared_from_this();
        }
        if (_tree != nullptr) {
            _tree->NoteFetches(1);
        }
        return true;
    }
    return false;
}

void Leaf::AddPendingJob(size_t blockIndex, std::unique_ptr<IPendingJob> job)
{
    _pendingJobs[blockIndex].push_back(std::move(job));
}

std::vector<std::unique_ptr<IPendingJob>> Leaf::TakePendingJobs(size_t blockIndex)
{
    const auto iter = _pendingJobs.find(blockIndex);
    if (iter == _pendingJobs.end()) {
        return {};
    }
    auto result = std::move(iter->second);
    _pendingJobs.erase(iter);
    return result;
}

Leaf::Data Leaf::Resize(std::uintmax_t size)
{
    if (size == _size) {
        return {};
    }
    const auto block = [](std::uintmax_t offset) { return static_cast<std::size_t>(offset / BlockSize); };
    // The block holding the old end has no data past it, and the block holding
    // the new end may have data past it: both are dropped, with the blocks in
    // between.
    const std::size_t first = block(std::min<std::uintmax_t>(size, _size));
    const std::size_t last = block(std::max<std::uintmax_t>(size, _size));
    _size = size;
    _piecesStatus->Grow(block(size) + 1);
    return DropBlocks(first, last);
}

Leaf::Data Leaf::Truncate(std::uintmax_t size)
{
    if (size == _size) {
        return {};
    }
    const auto block = [](std::uintmax_t offset) { return static_cast<std::size_t>(offset / BlockSize); };
    const std::uintmax_t low = std::min<std::uintmax_t>(size, _size);
    const std::uintmax_t high = std::max<std::uintmax_t>(size, _size);
    _size = size;
    _piecesStatus->Grow(block(high) + 1);

    Data freePackets;
    // The block holding the lower end keeps its bytes before that end.
    const std::size_t first = block(low);
    if (low % BlockSize == 0) {
        freePackets.splice(ZeroBlock(first));
    } else if (_piecesStatus->GetStatus(first) == PieceStatus::InFlight || HasPendingWrite(first)) {
        freePackets.splice(DropBlocks(first, first));
    } else if (_piecesStatus->GetStatus(first) != PieceStatus::Zero) {
        freePackets.splice(KeepOnDisk(first, low));
    }
    for (std::size_t index = first + 1; index <= block(high); ++index) {
        freePackets.splice(ZeroBlock(index));
    }
    return freePackets;
}

Leaf::Data Leaf::ZeroBlock(std::size_t index)
{
    const PieceStatus status = _piecesStatus->GetStatus(index);
    auto freePackets = DropBlocks(index, index);
    if (status != PieceStatus::InFlight && !HasPendingWrite(index)) {
        _piecesStatus->SetStatus(index, PieceStatus::Zero);
    }
    return freePackets;
}

Leaf::Data Leaf::ApplyWriteToCache(off_t offset, const Protocol::PayloadParts& data)
{
    Data freePackets;
    const std::size_t size = data.Size();
    if (const auto end = static_cast<std::uintmax_t>(offset) + size; size != 0 && end > _size) {
        freePackets.splice(Extend(offset, end));
    }
    for (std::size_t done = 0; done < size;) {
        const auto index = static_cast<std::size_t>(offset / BlockSize);
        const auto blockEnd = static_cast<off_t>((index + 1) * static_cast<std::size_t>(BlockSize));
        const std::size_t chunk = std::min(size - done, static_cast<std::size_t>(blockEnd - offset));
        _piecesStatus->Grow(index + 1);
        ++_pendingWrites[index];
        freePackets.splice(MoveToDisk(index));
        if (!WriteToDisk(index, offset, data.Sub(done, chunk))) {
            freePackets.splice(DropBlocks(index, index));
        }
        offset += static_cast<off_t>(chunk);
        done += chunk;
    }
    return freePackets;
}

Leaf::Data Leaf::Extend(off_t offset, std::uintmax_t size)
{
    const std::uintmax_t old = _size;
    const auto index = static_cast<std::size_t>(old / BlockSize);
    _size = size;
    _piecesStatus->Grow(static_cast<std::size_t>(size / BlockSize) + 1);
    if (old % BlockSize == 0) {
        return {};
    }
    // The block with the old end is no longer whole.
    if (_piecesStatus->GetStatus(index) == PieceStatus::InFlight) {
        if (std::cmp_greater(offset, old)) {
            // The answer may lack the zeros between the old end and the write.
            return DropBlocks(index, index);
        }
        return {};
    }
    return KeepOnDisk(index, old);
}

Leaf::Data Leaf::KeepOnDisk(std::size_t index, std::uintmax_t end)
{
    const auto begin = static_cast<off_t>(index) * BlockSize;
    _evicting.erase(index);
    auto freePackets = MoveToDisk(index);
    if (_piecesStatus->GetStatus(index) == PieceStatus::OnDisk) {
        _piecesStatus->SetStatus(index, PieceStatus::NotFound);
        (void)AddWritten(index, begin, static_cast<off_t>(end));
    }
    if (const auto written = _written.find(index); written != _written.end()) {
        written->second.ranges.Cut(static_cast<off_t>(end));
        if (written->second.ranges.Empty()) {
            _written.erase(written);
        }
    }
    return freePackets;
}

std::shared_ptr<NativeFile> Leaf::OpenCacheFile()
{
    return _tree == nullptr ? nullptr : _tree->GetFileCache().GetFile(_tree->GetCacheFolder() / GetCachePath());
}

Leaf::Data Leaf::MoveToDisk(std::size_t index)
{
    const auto block = _data.find(index);
    if (block == _data.end()) {
        return {};
    }
    const auto begin = static_cast<off_t>(index) * BlockSize;
    off_t end = begin;
    if (const auto file = _storing.contains(index) ? nullptr : OpenCacheFile(); file != nullptr) {
        _tree->NoteBlockOnDisk(*this, index);
        for (const auto& range : block->second) {
            if (range->GetOffset() != end || !file->Write(range->GetPackets(), range->GetSize(), range->GetOffset())) {
                break;
            }
            end += static_cast<off_t>(range->GetSize());
        }
    }
    auto freePackets = DropBlocks(index, index);
    (void)AddWritten(index, begin, std::min(end, begin + BlockSize));
    return freePackets;
}

bool Leaf::WriteToDisk(std::size_t index, off_t offset, const Protocol::PayloadParts& data)
{
    // The older bytes on their way to the cache file must not follow these.
    _evicting.erase(index);
    const auto file = _storing.contains(index) ? nullptr : OpenCacheFile();
    if (file == nullptr) {
        return false;
    }
    _tree->NoteBlockOnDisk(*this, index);
    if (const int error = file->Write(data, offset); error != 0) {
        LOGGER() << "[Leaf] " << "cache write failed, file: " << GetName() << " offset: " << offset << " error: " << error;
        return false;
    }
    if (_piecesStatus->GetStatus(index) == PieceStatus::OnDisk) {
        return true;
    }
    if (_piecesStatus->GetStatus(index) == PieceStatus::Zero) {
        _piecesStatus->SetStatus(index, PieceStatus::NotFound);
    }
    return AddWritten(index, offset, offset + static_cast<off_t>(data.Size()));
}

bool Leaf::AddWritten(std::size_t index, off_t begin, off_t end)
{
    if (begin >= end) {
        return true;
    }
    const bool fetching = _piecesStatus->GetStatus(index) == PieceStatus::InFlight;
    const auto [entry, isNew] = _written.try_emplace(index);
    auto& written = entry->second;
    if (const auto pending = _pendingJobs.find(index); isNew && fetching && pending != _pendingJobs.end()) {
        written.readsBefore = pending->second.size();
    }
    written.ranges.Add(begin, end);
    const auto blockBegin = static_cast<off_t>(index) * BlockSize;
    if (!fetching && written.ranges.Contains(blockBegin, blockBegin + BlockSize)) {
        _written.erase(entry);
        _piecesStatus->SetStatus(index, PieceStatus::OnDisk);
        return true;
    }
    return written.ranges.Count() <= MaxWrittenRanges;
}

void Leaf::DropWritten(std::size_t index)
{
    const auto written = _written.extract(index);
    if (!written.empty() && _piecesStatus->GetStatus(index) == PieceStatus::InFlight) {
        // The answer may be older than what is dropped.
        _staleFetches.try_emplace(index, written.mapped().readsBefore);
    }
}

bool Leaf::IsOnDisk(off_t offset, std::size_t size) const
{
    const off_t end = offset + static_cast<off_t>(size);
    while (offset < end) {
        const auto index = static_cast<std::size_t>(offset / BlockSize);
        const off_t blockEnd = std::min(end, static_cast<off_t>(index + 1) * BlockSize);
        if (index >= _piecesStatus->Size()) {
            return false;
        }
        if (_piecesStatus->GetStatus(index) != PieceStatus::OnDisk) {
            const auto written = _written.find(index);
            if (written == _written.end() || !written->second.ranges.Contains(offset, blockEnd)) {
                return false;
            }
        }
        offset = blockEnd;
    }
    return true;
}

std::pair<Leaf::Merge, off_t> Leaf::MergeBlock(std::size_t blockIndex, off_t offset, std::size_t size, Data& data)
{
    const auto written = _written.find(blockIndex);
    const auto file = _storing.contains(blockIndex) ? nullptr : OpenCacheFile();
    if (written == _written.end() || file == nullptr) {
        (void)DropBlocks(blockIndex, blockIndex);
        return { Merge::FetchAgain, 0 };
    }
    const off_t end = offset + static_cast<off_t>(size);
    const Protocol::PayloadParts fetched(data, 0, size);
    for (const auto& [gapBegin, gapEnd] : written->second.ranges.GetGaps(offset, end)) {
        if (file->Write(fetched.Sub(static_cast<std::size_t>(gapBegin - offset), static_cast<std::size_t>(gapEnd - gapBegin)), gapBegin) != 0) {
            (void)DropBlocks(blockIndex, blockIndex);
            return { Merge::FetchAgain, 0 };
        }
    }
    _tree->NoteBlockOnDisk(*this, blockIndex);
    if (_piecesStatus->GetStatus(blockIndex) == PieceStatus::InFlight) {
        _piecesStatus->SetStatus(blockIndex, PieceStatus::NotFound);
    }
    const auto blockBegin = static_cast<off_t>(blockIndex) * BlockSize;
    const off_t blockEnd = std::min(blockBegin + BlockSize, static_cast<off_t>(_size.load()));
    (void)AddWritten(blockIndex, offset, end);
    if (IsOnDisk(blockBegin, static_cast<std::size_t>(std::max<off_t>(blockEnd - blockBegin, 0)))) {
        return { Merge::Done, 0 };
    }
    const auto& ranges = _written.at(blockIndex).ranges;
    const off_t runEnd = ranges.GetRunEnd(blockBegin);
    // Something after the gap: the server had not got that write yet.
    return ranges.GetEnd() > runEnd ? std::pair { Merge::FetchAgain, off_t { 0 } } : std::pair { Merge::EndsEarly, runEnd };
}

Leaf::Data Leaf::FinishWrite(off_t offset, std::size_t length, bool failed, std::uintmax_t size)
{
    Data freePackets;
    if (!failed) {
        freePackets.splice(Resize(size));
    }
    if (length > 0) {
        const auto first = static_cast<std::size_t>(offset / BlockSize);
        const auto last = static_cast<std::size_t>((offset + static_cast<off_t>(length) - 1) / BlockSize);
        for (std::size_t index = first; index <= last; ++index) {
            if (const auto pending = _pendingWrites.find(index); pending != _pendingWrites.end() && --pending->second == 0) {
                _pendingWrites.erase(pending);
            }
        }
        if (failed) {
            freePackets.splice(DropBlocks(first, last));
        }
    }
    return freePackets;
}

Leaf::Data Leaf::ReplaceRange(off_t offset, std::size_t length, std::uintmax_t size)
{
    auto freePackets = Resize(size);
    if (length > 0) {
        freePackets.splice(DropBlocks(static_cast<std::size_t>(offset / BlockSize), static_cast<std::size_t>((offset + static_cast<off_t>(length) - 1) / BlockSize)));
    }
    return freePackets;
}

bool Leaf::HasPendingWrite(std::size_t blockIndex) const
{
    return _pendingWrites.contains(blockIndex);
}

bool Leaf::NoteRead(off_t offset, std::size_t size)
{
    const bool sequential = offset == 0 || (offset >= _readEnd && offset - _readEnd <= BlockSize);
    // The kernel sends the reads of its own read-ahead together, and they may
    // come in another order: only a jump past those is another place to read.
    constexpr off_t Jump = static_cast<off_t>(MinReadAhead) * BlockSize;
    if (!sequential && std::abs(offset - _readEnd) > Jump) {
        _readAhead = MinReadAhead;
        _widenFrom = static_cast<std::size_t>(offset / BlockSize) + MinReadAhead;
    }
    _readEnd = offset + static_cast<off_t>(size);
    return sequential;
}

void Leaf::NoteReaderWaits(std::size_t blockIndex) noexcept
{
    if (blockIndex >= _widenFrom) {
        _readAhead = std::min(2 * _readAhead, MaxReadAhead);
        _widenFrom = blockIndex + _readAhead;
    }
}

Leaf::Data Leaf::DropBlocks(std::size_t first, std::size_t last)
{
    Data freePackets;
    for (std::size_t index = first; index <= last && index < _piecesStatus->Size(); ++index) {
        if (const auto block = _data.find(index); block != _data.end()) {
            for (const auto& range : block->second) {
                freePackets.splice(DropRange(range));
            }
            _data.erase(block);
        }
        // A block on disk, in flight or on its way to disk is stale as well:
        // fetch it again.
        DropWritten(index);
        if (_piecesStatus->GetStatus(index) == PieceStatus::InFlight) {
            MarkFetchStale(index);
        } else {
            _piecesStatus->SetStatus(index, PieceStatus::NotFound);
        }
        _evicting.erase(index);
    }
    return freePackets;
}

Leaf::Data Leaf::InvalidateDataCache()
{
    Data freePackets;
    for (auto& [blockIndex, ranges] : _data) {
        for (const auto& range : ranges) {
            freePackets.splice(DropRange(range));
        }
    }
    _data.clear();
    _evicting.clear();
    while (!_written.empty()) {
        DropWritten(_written.begin()->first);
    }
    const auto old = std::exchange(_piecesStatus, std::make_shared<PiecesStatus>((_size / BlockSize) + 1));
    for (std::size_t index = 0; index < old->Size(); ++index) {
        if (old->GetStatus(index) == PieceStatus::InFlight) {
            _piecesStatus->Grow(index + 1);
            _piecesStatus->SetStatus(index, PieceStatus::InFlight);
            MarkFetchStale(index);
        }
    }
    return freePackets;
}

void Leaf::CancelAllPendingJobs()
{
    // Iterative breadth-first traversal to avoid recursion (misc-no-recursion).
    std::vector<Leaf*> queue = { this };
    while (!queue.empty()) {
        Leaf* current = queue.back();
        queue.pop_back();
        for (auto& [blockIndex, jobs] : current->_pendingJobs) {
            TRACER() << "Cancelling " << jobs.size() << " pending jobs for block index " << blockIndex << " of file " << current->GetFullPath();
            for (auto& job : jobs) {
                job->Cancel();
            }
        }
        current->_pendingJobs.clear();
        for (auto& [name, child] : current->children) {
            queue.push_back(child.get());
        }
    }
}

void Leaf::UpdateAttributes(struct stat& attr)
{
    ShowPendingTimes(attr);
    if (!_linkTarget.empty() && (!_attributes || std::tie(_attributes->mtime.tv_sec, _attributes->mtime.tv_nsec) != std::tie(attr.st_mtim.tv_sec, attr.st_mtim.tv_nsec))) {
        // Another link may have taken the name while nobody watched.
        _linkTarget.clear();
    }
    _attributes = FileAttributes {
        .mode = attr.st_mode,
        .size = attr.st_size,
        .nlink = attr.st_nlink,
        .uid = attr.st_uid,
        .gid = attr.st_gid,
        .rdev = attr.st_rdev,
        .atime = attr.st_atim,
        .mtime = attr.st_mtim,
        .ctime = attr.st_ctim,
    };
    _attributesReceived = std::chrono::steady_clock::now();
}

void Leaf::ShowPendingTimes(struct stat& attr) const noexcept
{
    if (_pendingTimes.hasAtime) {
        attr.st_atim = _pendingTimes.atime;
    }
    if (_pendingTimes.hasMtime) {
        attr.st_mtim = _pendingTimes.mtime;
    }
}

void Leaf::ShowOwnChanges(struct stat& attr) const noexcept
{
    ShowPendingTimes(attr);
    if (S_ISREG(attr.st_mode)) { // NOLINT(bugprone-signed-bitwise)
        attr.st_size = static_cast<off_t>(_localSize.value_or(attr.st_size));
    }
}

void Leaf::InvalidateAttributes() noexcept
{
    _attributes.reset();
    SetNoXattrs(false);
    _linkTarget.clear();
    if (_tree != nullptr) {
        _changedAt = _tree->NextChange();
    }
}

void Leaf::SetNoXattrs(bool none) noexcept
{
    _noXattrsReceived = none ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point {};
}

bool Leaf::HasNoXattrs() const noexcept
{
    const auto received = _noXattrsReceived.load();
    return received != std::chrono::steady_clock::time_point {} && IsFresh(received);
}

void Leaf::SetLinkTarget(std::string target)
{
    _linkTarget = std::move(target);
    _linkTargetReceived = std::chrono::steady_clock::now();
}

const std::string* Leaf::GetLinkTarget() const noexcept
{
    return !_linkTarget.empty() && IsFresh(_linkTargetReceived) ? &_linkTarget : nullptr;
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

bool Leaf::ChangedSince(std::uint64_t changes) const noexcept
{
    return _changedAt > changes || (_tree != nullptr && _tree->GetAllChangedAt() > changes);
}

bool Leaf::NoteServerMtime(const timespec& mtime) noexcept
{
    const auto known = std::exchange(_serverMtime, mtime);
    return known && (known->tv_sec != mtime.tv_sec || known->tv_nsec != mtime.tv_nsec);
}

void Leaf::NoteMtimeSent(const timespec& mtime) noexcept
{
    _serverMtime = mtime;
    if (_tree != nullptr) {
        _changedAt = _tree->NextChange();
    }
}

void Leaf::NoteWriteSent(std::uintmax_t end, const timespec& now)
{
    ++_writesInFlight;
    NoteSizeSent(std::max<std::uintmax_t>(_localSize.value_or(_size), end));
    constexpr mode_t ClearedByWrite = S_ISUID | S_ISGID; // NOLINT(bugprone-signed-bitwise)
    if (_attributes && (_attributes->mode & ClearedByWrite) != 0) {
        InvalidateAttributes();
    } else {
        NoteOwnChange(now, true, 0);
    }
}

void Leaf::NoteTruncateSent(std::uintmax_t size)
{
    NoteSizeSent(size);
}

void Leaf::NoteSizeSent(std::uintmax_t size)
{
    ++_sizeChanges;
    _localSize = size;
}

void Leaf::NoteSizeAnswered() noexcept
{
    if (_sizeChanges > 0) {
        --_sizeChanges;
    }
    if (_sizeChanges == 0) {
        _localSize.reset();
    }
}

void Leaf::NoteOwnChange(const timespec& now, bool data, int links)
{
    if (_attributes) {
        _attributes->ctime = now;
        if (data) {
            _attributes->mtime = now;
        }
        // Some file systems do not count subdirectories: always 1.
        if (_attributes->nlink > 1) {
            _attributes->nlink += links;
        }
    }
    if (_tree != nullptr) {
        _changedAt = _tree->NextChange();
    }
}

void Leaf::SetAttributesLocally(struct stat& attr)
{
    UpdateAttributes(attr);
    if (_tree != nullptr) {
        _changedAt = _tree->NextChange();
    }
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
    if (ChangedSince(_listedSince)) {
        _listedUpTo = -1;
        return;
    }
    if (offset != 0 && next == offset) {
        SetChildrenKnown(true);
    }
    _listedUpTo = next;
}

void Leaf::NoteWriteFailed(int error) noexcept
{
    ++_failedWrites;
    _writeError = error;
}

void Leaf::NoteSynced(std::uint64_t syncId)
{
    for (const auto& [sent, writes] : _syncs) {
        if (sent == syncId) {
            _writesSynced = std::max(_writesSynced, writes);
        }
    }
    // Earlier ones may have failed without an answer.
    std::erase_if(_syncs, [syncId](const auto& sync) { return sync.first <= syncId; });
}

int Leaf::TakeWriteError(std::uint64_t& seen) const noexcept
{
    return std::exchange(seen, _failedWrites) == _failedWrites ? 0 : _writeError;
}

void Leaf::NoteWriteAnswered(const timespec* mtime) noexcept
{
    if (_writesInFlight > 0) {
        --_writesInFlight;
        ++_writesDone;
        NoteSizeAnswered();
    }
    // Writes that ran at the same time may be answered in the other order.
    if (mtime != nullptr && (!_serverMtime || std::pair(mtime->tv_sec, mtime->tv_nsec) > std::pair(_serverMtime->tv_sec, _serverMtime->tv_nsec))) {
        _serverMtime = *mtime;
    }
}

bool Leaf::IsFresh(std::chrono::steady_clock::time_point received) const noexcept
{
    return _tree == nullptr
        || (received > _tree->GetMetadataInvalidatedAt() && std::chrono::steady_clock::now() - received < _tree->GetMetadataLifetime());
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

void Leaf::SetTimesLocally(const timespec* atime, const timespec* mtime, const timespec& ctime)
{
    const bool wasPending = HasPendingTimes();
    if (atime != nullptr) {
        _pendingTimes.atime = *atime;
        _pendingTimes.hasAtime = true;
        if (_attributes) {
            _attributes->atime = *atime;
        }
    }
    if (mtime != nullptr) {
        _pendingTimes.mtime = *mtime;
        _pendingTimes.hasMtime = true;
        if (_attributes) {
            _attributes->mtime = *mtime;
        }
    }
    if (_attributes) {
        _attributes->ctime = ctime;
    }
    // A file out of the tree has no name on the server to set the times
    // through (the kernel writes the times of an unlinked file back late).
    if (!wasPending && HasPendingTimes() && _tree != nullptr && !_detached) {
        _tree->AddPendingTimes(shared_from_this());
    }
}

std::optional<struct stat> Leaf::GetCachedStat(std::uint64_t inode) const
{
    if (!_attributes || !IsFresh(_attributesReceived)) {
        return std::nullopt;
    }
    struct stat reply {};
    reply.st_ino = inode;
    reply.st_mode = _attributes->mode;
    reply.st_nlink = _attributes->nlink;
    reply.st_uid = _attributes->uid;
    reply.st_gid = _attributes->gid;
    reply.st_rdev = _attributes->rdev;
    // Writes and truncates keep the Leaf's size current, on its shard.
    reply.st_size = S_ISREG(_attributes->mode) ? static_cast<off_t>(_localSize.value_or(GetSize())) : _attributes->size; // NOLINT(bugprone-signed-bitwise)
    reply.st_atim = _attributes->atime;
    reply.st_mtim = _attributes->mtime;
    reply.st_ctim = _attributes->ctime;
    return reply;
}

PendingTimes Leaf::TakePendingTimes() noexcept
{
    return std::exchange(_pendingTimes, PendingTimes {});
}

std::shared_ptr<const void> Leaf::PinDisk(off_t offset, std::size_t size)
{
    std::erase_if(_diskReads, [](const auto& read) { return read.expired(); });
    const auto first = static_cast<std::size_t>(offset / BlockSize);
    const auto last = (static_cast<std::size_t>(offset) + std::max<std::size_t>(size, 1) - 1) / static_cast<std::size_t>(BlockSize);
    auto read = std::make_shared<const DiskRead>(first, last);
    _diskReads.push_back(read);
    return read;
}

std::optional<std::size_t> Leaf::GetFirstFreeableDiskBlock()
{
    std::erase_if(_diskReads, [](const auto& read) { return read.expired(); });
    std::set<std::size_t> beingRead;
    for (const auto& pin : _diskReads) {
        if (const auto read = pin.lock(); read != nullptr) {
            for (std::size_t index = read->first; index <= read->second; ++index) {
                beingRead.insert(index);
            }
        }
    }
    const auto block = std::ranges::find_if(_diskBlocks, [&](std::size_t index) { return !beingRead.contains(index) && !_storing.contains(index); });
    return block == _diskBlocks.end() ? std::nullopt : std::optional(*block);
}

std::pair<off_t, off_t> Leaf::GetDiskBlockHole(std::size_t index) const
{
    constexpr off_t Page = 4096;
    auto begin = static_cast<off_t>(index) * BlockSize;
    auto end = begin + BlockSize;
    if (index > 0 && !_diskBlocks.contains(index - 1)) {
        begin -= begin % Page;
    }
    if (!_diskBlocks.contains(index + 1)) {
        end += (Page - (end % Page)) % Page;
    }
    return { begin, end - begin };
}

void Leaf::RemoveDiskBlock(std::size_t index)
{
    _diskBlocks.erase(index);
    DropWritten(index);
    if (index < _piecesStatus->Size() && _piecesStatus->GetStatus(index) == PieceStatus::OnDisk) {
        _piecesStatus->SetStatus(index, PieceStatus::NotFound);
    }
}

void Leaf::RemoveCacheFile()
{
    if (!_hasCacheFile || _tree == nullptr) {
        return;
    }
    const auto path = _tree->GetCacheFolder() / GetCachePath();
    // Closed too: the space is freed when nobody has the file open.
    _tree->GetFileCache().Remove(path);
    std::error_code errCode;
    std::filesystem::remove(path, errCode);
    _hasCacheFile = false;
    for (const auto index : _storing) {
        // It goes to the deleted file.
        _evicting.erase(index);
    }
    _tree->NoteCacheFileRemoved(_diskBlocks.size());
    while (!_diskBlocks.empty()) {
        RemoveDiskBlock(*_diskBlocks.begin());
    }
}

std::shared_ptr<Leaf> Leaf::FinishFetch()
{
    if (_fetches > 0) {
        --_fetches;
        if (_tree != nullptr) {
            _tree->NoteFetches(-1);
        }
        if (_fetches == 0) {
            return std::move(_fetchPin);
        }
    }
    return shared_from_this();
}

} // namespace FastTransport::FileSystem
