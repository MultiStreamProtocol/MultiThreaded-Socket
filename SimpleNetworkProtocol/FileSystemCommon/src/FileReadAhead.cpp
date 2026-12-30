#include "FileReadAhead.hpp"

#include <algorithm>
#include <cstddef>
#include <filesystem>
#include <functional>
#include <iterator>
#include <memory>
#include <utility>

#include "Leaf.hpp"

namespace FastTransport::FileSystem {

namespace {
    // Looks for the file after another one. It runs on the main queue, so it gives up
    // after so many entries.
    class Search {
    public:
        explicit Search(FileReadAhead::Order order)
            : _order(order)
        {
        }

        // The next regular file in the same directory.
        std::shared_ptr<Leaf> NextInDirectory(const Leaf& file)
        {
            const auto* const directory = file.GetParent();
            if (directory == nullptr || file.IsDetached()) {
                return nullptr;
            }
            auto next = EntryAfter(*directory, &file);
            while (next != nullptr && next->GetType() != std::filesystem::file_type::regular) {
                next = EntryAfter(*directory, next.get());
            }
            return next;
        }

        // The next one in the order of a walk through the tree, in `top` (nullptr: anywhere).
        // `certain`: nothing if it may be in a directory the client does not know.
        std::shared_ptr<Leaf> NextInTree(const Leaf& file, const Leaf* top, bool certain)
        {
            const Leaf* directory = file.IsDetached() ? nullptr : file.GetParent();
            const Leaf* last = &file;
            while (directory != nullptr && _left > 0) {
                auto next = EntryAfter(*directory, last);
                if (next == nullptr) {
                    if (directory == top) {
                        return nullptr;
                    }
                    last = directory;
                    directory = directory->GetParent();
                } else if (next->GetType() == std::filesystem::file_type::regular) {
                    return next;
                } else if (next->GetType() == std::filesystem::file_type::directory) {
                    if (certain && next->GetChildren().empty() && !next->Directory().ChildrenKnown()) {
                        return nullptr;
                    }
                    // The tree holds it.
                    directory = next.get();
                    last = nullptr;
                } else {
                    last = next.get();
                }
            }
            return nullptr;
        }

    private:
        // The entry after `child` in `directory`, or the first one.
        std::shared_ptr<Leaf> EntryAfter(const Leaf& directory, const Leaf* child)
        {
            const auto& children = directory.GetChildren();
            const std::size_t cost = _order == FileReadAhead::Order::Name ? 1 : children.size() + 1;
            if (cost > _left) {
                _left = 0;
                return nullptr;
            }
            _left -= cost;
            if (_order == FileReadAhead::Order::Name) {
                const auto next = child == nullptr ? children.begin() : children.upper_bound(child->GetName().native());
                return next == children.end() ? nullptr : next->second;
            }
            // The address is the inode number the application sees.
            const std::less<> before;
            const std::shared_ptr<Leaf>* next = nullptr;
            for (const auto& [name, entry] : children) {
                if ((child == nullptr || before(child, entry.get())) && (next == nullptr || before(entry.get(), next->get()))) {
                    next = &entry;
                }
            }
            return next == nullptr ? nullptr : *next;
        }

        FileReadAhead::Order _order;
        std::size_t _left = 10000;
    };

    bool IsIn(const Leaf& leaf, const Leaf& directory)
    {
        const auto* parent = leaf.GetParent();
        while (parent != nullptr && parent != &directory) {
            parent = parent->GetParent();
        }
        return parent != nullptr;
    }
} // namespace

bool FileReadAhead::IsWorthFetching(const Leaf& file)
{
    return file.GetType() == std::filesystem::file_type::regular && file.GetSize() > 0 && std::cmp_less_equal(file.GetSize(), Leaf::BlockSize) && file.CanOpenLocally();
}

void FileReadAhead::NoteOpened(Leaf& file, Time now)
{
    const auto last = _last.lock();
    if (now - std::exchange(_lastOpened, now) > Pause) {
        _window = 0;
        _deep = false;
        DropAhead();
        _wholeDirectories.NoteOpened(file, now);
    } else if (last.get() == &file) {
        return;
    } else if (TakeAhead(file)) {
        _window = std::min(_window * 2, MaxWindow);
    } else if (last != nullptr && (Follow(file, *last, Order::Name) || Follow(file, *last, Order::Inode))) {
        _window = std::max(_window, FirstWindow);
        DropAhead();
        _cursor = file.weak_from_this();
    } else {
        // Another application, or several read the files at the same time, or in no order.
        _wholeDirectories.NoteOpened(file, now);
        _window /= 2;
        if (_window < FirstWindow) {
            _window = 0;
            DropAhead();
        }
        if (_window > 0) {
            return;
        }
    }
    _last = file.weak_from_this();
}

bool FileReadAhead::Follow(Leaf& file, const Leaf& last, Order order)
{
    if (Search(order).NextInDirectory(last).get() == &file) {
        _order = order;
        _deep = false;
        return true;
    }
    if (Search(order).NextInTree(last, nullptr, false).get() != &file) {
        return false;
    }
    const auto top = _top.lock();
    if (!_deep || top == nullptr || !IsIn(file, *top)) {
        auto* directory = last.GetParent();
        while (directory != nullptr && !IsIn(file, *directory)) {
            directory = directory->GetParent();
        }
        _top = directory != nullptr ? directory->weak_from_this() : std::weak_ptr<Leaf>();
    }
    _order = order;
    _deep = true;
    return true;
}

std::shared_ptr<Leaf> FileReadAhead::TakeNext()
{
    if (auto next = TakeNextOfRun(); next != nullptr) {
        return next;
    }
    return _wholeDirectories.TakeNext();
}

std::shared_ptr<Leaf> FileReadAhead::TakeNextOfRun()
{
    while (_ahead.size() < _window && _bytesAhead < MaxBytes) {
        const auto cursor = _cursor.lock();
        const auto top = _top.lock();
        if (cursor == nullptr || (_deep && top == nullptr)) {
            return nullptr;
        }
        auto next = _deep ? Search(_order).NextInTree(*cursor, top.get(), true) : Search(_order).NextInDirectory(*cursor);
        if (next == nullptr) {
            return nullptr;
        }
        _cursor = next;
        const bool fetch = IsWorthFetching(*next);
        const auto size = fetch ? next->GetSize() : 0;
        _ahead.push_back({ .leaf = next.get(), .size = size });
        _bytesAhead += size;
        if (fetch) {
            return next;
        }
    }
    return nullptr;
}

FileReadAhead::Handle FileReadAhead::TakeHandle(RemoteFileId remoteFile)
{
    const auto found = _handles.find(remoteFile);
    if (found == _handles.end()) {
        return {};
    }
    auto handle = std::move(found->second);
    _handles.erase(found);
    _wholeDirectories.NoteArrived();
    return handle;
}

bool FileReadAhead::TakeAhead(const Leaf& file)
{
    const auto found = std::ranges::find(_ahead, &file, &Ahead::leaf);
    if (found == _ahead.end()) {
        return false;
    }
    const auto end = std::next(found);
    std::for_each(_ahead.begin(), end, [this](const Ahead& ahead) { _bytesAhead -= ahead.size; });
    _ahead.erase(_ahead.begin(), end);
    return true;
}

void FileReadAhead::DropAhead()
{
    _ahead.clear();
    _bytesAhead = 0;
    _cursor.reset();
}

} // namespace FastTransport::FileSystem
