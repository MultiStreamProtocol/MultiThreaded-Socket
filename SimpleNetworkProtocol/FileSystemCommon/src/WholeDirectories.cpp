#include "WholeDirectories.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "FileReadAhead.hpp"
#include "Leaf.hpp"

namespace FastTransport::FileSystem {

void WholeDirectories::NoteOpened(const Leaf& file, Time now)
{
    if (_bytes == 0) {
        _lastArrived = now;
    } else if (now - _lastArrived > FileReadAhead::Pause) {
        // They went with a connection.
        _files.clear();
        _onTheWay.clear();
        _bytes = 0;
        _lastArrived = now;
    }
    const auto* const parent = file.GetParent();
    if (parent == nullptr || file.IsDetached() || !FileReadAhead::IsWorthFetching(file)) {
        return;
    }
    auto& directory = Find(*parent, now);
    directory.opened.insert(&file);
    if (directory.opened.size() >= directory.needed && file.GetName().native() > directory.last) {
        AddFilesOf(*parent, directory);
    }
}

std::shared_ptr<Leaf> WholeDirectories::TakeNext()
{
    while (_onTheWay.size() < MaxOnTheWay && !_files.empty()) {
        const auto next = std::move(_files.front());
        _files.pop_front();
        auto file = next.leaf.lock();
        if (file != nullptr && _onTheWay.emplace(file.get(), next.size).second) {
            return file;
        }
        _bytes -= next.size;
    }
    return nullptr;
}

void WholeDirectories::NoteArrived(const Leaf& file, Time now)
{
    const auto found = _onTheWay.find(&file);
    if (found != _onTheWay.end()) {
        _bytes -= found->second;
        _onTheWay.erase(found);
        _lastArrived = now;
    }
}

WholeDirectories::Directory& WholeDirectories::Find(const Leaf& directory, Time now)
{
    std::erase_if(_directories, [now](const Directory& known) { return now - known.lastOpened > FileReadAhead::Pause || known.leaf.expired(); });
    const auto found = std::ranges::find_if(_directories, [&directory](const Directory& known) { return known.leaf.lock().get() == &directory; });
    if (found != _directories.end()) {
        std::rotate(found, found + 1, _directories.end());
    } else {
        if (_directories.size() == MaxDirectories) {
            _directories.erase(_directories.begin());
        }
        _directories.push_back({ .leaf = directory.weak_from_this(), .lastOpened = now, .opened = {}, .last = {} });
    }
    _directories.back().lastOpened = now;
    return _directories.back();
}

void WholeDirectories::AddFilesOf(const Leaf& leaf, Directory& directory)
{
    const auto& children = leaf.GetChildren();
    std::vector<File> files;
    std::uintmax_t bytes = 0;
    std::size_t entries = 0;
    const std::string* last = nullptr;
    // Those the client does not know yet have their turn later.
    const auto knownUpTo = leaf.Directory().KnownUpTo();
    for (auto child = children.upper_bound(directory.last); child != children.end() && entries < MaxPortion; ++child) {
        if (knownUpTo && child->first > *knownUpTo) {
            break;
        }
        const auto& file = child->second;
        if (FileReadAhead::IsWorthFetching(*file) && !directory.opened.contains(file.get())) {
            const std::uintmax_t size = file->GetSize();
            if (_bytes + bytes + size > MaxBytes) {
                break;
            }
            bytes += size;
            files.push_back({ .leaf = file, .size = size });
        }
        ++entries;
        last = &file->GetName().native();
    }
    directory.needed = std::max(MinOpened, (directory.passed + entries) / FilesPerOpened);
    if (last == nullptr || directory.opened.size() < directory.needed) {
        return;
    }
    directory.last = *last;
    directory.passed += entries;
    _bytes += bytes;
    _files.insert(_files.end(), files.begin(), files.end());
}

} // namespace FastTransport::FileSystem
