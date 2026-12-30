#include "WholeDirectories.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <utility>

#include "FileReadAhead.hpp"
#include "Leaf.hpp"

namespace FastTransport::FileSystem {

void WholeDirectories::NoteOpened(const Leaf& file, Time now)
{
    _free = now - std::exchange(_lastOpened, now) > FileReadAhead::Pause ? MaxOnTheWay : std::min(_free + 1, MaxOnTheWay);
    const auto* const parent = file.GetParent();
    if (parent == nullptr || file.IsDetached() || !FileReadAhead::IsWorthFetching(file) || parent->GetChildren().size() > MaxEntries) {
        return;
    }
    auto& directory = Find(*parent, now);
    if (directory.done) {
        return;
    }
    directory.opened.insert(&file);
    // One directory after another. This one has its turn when another file of it is opened.
    if (_files.empty() && directory.opened.size() >= std::max(MinOpened, parent->GetChildren().size() / FilesPerOpened)) {
        AddFilesOf(*parent, directory);
    }
}

std::shared_ptr<Leaf> WholeDirectories::TakeNext()
{
    while (_free > 0 && !_files.empty()) {
        auto file = _files.front().lock();
        _files.pop_front();
        if (file != nullptr) {
            --_free;
            return file;
        }
    }
    return nullptr;
}

void WholeDirectories::NoteArrived()
{
    _free = std::min(_free + 1, MaxOnTheWay);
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
        _directories.push_back({ .leaf = directory.weak_from_this(), .lastOpened = now, .opened = {} });
    }
    _directories.back().lastOpened = now;
    return _directories.back();
}

void WholeDirectories::AddFilesOf(const Leaf& leaf, Directory& directory)
{
    directory.done = true;
    std::uintmax_t bytes = 0;
    for (const auto& [name, child] : leaf.GetChildren()) {
        if (!FileReadAhead::IsWorthFetching(*child) || directory.opened.contains(child.get())) {
            continue;
        }
        bytes += child->GetSize();
        if (bytes > FileReadAhead::MaxBytes) {
            _files.clear();
            return;
        }
        _files.push_back(child);
    }
}

} // namespace FastTransport::FileSystem
