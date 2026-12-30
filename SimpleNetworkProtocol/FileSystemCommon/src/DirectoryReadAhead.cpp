#include "DirectoryReadAhead.hpp"

#include <algorithm>
#include <cstddef>
#include <filesystem>
#include <memory>

#include "Leaf.hpp"

namespace FastTransport::FileSystem {

void DirectoryReadAhead::NoteOpened(Leaf& directory, Time now)
{
    if (now - _lastOpened > Pause) {
        *this = {};
    }
    _lastOpened = now;
    _position = directory.GetFullPath();
    const auto ahead = _ahead.find(&directory);
    if (ahead != _ahead.end()) {
        _entriesAhead -= ahead->second;
        _ahead.erase(ahead);
        _window = std::min(_window * 2, MaxWindow);
    } else if (const auto* const parent = directory.GetParent(); _window == 0 && parent != nullptr && _opened.contains(parent)) {
        _window = FirstWindow;
        AddDirectoriesIn(*parent);
    }
    _opened.insert(&directory);
    if (_window > 0) {
        AddDirectoriesIn(directory);
    }
}

std::shared_ptr<Leaf> DirectoryReadAhead::TakeNext()
{
    while (_ahead.size() < _window && _entriesAhead < MaxEntries && !_candidates.empty()) {
        auto next = _candidates.upper_bound(_position);
        if (next == _candidates.end()) {
            next = _candidates.begin();
        }
        const auto directory = next->second.lock();
        _candidates.erase(next);
        if (directory != nullptr && directory->Directory().TakeListingTurn()) {
            _ahead.emplace(directory.get(), 0);
            return directory;
        }
    }
    return nullptr;
}

void DirectoryReadAhead::NoteAnswered(Leaf& directory, bool known)
{
    const auto ahead = _ahead.find(&directory);
    if (ahead != _ahead.end()) {
        if (known) {
            ahead->second = directory.GetChildren().size();
            _entriesAhead += ahead->second;
        } else {
            _ahead.erase(ahead);
        }
    } else if (!_opened.contains(&directory)) {
        return;
    }
    if (_window > 0) {
        AddDirectoriesIn(directory);
    }
}

void DirectoryReadAhead::AddDirectoriesIn(const Leaf& directory)
{
    const auto path = directory.GetFullPath();
    for (const auto& [name, child] : directory.GetChildren()) {
        if (child->GetType() == std::filesystem::file_type::directory && !child->Directory().ChildrenKnown()) {
            _candidates.insert_or_assign(path / name, child);
        }
    }
}

} // namespace FastTransport::FileSystem
