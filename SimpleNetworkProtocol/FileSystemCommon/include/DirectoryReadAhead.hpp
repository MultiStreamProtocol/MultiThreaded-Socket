#pragma once

#include <chrono>
#include <cstddef>
#include <filesystem>
#include <map>
#include <memory>
#include <unordered_map>
#include <unordered_set>

namespace FastTransport::FileSystem {

class Leaf;

// Client, main queue: which directories to ask for before the application opens them.
//
// An application that opens a directory and then one in it is likely to walk through the tree
// (find, cp -r, ls -R). From then on the next directories in the order of such a walk are
// asked for, a few at first, and twice as many with each one that is opened.
class DirectoryReadAhead {
public:
    static constexpr std::size_t FirstWindow = 8;
    static constexpr std::size_t MaxWindow = 128;
    // In the directories that were not opened yet.
    static constexpr std::size_t MaxEntries = 20000;
    // Without an opened directory for so long the walk is over.
    static constexpr std::chrono::seconds Pause { 5 };

    using Time = std::chrono::steady_clock::time_point;

    // The application opens `directory`.
    void NoteOpened(Leaf& directory, Time now);
    // The next directory to ask for, or nullptr. It counts as asked for.
    [[nodiscard]] std::shared_ptr<Leaf> TakeNext();
    // The server has sent what is in `directory`, or nothing (`known`).
    void NoteAnswered(Leaf& directory, bool known);

private:
    void AddDirectoriesIn(const Leaf& directory);

    // 0: nobody walks.
    std::size_t _window = 0;
    Time _lastOpened;
    // Where the walk is.
    std::filesystem::path _position;
    // Only compared: they may be gone.
    std::unordered_set<const Leaf*> _opened;
    // Asked for and not opened yet, with the number of entries.
    std::unordered_map<const Leaf*, std::size_t> _ahead;
    std::size_t _entriesAhead = 0;
    // Paths compare name by name, so they are in the order of a walk.
    std::map<std::filesystem::path, std::weak_ptr<Leaf>> _candidates;
};

} // namespace FastTransport::FileSystem
