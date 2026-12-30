#pragma once

#include <chrono>
#include <cstddef>
#include <deque>
#include <memory>
#include <unordered_set>
#include <vector>

namespace FastTransport::FileSystem {

class Leaf;

// Client, main queue, a part of FileReadAhead: the small files of a directory an application
// reads in no order.
//
// Which one is next cannot be guessed. After a few of them all the others are fetched, if they
// are not too much together.
class WholeDirectories {
public:
    // So many different files have to be opened first, and one of FilesPerOpened in the
    // directory: a few out of many (headers of a compiler) are not worth the others.
    static constexpr std::size_t MinOpened = 4;
    static constexpr std::size_t FilesPerOpened = 32;
    // Larger directories are left alone.
    static constexpr std::size_t MaxEntries = 10000;
    // At the same time. The next one is asked for when one is here.
    static constexpr std::size_t MaxOnTheWay = 128;
    // The ones used last are remembered.
    static constexpr std::size_t MaxDirectories = 64;

    using Time = std::chrono::steady_clock::time_point;

    // The application opens `file` to read it, and it is not the next one of a run.
    void NoteOpened(const Leaf& file, Time now);
    // The next file to fetch, or nullptr.
    [[nodiscard]] std::shared_ptr<Leaf> TakeNext();
    void NoteArrived();

private:
    struct Directory {
        std::weak_ptr<const Leaf> leaf;
        Time lastOpened;
        std::unordered_set<const Leaf*> opened; // only compared: they may be gone
        bool done = false; // fetched, or too much
    } __attribute__((aligned(128)));

    Directory& Find(const Leaf& directory, Time now);
    void AddFilesOf(const Leaf& leaf, Directory& directory);

    std::vector<Directory> _directories; // the one used last is at the end
    std::deque<std::weak_ptr<Leaf>> _files;
    // How many may be asked for now. A file that turns out to be in the cache does not arrive,
    // so each open gives one back too.
    std::size_t _free = MaxOnTheWay;
    Time _lastOpened;
};

} // namespace FastTransport::FileSystem
