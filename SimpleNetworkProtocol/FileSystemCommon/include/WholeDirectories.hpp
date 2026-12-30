#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace FastTransport::FileSystem {

class Leaf;

// Client, main queue, a part of FileReadAhead: the small files of a directory an application
// reads in no order.
//
// Which one is next cannot be guessed. After a few of them others are fetched, in the order of
// the names, and more when the application opens one that was not asked for.
class WholeDirectories {
public:
    // So many different files have to be opened first.
    static constexpr std::size_t MinOpened = 4;
    // No more are fetched for each one that was opened: a few out of many (headers of a
    // compiler) are not worth the others.
    static constexpr std::size_t FilesPerOpened = 32;
    // Of the files asked for that are not here yet, those of all directories.
    static constexpr std::uintmax_t MaxBytes = std::uintmax_t { 4 } * 1024 * 1024;
    static constexpr std::size_t MaxOnTheWay = 128;
    // Entries to look at for one opened file.
    static constexpr std::size_t MaxPortion = 1024;
    // The ones used last are remembered.
    static constexpr std::size_t MaxDirectories = 64;

    using Time = std::chrono::steady_clock::time_point;

    // The application opens `file` to read it, and it is not the next one of a run.
    void NoteOpened(const Leaf& file, Time now);
    // The next file to fetch, or nullptr.
    [[nodiscard]] std::shared_ptr<Leaf> TakeNext();
    // It is here, or will not come.
    void NoteArrived(const Leaf& file, Time now);

private:
    struct Directory {
        std::weak_ptr<const Leaf> leaf;
        Time lastOpened;
        std::unordered_set<const Leaf*> opened; // only compared: they may be gone
        std::string last; // the entries up to this one were asked for
        std::size_t passed = 0; // how many they are
        std::size_t needed = MinOpened; // opened files, before the next ones are asked for
    } __attribute__((aligned(128)));
    struct File {
        std::weak_ptr<Leaf> leaf;
        std::uintmax_t size;
    } __attribute__((aligned(32)));

    Directory& Find(const Leaf& directory, Time now);
    void AddFilesOf(const Leaf& leaf, Directory& directory);

    std::vector<Directory> _directories; // the one used last is at the end
    std::deque<File> _files; // to be asked for
    std::unordered_map<const Leaf*, std::uintmax_t> _onTheWay;
    std::uintmax_t _bytes = 0; // of both
    Time _lastArrived;
};

} // namespace FastTransport::FileSystem
