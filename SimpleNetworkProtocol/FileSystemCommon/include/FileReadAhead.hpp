#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <unordered_map>

#include "RemoteFileHandle.hpp"
#include "WholeDirectories.hpp"

namespace FastTransport::FileSystem {

class Leaf;
struct FileHandle;

// Client, main queue: which small files to fetch before the application opens them.
//
// An application that opens a file and then the next one of the directory is likely to go on
// (cat *, cp -r, grep -r). From then on the files after it are asked for, a few at first,
// and twice as many with each one that is opened. The next one is that in the order of the
// names, as in a listing, or of the inode numbers: cp sorts by them. Files opened in no order
// are left to WholeDirectories.
class FileReadAhead {
public:
    static constexpr std::size_t FirstWindow = 8;
    static constexpr std::size_t MaxWindow = 128;
    // Of the files that were not opened yet.
    static constexpr std::uintmax_t MaxBytes = std::uintmax_t { 4 } * 1024 * 1024;
    // Without an opened file for so long the run is over.
    static constexpr std::chrono::seconds Pause { 5 };

    using Time = std::chrono::steady_clock::time_point;

    // The application opens `file` to read it.
    void NoteOpened(Leaf& file, Time now);
    // The next file to fetch, or nullptr. It counts as fetched.
    [[nodiscard]] std::shared_ptr<Leaf> TakeNext();

    // One block brings the whole file, and the client may open it itself.
    [[nodiscard]] static bool IsWorthFetching(const Leaf& file);

    // The handles the client itself has opened to fetch these files, until the data came.
    struct Handle {
        FileHandle* handle = nullptr;
        std::shared_ptr<Leaf> leaf;
    } __attribute__((aligned(32)));
    void NoteHandle(RemoteFileId remoteFile, Handle handle) { _handles.insert_or_assign(remoteFile, std::move(handle)); }
    [[nodiscard]] Handle TakeHandle(RemoteFileId remoteFile);
    // A file from TakeNext is here, or will not come: another one may be fetched.
    void NoteArrived(const Leaf& file, Time now) { _wholeDirectories.NoteArrived(file, now); }

    enum class Order : std::uint8_t {
        Name,
        Inode,
    };

private:
    struct Ahead {
        const Leaf* leaf; // only compared: it may be gone
        std::uintmax_t size;
    } __attribute__((aligned(16)));

    // Whether `file` is the one after `last` in this order. The run goes on from it then.
    bool Follow(Leaf& file, const Leaf& last, Order order);
    // Whether it was among those ahead. The ones before it are skipped.
    bool TakeAhead(const Leaf& file);
    void DropAhead();
    std::shared_ptr<Leaf> TakeNextOfRun();

    // 0: no run.
    std::size_t _window = 0;
    Time _lastOpened;
    std::weak_ptr<Leaf> _last;
    Order _order = Order::Name;
    // The run goes on into other directories, but not out of _top. Otherwise it
    // passes over the directories between the files.
    bool _deep = false;
    std::weak_ptr<Leaf> _top;
    // The files after the one opened last, in order, up to _cursor. The large ones too:
    // they are not fetched.
    std::deque<Ahead> _ahead;
    std::uintmax_t _bytesAhead = 0;
    std::weak_ptr<Leaf> _cursor;
    std::unordered_map<RemoteFileId, Handle> _handles;
    WholeDirectories _wholeDirectories;
};

} // namespace FastTransport::FileSystem
