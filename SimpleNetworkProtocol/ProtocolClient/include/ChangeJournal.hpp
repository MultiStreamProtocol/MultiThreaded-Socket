#pragma once

#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <memory>
#include <mutex>
#include <set>
#include <span>
#include <stop_token>
#include <string>
#include <sys/types.h>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "FileCache/CacheFile.hpp"
#include "JournalContext.hpp"
#include "JournalSegments.hpp"
#include "SharedPackets.hpp"
#include "UnfinishedChanges.hpp"

namespace FastTransport::TaskQueue {

// Client: the changes confirmed to applications that the server has not
// answered yet, in files that outlive the process. The next client sends them
// (JournalReplay).
//
// The files are mapped: a record is in the page cache once it is copied, so it
// survives a crash of the client, but not one of the system. On a slow disk that
// copy may take seconds, so a thread of the journal makes it. The application does
// not wait for it: a crash of the client may undo the last changes, though they
// were confirmed. But never an earlier one and not a later one: a record is
// written only when those before it are, or the server has answered them.
//
// The data of a write is in the client's cache file already: then the record only
// says where (Place), and the file is kept as long as the record needs it. A later
// write may have changed the bytes there: that one has a record too, or was not
// confirmed, so sending both in order gives what the client saw.
//
// Place, GetData and GetWritten may be called on any thread, the others on the
// main queue.
class ChangeJournal {
public:
    using FileData = UnfinishedChanges::FileData;
    using Record = UnfinishedChanges::Record;
    // Of an earlier client.
    using Unfinished = UnfinishedChanges::Client;

    static constexpr std::size_t SegmentSize = JournalSegments::Size;
    using Bytes = std::shared_ptr<const std::vector<std::byte>>;
    // In the packets it is sent with.
    using Data = Protocol::SharedPackets::Ptr;
    using CacheFile = std::shared_ptr<const FileSystem::FileCache::CacheFile>;
    // Where the data of a record goes.
    enum class DataPlace : std::uint8_t {
        Journal,
        // Place tells.
        ToldLater,
    };
    // The data of a record: in the journal, or in a cache file.
    struct Written {
        std::span<const std::byte> bytes;
        FileData file;
    } __attribute__((aligned(128)));

    // Throws if another process uses the directory. The cache files are in
    // `cacheFolder`.
    ChangeJournal(std::filesystem::path directory, std::filesystem::path cacheFolder);
    explicit ChangeJournal(const std::filesystem::path& directory)
        : ChangeJournal(directory, directory.parent_path())
    {
    }
    ChangeJournal(const ChangeJournal&) = delete;
    ChangeJournal(ChangeJournal&&) = delete;
    ChangeJournal& operator=(const ChangeJournal&) = delete;
    ChangeJournal& operator=(ChangeJournal&&) = delete;
    // Writes what is left to the disk: that survives a reboot too.
    ~ChangeJournal();

    // Whose changes follow, and of which exported directory. Before it nothing
    // can be added.
    void SetOwner(std::uint64_t client, std::uint64_t share);
    // False if the owner is not known, or a change could not be written, until the
    // server has it and there is room: changes must not be confirmed then before the
    // server has them. Tries again meanwhile.
    [[nodiscard]] bool IsReady();
    // The record is `head` and then `data`, which may be null. Returns at once.
    // False if it was not taken: there is no owner.
    bool Add(std::uint64_t request, const JournalContext& context, Bytes head, Data data, DataPlace place);
    bool Add(std::uint64_t request, const JournalContext& context, Bytes head, Data data) { return Add(request, context, std::move(head), std::move(data), DataPlace::Journal); }
    // For DataPlace::ToldLater: all the data is in `file` at `offset`, and stays
    // there until Answered, or it is nowhere (null) and goes into the journal.
    // Until this, neither it nor what was added later is written.
    void Place(std::uint64_t request, CacheFile file, off_t offset);
    // Nobody calls Place any more: the data that waits for it goes into the journal.
    void PlaceRest();
    // The `data` of a record not answered yet, as long as it is not written.
    [[nodiscard]] Data GetData(std::uint64_t request) const;
    // And then: good until Answered.
    [[nodiscard]] Written GetWritten(std::uint64_t request) const;
    // One that is not written yet need not be any more.
    void Answered(std::uint64_t request);
    [[nodiscard]] std::size_t Size() const;
    // Waits until all is written that can be: what waits for Place cannot.
    void Drain();

    [[nodiscard]] const std::vector<Unfinished>& GetUnfinished() const noexcept { return _unfinished.Get(); }
    // The names of the cache files with their data.
    [[nodiscard]] std::set<std::filesystem::path> GetCacheFiles() const { return _unfinished.GetCacheFiles(); }
    // Its changes are on the server.
    void DropUnfinished(std::uint64_t client) { _unfinished.Drop(client); }

    // For a test: the files stay as they are, as after a crash of the process, or
    // of the system.
    void Abandon(bool rebooted);
    // For a test: a crash now would lose changes.
    [[nodiscard]] bool HasUnwritten() const;
    // For a test: while paused nothing is written, as if the disk was slow.
    void Pause(bool paused);

private:
    enum class State : std::uint8_t {
        // Until Place.
        Unplaced,
        Queued,
        Writing,
        Written,
        // There was no room, or none for one before it (_unsaved).
        Failed,
        // Answered before it was written.
        Dropped,
    };
    struct Entry {
        std::uint64_t request;
        std::vector<std::byte> context;
        // Until it is written.
        Bytes head;
        Data data;
        State state;
        // Once it is written.
        JournalSegments::Record written;
        // Set if the data is there.
        CacheFile file;
        off_t fileOffset;
        std::size_t dataSize;
    } __attribute__((aligned(128)));
    struct Task {
        enum class Kind : std::uint8_t {
            Write,
            // The entry was answered.
            Release,
            SetOwner,
            // Look whether there is room again.
            Retry,
        };
        Kind kind;
        std::shared_ptr<Entry> entry;
        std::uint64_t client;
        std::uint64_t share;
    } __attribute__((aligned(64)));

    // The cache files of the records that are left, to the disk.
    [[nodiscard]] bool SyncCacheFiles() const;

    void Push(Task&& task);
    // The next task does not have to wait for Place.
    [[nodiscard]] bool CanGoOn() const;
    void NoteFailed(Entry& entry);
    void Run(const std::stop_token& stop);
    // On the journal's thread.
    void Execute(const Task& task);
    void WriteEntry(Entry& entry);

    std::filesystem::path _directory;
    int _lock = -1;
    UnfinishedChanges _unfinished;
    // Of the journal's thread, once it runs.
    JournalSegments _segments;

    mutable std::mutex _mutex;
    // Under _mutex, as is what the entries hold; the thread reads the bytes of
    // the one it writes without it.
    std::condition_variable_any _wake;
    std::condition_variable _idle;
    std::deque<Task> _tasks;
    std::unordered_map<std::uint64_t, std::shared_ptr<Entry>> _entries;
    std::uint64_t _owner = 0;
    std::uint64_t _ownerShare = 0;
    bool _busy = false;
    bool _paused = false;
    // JournalSegments::HasFailed, for the main queue.
    bool _failed = false;
    bool _retrying = false;
    // Entries in the state Failed.
    std::size_t _unsaved = 0;
    bool _isAbandoned = false;

    std::jthread _thread;
};

} // namespace FastTransport::TaskQueue
