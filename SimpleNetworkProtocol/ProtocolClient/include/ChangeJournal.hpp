#pragma once

#include <array>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <functional>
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
#include "FileKind.hpp"
#include "RemoteFileHandle.hpp"
#include "SharedPackets.hpp"

namespace FastTransport::FileSystem {
class Leaf;
} // namespace FastTransport::FileSystem

namespace FastTransport::TaskQueue {

// What a server that never heard of the client must be told before a change,
// so that the IDs in the request mean something.
struct JournalContext {
    // A file or directory, where it is when the server gets the request.
    struct Place {
        std::uint64_t inode;
        std::uint64_t parent;
        FileKind kind;
        std::string name;
    } __attribute__((aligned(64)));
    // NOLINTBEGIN(misc-non-private-member-variables-in-classes)
    // Parents first.
    std::vector<Place> places;
    // Open for writing.
    FileSystem::RemoteFileId file = FileSystem::RemoteFileId::Invalid;
    std::uint64_t fileInode = 0;
    // What the request itself makes.
    std::uint64_t createdInode = 0;
    FileSystem::RemoteFileId createdFile = FileSystem::RemoteFileId::Invalid;

    // A rename takes the entry from here.
    std::uint64_t renamedParent = 0;
    std::string renamedName;
    // It is not done in the client's tree until the answer.
    bool renameWaits = false;

    // The places of `leaf` and the directories it is in.
    void Need(const FileSystem::Leaf& leaf);
    // Nothing was needed: the request does not go into the journal.
    [[nodiscard]] bool Empty() const noexcept { return !needed; }

    // Of Need; not in the journal.
    bool needed = false;
    const FileSystem::Leaf* lastParent = nullptr;
    // NOLINTEND(misc-non-private-member-variables-in-classes)
} __attribute__((aligned(128)));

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
    // Data that is in a cache file.
    struct FileData {
        std::filesystem::path file;
        off_t offset = 0;
        std::size_t size = 0; // 0: there is none
    } __attribute__((aligned(64)));
    struct Record {
        JournalContext context;
        std::uint64_t request;
        // Of the file, which is mapped as long as there is a record of it.
        std::span<const std::byte> content;
        std::shared_ptr<const void> file;
        // What the message goes on with, if that is in a cache file.
        FileData data;
    } __attribute__((aligned(128)));
    // Of an earlier client.
    struct Unfinished {
        std::uint64_t client;
        std::uint64_t share;
        std::vector<Record> records;
        std::vector<std::filesystem::path> files;
        // Names in the cache folder.
        std::set<std::filesystem::path> cacheFiles;
    } __attribute__((aligned(128)));

    static constexpr std::size_t SegmentSize = 8UL * 1024 * 1024;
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

    [[nodiscard]] const std::vector<Unfinished>& GetUnfinished() const noexcept { return _unfinished; }
    // The names of the cache files with their data.
    [[nodiscard]] std::set<std::filesystem::path> GetCacheFiles() const;
    // Its changes are on the server.
    void DropUnfinished(std::uint64_t client);

    // For a test: the files stay as they are, as after a crash of the process, or
    // of the system.
    void Abandon(bool rebooted);
    // For a test: a crash now would lose changes.
    [[nodiscard]] bool HasUnwritten() const;
    // For a test: while paused nothing is written, as if the disk was slow.
    void Pause(bool paused);

private:
    using BootId = std::array<char, 40>;
    struct Segment;
    struct SegmentHeader;
    struct RecordHeader;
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
        std::span<const std::byte> written;
        Segment* segment;
        RecordHeader* header;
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
    static constexpr std::size_t MaxSpare = 6;

    static BootId ReadBootId();
    void ReadUnfinished();
    void ReadFile(const std::filesystem::path& file);
    // False if the cache file `name` has not all of it.
    [[nodiscard]] bool FindData(Record& record, const std::string& name, std::uint64_t offset, std::uint64_t size) const;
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
    // Makes room for a record; false if there is none.
    [[nodiscard]] bool Prepare(std::size_t size);
    std::unique_ptr<Segment> NewSegment();
    void Reset(Segment& segment);
    void Release(const Entry& entry);
    void Retire(Segment& segment);

    std::filesystem::path _directory;
    std::filesystem::path _cacheFolder;
    int _lock = -1;
    BootId _boot;
    std::vector<Unfinished> _unfinished;

    // Of the journal's thread, once it runs.
    std::uint64_t _client = 0;
    std::uint64_t _share = 0;
    std::uint64_t _lastSequence = 0;
    std::vector<std::unique_ptr<Segment>> _segments;
    std::vector<std::unique_ptr<Segment>> _spare;
    std::vector<std::unique_ptr<Segment>> _abandoned;
    Segment* _current = nullptr;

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
    bool _failed = false;
    bool _retrying = false;
    // Entries in the state Failed.
    std::size_t _unsaved = 0;
    bool _isAbandoned = false;

    std::jthread _thread;
};

} // namespace FastTransport::TaskQueue
