#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <span>
#include <string>
#include <unordered_map>
#include <vector>

#include "RemoteFileHandle.hpp"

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
        bool directory;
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
// (JournalReplay). Main queue only.
//
// The files are mapped: a record is in the page cache once it is copied, so it
// survives a crash of the client, but not one of the system.
class ChangeJournal {
public:
    struct Record {
        JournalContext context;
        std::uint64_t request;
        std::vector<std::byte> content;
    } __attribute__((aligned(128)));
    // Of an earlier client.
    struct Unfinished {
        std::uint64_t client;
        std::uint64_t share;
        std::vector<Record> records;
        std::vector<std::filesystem::path> files;
    } __attribute__((aligned(64)));

    static constexpr std::size_t SegmentSize = 8UL * 1024 * 1024;
    // The largest record there is always room for after Prepare.
    static constexpr std::size_t MaxRecord = 2UL * 1024 * 1024;

    // Throws if another process uses the directory.
    explicit ChangeJournal(std::filesystem::path directory);
    ChangeJournal(const ChangeJournal&) = delete;
    ChangeJournal(ChangeJournal&&) = delete;
    ChangeJournal& operator=(const ChangeJournal&) = delete;
    ChangeJournal& operator=(ChangeJournal&&) = delete;
    // Writes what is left to the disk: that survives a reboot too.
    ~ChangeJournal();

    // Whose changes follow, and of which exported directory. Before it nothing
    // can be added.
    void SetOwner(std::uint64_t client, std::uint64_t share) noexcept;
    // Makes room for the next record. False if the disk is full: a change
    // must not be confirmed then before the server has it.
    [[nodiscard]] bool Prepare();
    // `content` is written by the caller to what Add returns, before Commit.
    // Empty if there is no room. The bytes stay until Answered.
    [[nodiscard]] std::span<std::byte> Add(std::uint64_t request, const JournalContext& context, std::size_t contentSize);
    void Commit();
    void Answered(std::uint64_t request);
    [[nodiscard]] std::size_t Size() const noexcept { return _records.size(); }

    [[nodiscard]] const std::vector<Unfinished>& GetUnfinished() const noexcept { return _unfinished; }
    // Its changes are on the server.
    void DropUnfinished(std::uint64_t client);

    // For a test: the files stay as they are, as after a crash of the process, or
    // of the system.
    void Abandon(bool rebooted);

private:
    using BootId = std::array<char, 40>;
    struct Segment;
    struct SegmentHeader;
    struct RecordHeader;
    struct Live {
        Segment* segment;
        RecordHeader* header;
    } __attribute__((aligned(16)));
    static constexpr std::size_t MaxSpare = 6;

    static BootId ReadBootId();
    void ReadUnfinished();
    void ReadFile(const std::filesystem::path& file);
    std::unique_ptr<Segment> NewSegment();
    void Reset(Segment& segment);
    void Retire(Segment& segment);

    std::filesystem::path _directory;
    int _lock = -1;
    BootId _boot;
    std::uint64_t _client = 0;
    std::uint64_t _share = 0;
    std::uint64_t _lastSequence = 0;
    std::vector<std::unique_ptr<Segment>> _segments;
    std::vector<std::unique_ptr<Segment>> _spare;
    std::vector<std::unique_ptr<Segment>> _abandoned;
    Segment* _current = nullptr;
    RecordHeader* _uncommitted = nullptr;
    std::unordered_map<std::uint64_t, Live> _records;
    std::vector<Unfinished> _unfinished;
    bool _failed = false;
};

} // namespace FastTransport::TaskQueue
