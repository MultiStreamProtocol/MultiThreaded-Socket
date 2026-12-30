#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <sys/types.h>
#include <vector>

#include "JournalFormat.hpp"
#include "SharedPackets.hpp"

namespace FastTransport::TaskQueue {

// The files ChangeJournal writes, each mapped, and the records in them. A file is used
// again once all its records are answered.
//
// Not synchronized: only the journal's thread calls it while that runs.
class JournalSegments {
public:
    static constexpr std::size_t Size = 8UL * 1024 * 1024;
    struct Segment;
    // One that is written. Good until Release.
    struct Record {
        Segment* segment = nullptr;
        JournalFormat::RecordHeader* header = nullptr;
        // The data, if it was written here.
        std::span<const std::byte> data;
    } __attribute__((aligned(32)));
    struct Content {
        std::uint64_t request;
        std::span<const std::byte> context;
        std::span<const std::byte> head;
        std::size_t dataSize;
        // The data goes here from these packets,
        const Protocol::SharedPackets* packets;
        // or, if null, it is in the cache file with this name.
        std::string file;
        off_t fileOffset;
    } __attribute__((aligned(128)));

    JournalSegments(std::filesystem::path directory, const JournalFormat::BootId& boot);
    JournalSegments(const JournalSegments&) = delete;
    JournalSegments(JournalSegments&&) = delete;
    JournalSegments& operator=(const JournalSegments&) = delete;
    JournalSegments& operator=(JournalSegments&&) = delete;
    ~JournalSegments();

    // Numbers up to this are taken (UnfinishedChanges::Read).
    void StartAfter(std::uint64_t sequence) noexcept { _lastSequence = sequence; }
    // Whose changes follow, and of which exported directory.
    void SetOwner(std::uint64_t client, std::uint64_t share) noexcept;
    // Nothing if there is no room for it.
    [[nodiscard]] std::optional<Record> Write(const Content& content);
    // The server has answered the record.
    void Release(const Record& record);
    // The last try to write to the directory failed.
    [[nodiscard]] bool HasFailed() const noexcept { return _failed; }
    // Looks whether there is room.
    void Retry() { (void)Prepare(0); }
    // At the end: removes the files without records and writes the others to the disk.
    // `complete`: the data of their records is there, so they are good after a reboot.
    void Finish(bool complete);
    // For a test: see ChangeJournal::Abandon.
    void Abandon(bool rebooted);

private:
    static constexpr std::size_t MaxSpare = 6;

    // Makes room for a record; false if there is none.
    [[nodiscard]] bool Prepare(std::size_t size);
    std::unique_ptr<Segment> NewSegment();
    void Reset(Segment& segment);
    void Retire(Segment& segment);

    std::filesystem::path _directory;
    JournalFormat::BootId _boot;
    std::uint64_t _client = 0;
    std::uint64_t _share = 0;
    std::uint64_t _lastSequence = 0;
    bool _failed = false;
    std::vector<std::unique_ptr<Segment>> _used;
    std::vector<std::unique_ptr<Segment>> _spare;
    std::vector<std::unique_ptr<Segment>> _abandoned;
    Segment* _current = nullptr;
};

} // namespace FastTransport::TaskQueue
