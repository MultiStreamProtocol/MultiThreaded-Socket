#include "JournalSegments.hpp"

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <fcntl.h>
#include <filesystem>
#include <iterator>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <sys/mman.h>
#include <sys/types.h>
#include <system_error>
#include <unistd.h>
#include <utility>

#include "JournalFormat.hpp"
#include "Logger.hpp"
#include "NativeFile.hpp"

namespace FastTransport::TaskQueue {

using namespace JournalFormat; // NOLINT(google-build-using-namespace)

struct JournalSegments::Segment {
    // NOLINTBEGIN(misc-non-private-member-variables-in-classes)
    std::filesystem::path file;
    int descriptor;
    std::span<std::byte> memory;
    std::size_t end = FirstRecord;
    std::size_t live = 0;
    // NOLINTEND(misc-non-private-member-variables-in-classes)

    Segment(std::filesystem::path path, int opened, std::span<std::byte> mapped)
        : file(std::move(path))
        , descriptor(opened)
        , memory(mapped)
    {
    }
    Segment(const Segment&) = delete;
    Segment(Segment&&) = delete;
    Segment& operator=(const Segment&) = delete;
    Segment& operator=(Segment&&) = delete;
    ~Segment()
    {
        munmap(memory.data(), memory.size());
        close(descriptor);
    }

    template <class Type>
    Type* At(std::size_t offset) { return reinterpret_cast<Type*>(memory.subspan(offset, sizeof(Type)).data()); } // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
} __attribute__((aligned(128)));

JournalSegments::JournalSegments(std::filesystem::path directory, const BootId& boot)
    : _directory(std::move(directory))
    , _boot(boot)
{
}

JournalSegments::~JournalSegments() = default;

void JournalSegments::SetOwner(std::uint64_t client, std::uint64_t share) noexcept
{
    _client = client;
    _share = share;
}

std::unique_ptr<JournalSegments::Segment> JournalSegments::NewSegment()
{
    if (!_spare.empty()) {
        auto segment = std::move(_spare.back());
        _spare.pop_back();
        return segment;
    }
    const auto file = _directory / std::to_string(++_lastSequence);
    const int descriptor = open(file.c_str(), O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0600); // NOLINT(bugprone-signed-bitwise, hicpp-vararg, cppcoreguidelines-pro-type-vararg)
    int error = descriptor < 0 ? errno : 0;
    void* memory = MAP_FAILED; // NOLINT(cppcoreguidelines-pro-type-cstyle-cast, performance-no-int-to-ptr)
    if (descriptor >= 0) {
        // Reserved now: a write to a mapped page without space is a SIGBUS.
        error = posix_fallocate(descriptor, 0, Size);
        if (error == 0) {
            memory = mmap(nullptr, Size, PROT_READ | PROT_WRITE, MAP_SHARED, descriptor, 0); // NOLINT(bugprone-signed-bitwise)
            error = memory == MAP_FAILED ? errno : 0; // NOLINT(cppcoreguidelines-pro-type-cstyle-cast, performance-no-int-to-ptr)
        }
        if (error != 0) {
            close(descriptor);
        }
    }
    const bool failed = std::exchange(_failed, error != 0);
    if (error != 0) {
        std::error_code ignored;
        std::filesystem::remove(file, ignored);
        if (!failed) {
            LOGGER() << "[ChangeJournal] " << "cannot write to " << _directory << ", changes wait for the server. Error: " << error;
        }
        return nullptr;
    }
    if (failed) {
        LOGGER() << "[ChangeJournal] " << "can write to " << _directory << " again";
    }
    return std::make_unique<Segment>(file, descriptor, std::span(static_cast<std::byte*>(memory), Size));
}

// The records in it are all answered.
void JournalSegments::Reset(Segment& segment)
{
    std::atomic_ref(segment.At<RecordHeader>(FirstRecord)->state).store(Free, std::memory_order_release);
    segment.end = FirstRecord;
    *segment.At<SegmentHeader>(0) = { .magic = Magic, .sequence = ++_lastSequence, .client = _client, .share = _share, .boot = _boot, .closed = 0 };
}

bool JournalSegments::Prepare(std::size_t size)
{
    // And the end mark after it.
    const std::size_t needed = size + sizeof(RecordHeader);
    if (FirstRecord + needed > Size) {
        LOGGER() << "[ChangeJournal] " << "no room for a change of " << size << " bytes";
        return false;
    }
    if (_current != nullptr && _current->live == 0 && _current->end > FirstRecord) {
        // The same few pages again and again, instead of all the file.
        Reset(*_current);
    }
    if (_current != nullptr && _current->end + needed <= Size) {
        return true;
    }
    auto segment = NewSegment();
    if (segment == nullptr) {
        return false;
    }
    Reset(*segment);
    _current = segment.get();
    _used.push_back(std::move(segment));
    return true;
}

std::optional<JournalSegments::Record> JournalSegments::Write(const Content& content)
{
    // What goes into the journal of the data.
    const std::size_t dataSize = content.packets != nullptr ? content.dataSize : 0;
    const std::size_t size = Align(sizeof(RecordHeader) + content.context.size() + content.file.size() + content.head.size() + dataSize);
    if (!Prepare(size)) {
        return std::nullopt;
    }
    const std::size_t dataBegin = _current->end + sizeof(RecordHeader) + content.context.size() + content.file.size() + content.head.size();
    if (dataSize != 0) {
        // Straight from the packets, to the pages the mapping shows.
        if (const int error = FileSystem::NativeFile::Write(_current->descriptor, content.packets->GetData(), static_cast<off_t>(dataBegin)); error != 0) {
            LOGGER() << "[ChangeJournal] " << "cannot write to " << _current->file << ", the change waits for the server. Error: " << error;
            // The next ones go to another file, once there is one.
            auto& segment = *std::exchange(_current, nullptr);
            if (segment.live == 0) {
                Retire(segment);
            }
            _failed = true;
            return std::nullopt;
        }
    }
    auto* const header = _current->At<RecordHeader>(_current->end);
    header->contextSize = static_cast<std::uint32_t>(content.context.size());
    header->contentSize = content.head.size() + dataSize;
    header->request = content.request;
    header->dataOffset = static_cast<std::uint64_t>(content.fileOffset);
    header->dataSize = content.dataSize - dataSize;
    header->nameSize = content.file.size();
    auto place = _current->memory.subspan(_current->end + sizeof(RecordHeader));
    for (const auto part : { content.context, std::as_bytes(std::span(content.file)), content.head }) {
        std::ranges::copy(part, place.begin());
        place = place.subspan(part.size());
    }
    const auto written = _current->memory.subspan(dataBegin, dataSize);
    _current->end += size;
    _current->At<RecordHeader>(_current->end)->state = Free;
    std::atomic_ref(header->state).store(Waiting, std::memory_order_release);
    ++_current->live;
    return Record { .segment = _current, .header = header, .data = written };
}

void JournalSegments::Release(const Record& record)
{
    record.header->state = Done;
    auto& segment = *record.segment;
    --segment.live;
    if (segment.live == 0 && &segment != _current) {
        Retire(segment);
    }
}

void JournalSegments::Retire(Segment& segment)
{
    const auto entry = std::ranges::find_if(_used, [&](const auto& other) { return other.get() == &segment; });
    if (_spare.size() < MaxSpare) {
        _spare.push_back(std::move(*entry));
    } else {
        std::error_code ignored;
        std::filesystem::remove(segment.file, ignored);
    }
    _used.erase(entry);
}

void JournalSegments::Finish(bool complete)
{
    for (const auto* const list : { &_used, &_spare }) {
        for (const auto& segment : *list) {
            if (segment->live == 0) {
                std::error_code ignored;
                std::filesystem::remove(segment->file, ignored);
            } else if (msync(segment->memory.data(), segment->memory.size(), MS_SYNC) == 0 && complete) { // NOLINT(bugprone-signed-bitwise)
                segment->At<SegmentHeader>(0)->closed = 1;
                msync(segment->memory.data(), FirstRecord, MS_SYNC); // NOLINT(bugprone-signed-bitwise)
            }
        }
    }
}

void JournalSegments::Abandon(bool rebooted)
{
    for (auto* const list : { &_used, &_spare }) {
        for (const auto& segment : *list) {
            if (rebooted) {
                segment->At<SegmentHeader>(0)->boot = {};
            }
        }
        // The requests in them are still used (RequestLog).
        std::ranges::move(*list, std::back_inserter(_abandoned));
        list->clear();
    }
    _current = nullptr;
}

} // namespace FastTransport::TaskQueue
