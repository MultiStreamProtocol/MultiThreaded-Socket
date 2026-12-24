#include "ChangeJournal.hpp"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <memory>
#include <span>
#include <string>
#include <sys/file.h>
#include <sys/mman.h>
#include <system_error>
#include <unistd.h>
#include <utility>
#include <vector>

#include "Inode.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "RemoteFileHandle.hpp"

namespace FastTransport::TaskQueue {

namespace {
    constexpr std::uint64_t Magic = 0x314C4E524A504E53ULL; // "SNPJRNL1"
    constexpr std::uint32_t Free = 0;
    constexpr std::uint32_t Waiting = 1;
    constexpr std::uint32_t Done = 2;
    constexpr std::size_t FirstRecord = 128;

    constexpr std::size_t Align(std::size_t size) { return (size + 7) & ~std::size_t { 7 }; }

    class Encoder {
    public:
        explicit Encoder(std::vector<std::byte>& bytes)
            : _bytes(bytes)
        {
        }
        template <class Value>
        void Put(const Value& value) { PutBytes(&value, sizeof(value)); }
        void PutBytes(const void* data, std::size_t size)
        {
            const std::span source(static_cast<const std::byte*>(data), size);
            _bytes.insert(_bytes.end(), source.begin(), source.end());
        }

    private:
        std::vector<std::byte>& _bytes; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    };

    // Reads past the end give zeros and set Failed.
    class Decoder {
    public:
        explicit Decoder(std::span<const std::byte> bytes)
            : _bytes(bytes)
        {
        }
        template <class Value>
        Value Get()
        {
            Value value {};
            if (_bytes.size() < sizeof(value)) {
                _failed = true;
                return value;
            }
            std::memcpy(&value, _bytes.data(), sizeof(value));
            _bytes = _bytes.subspan(sizeof(value));
            return value;
        }
        std::string GetString(std::size_t size)
        {
            if (_bytes.size() < size) {
                _failed = true;
                return {};
            }
            std::string value(size, '\0');
            std::memcpy(value.data(), _bytes.data(), size);
            _bytes = _bytes.subspan(size);
            return value;
        }
        [[nodiscard]] bool Failed() const noexcept { return _failed; }

    private:
        std::span<const std::byte> _bytes;
        bool _failed = false;
    };

    std::vector<std::byte> Encode(const JournalContext& context)
    {
        std::vector<std::byte> bytes;
        Encoder encoder(bytes);
        encoder.Put(static_cast<std::uint32_t>(context.places.size()));
        for (const auto& place : context.places) {
            encoder.Put(place.inode);
            encoder.Put(place.parent);
            encoder.Put(static_cast<std::uint8_t>(place.directory ? 1 : 0));
            encoder.Put(static_cast<std::uint32_t>(place.name.size()));
            encoder.PutBytes(place.name.data(), place.name.size());
        }
        encoder.Put(context.file);
        encoder.Put(context.fileInode);
        encoder.Put(context.createdInode);
        encoder.Put(context.createdFile);
        encoder.Put(context.renamedParent);
        encoder.Put(static_cast<std::uint32_t>(context.renamedName.size()));
        encoder.PutBytes(context.renamedName.data(), context.renamedName.size());
        encoder.Put(static_cast<std::uint8_t>(context.renameWaits ? 1 : 0));
        return bytes;
    }

    bool Decode(std::span<const std::byte> bytes, JournalContext& context)
    {
        Decoder decoder(bytes);
        const auto places = decoder.Get<std::uint32_t>();
        for (std::uint32_t i = 0; i < places && !decoder.Failed(); ++i) {
            JournalContext::Place place {};
            place.inode = decoder.Get<std::uint64_t>();
            place.parent = decoder.Get<std::uint64_t>();
            place.directory = decoder.Get<std::uint8_t>() != 0;
            place.name = decoder.GetString(decoder.Get<std::uint32_t>());
            context.places.push_back(std::move(place));
        }
        context.file = decoder.Get<FileSystem::RemoteFileId>();
        context.fileInode = decoder.Get<std::uint64_t>();
        context.createdInode = decoder.Get<std::uint64_t>();
        context.createdFile = decoder.Get<FileSystem::RemoteFileId>();
        context.renamedParent = decoder.Get<std::uint64_t>();
        context.renamedName = decoder.GetString(decoder.Get<std::uint32_t>());
        context.renameWaits = decoder.Get<std::uint8_t>() != 0;
        return !decoder.Failed();
    }
} // namespace

struct ChangeJournal::SegmentHeader { // NOLINT(altera-struct-pack-align): the layout of the file
    std::uint64_t magic;
    std::uint64_t sequence;
    std::uint64_t client;
    std::uint64_t share;
    BootId boot;
    // Written to the disk in full: good after a reboot.
    std::uint64_t closed;
};

struct ChangeJournal::RecordHeader { // NOLINT(altera-struct-pack-align): the layout of the file
    // Free: the end of the records.
    std::uint32_t state;
    std::uint32_t contextSize;
    std::uint64_t contentSize;
    std::uint64_t request;
};

struct ChangeJournal::Segment {
    // NOLINTBEGIN(misc-non-private-member-variables-in-classes)
    std::filesystem::path file;
    std::span<std::byte> memory;
    std::size_t end = FirstRecord;
    std::size_t live = 0;
    // NOLINTEND(misc-non-private-member-variables-in-classes)

    Segment(std::filesystem::path path, std::span<std::byte> mapped)
        : file(std::move(path))
        , memory(mapped)
    {
    }
    Segment(const Segment&) = delete;
    Segment(Segment&&) = delete;
    Segment& operator=(const Segment&) = delete;
    Segment& operator=(Segment&&) = delete;
    ~Segment() { munmap(memory.data(), memory.size()); }

    template <class Type>
    Type* At(std::size_t offset) { return reinterpret_cast<Type*>(memory.subspan(offset, sizeof(Type)).data()); } // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
} __attribute__((aligned(128)));

void JournalContext::Need(const FileSystem::Leaf& leaf)
{
    needed = true;
    const auto begin = static_cast<std::ptrdiff_t>(places.size());
    // The neighbours of the last one are often next (FlushTimesJob).
    for (const auto* current = &leaf; current->GetParent() != nullptr && current != lastParent; current = current->GetParent()) {
        const auto* const parent = current->GetParent();
        places.push_back({ .inode = current->GetServerInode(),
            .parent = parent->GetParent() == nullptr ? FileSystem::RootInode : parent->GetServerInode(),
            .directory = current->GetType() == std::filesystem::file_type::directory,
            .name = current->GetName().native() });
    }
    std::reverse(places.begin() + begin, places.end());
    lastParent = leaf.GetParent();
}

ChangeJournal::ChangeJournal(std::filesystem::path directory)
    : _directory(std::move(directory))
    , _boot(ReadBootId())
{
    std::filesystem::create_directories(_directory);
    _lock = open((_directory / "lock").c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0600); // NOLINT(hicpp-signed-bitwise, hicpp-vararg, cppcoreguidelines-pro-type-vararg)
    if (_lock < 0 || flock(_lock, LOCK_EX | LOCK_NB) != 0) { // NOLINT(hicpp-signed-bitwise)
        const int error = errno;
        if (_lock >= 0) {
            close(_lock);
        }
        throw std::system_error(error, std::generic_category(), "another client uses " + _directory.string());
    }
    ReadUnfinished();
}

ChangeJournal::~ChangeJournal()
{
    for (auto* const list : { &_segments, &_spare }) {
        for (const auto& segment : *list) {
            if (segment->live == 0) {
                std::error_code ignored;
                std::filesystem::remove(segment->file, ignored);
            } else if (msync(segment->memory.data(), segment->memory.size(), MS_SYNC) == 0) { // NOLINT(hicpp-signed-bitwise)
                segment->At<SegmentHeader>(0)->closed = 1;
                msync(segment->memory.data(), FirstRecord, MS_SYNC); // NOLINT(hicpp-signed-bitwise)
            }
        }
    }
    close(_lock);
}

ChangeJournal::BootId ChangeJournal::ReadBootId()
{
    BootId boot {};
    std::ifstream("/proc/sys/kernel/random/boot_id").read(boot.data(), boot.size() - 1);
    return boot;
}

void ChangeJournal::SetOwner(std::uint64_t client, std::uint64_t share) noexcept
{
    _client = client;
    _share = share;
}

void ChangeJournal::ReadUnfinished()
{
    std::vector<std::pair<std::uint64_t, std::filesystem::path>> files;
    for (const auto& entry : std::filesystem::directory_iterator(_directory)) {
        const std::string name = entry.path().filename();
        if (!name.empty() && std::ranges::all_of(name, [](char symbol) { return symbol >= '0' && symbol <= '9'; })) {
            files.emplace_back(0, entry.path());
            _lastSequence = std::max<std::uint64_t>(_lastSequence, std::stoull(name));
        }
    }
    for (auto& [sequence, file] : files) {
        SegmentHeader header {};
        std::ifstream(file, std::ios::binary).read(reinterpret_cast<char*>(&header), sizeof(header)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
        sequence = header.magic == Magic ? header.sequence : 0;
        _lastSequence = std::max(_lastSequence, sequence);
    }
    std::ranges::sort(files);
    for (const auto& [sequence, file] : files) {
        ReadFile(file);
    }
}

void ChangeJournal::ReadFile(const std::filesystem::path& file)
{
    std::vector<std::byte> bytes(SegmentSize);
    std::ifstream stream(file, std::ios::binary);
    stream.read(reinterpret_cast<char*>(bytes.data()), SegmentSize); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    bytes.resize(static_cast<std::size_t>(stream.gcount()));

    const std::span<const std::byte> all(bytes);
    const auto header = Decoder(all).Get<SegmentHeader>();
    std::vector<Record> records;
    if (header.magic == Magic) {
        std::size_t offset = FirstRecord;
        while (offset + sizeof(RecordHeader) <= all.size()) {
            const auto record = Decoder(all.subspan(offset)).Get<RecordHeader>();
            const std::size_t left = all.size() - offset - sizeof(RecordHeader);
            if ((record.state != Waiting && record.state != Done) || record.contextSize > left || record.contentSize > left - record.contextSize) {
                break;
            }
            const auto context = all.subspan(offset + sizeof(RecordHeader), record.contextSize);
            const auto content = all.subspan(offset + sizeof(RecordHeader) + record.contextSize, record.contentSize);
            if (Record read { .context = {}, .request = record.request, .content = {} }; record.state == Waiting && Decode(context, read.context)) {
                read.content.assign(content.begin(), content.end());
                records.push_back(std::move(read));
            }
            offset += Align(sizeof(RecordHeader) + record.contextSize + record.contentSize);
        }
    }
    const bool lost = header.boot != _boot && header.closed == 0;
    if (lost && !records.empty()) {
        // Parts of it may never have reached the disk.
        LOGGER() << "[ChangeJournal] " << "the system went down with changes the server did not have, lost: " << records.size();
    }
    if (lost || records.empty()) {
        std::error_code ignored;
        std::filesystem::remove(file, ignored);
        return;
    }
    auto client = std::ranges::find_if(_unfinished, [&](const auto& other) { return other.client == header.client; });
    if (client == _unfinished.end()) {
        _unfinished.push_back({ .client = header.client, .share = header.share, .records = {}, .files = {} });
        client = std::prev(_unfinished.end());
    }
    client->files.push_back(file);
    std::ranges::move(records, std::back_inserter(client->records));
}

void ChangeJournal::DropUnfinished(std::uint64_t client)
{
    std::erase_if(_unfinished, [client](const auto& unfinished) {
        if (unfinished.client != client) {
            return false;
        }
        for (const auto& file : unfinished.files) {
            std::error_code ignored;
            std::filesystem::remove(file, ignored);
        }
        return true;
    });
}

std::unique_ptr<ChangeJournal::Segment> ChangeJournal::NewSegment()
{
    if (!_spare.empty()) {
        auto segment = std::move(_spare.back());
        _spare.pop_back();
        return segment;
    }
    const auto file = _directory / std::to_string(++_lastSequence);
    const int descriptor = open(file.c_str(), O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC, 0600); // NOLINT(hicpp-signed-bitwise, hicpp-vararg, cppcoreguidelines-pro-type-vararg)
    int error = descriptor < 0 ? errno : 0;
    void* memory = MAP_FAILED; // NOLINT(cppcoreguidelines-pro-type-cstyle-cast, performance-no-int-to-ptr)
    if (descriptor >= 0) {
        // Reserved now: a write to a mapped page without space is a SIGBUS.
        error = posix_fallocate(descriptor, 0, SegmentSize);
        if (error == 0) {
            memory = mmap(nullptr, SegmentSize, PROT_READ | PROT_WRITE, MAP_SHARED, descriptor, 0); // NOLINT(hicpp-signed-bitwise)
            error = memory == MAP_FAILED ? errno : 0; // NOLINT(cppcoreguidelines-pro-type-cstyle-cast, performance-no-int-to-ptr)
        }
        close(descriptor);
    }
    if (error != 0) {
        std::error_code ignored;
        std::filesystem::remove(file, ignored);
        if (!std::exchange(_failed, true)) {
            LOGGER() << "[ChangeJournal] " << "cannot write to " << _directory << ", changes wait for the server. Error: " << error;
        }
        return nullptr;
    }
    if (std::exchange(_failed, false)) {
        LOGGER() << "[ChangeJournal] " << "can write to " << _directory << " again";
    }
    return std::make_unique<Segment>(file, std::span(static_cast<std::byte*>(memory), SegmentSize));
}

// The records in it are all answered.
void ChangeJournal::Reset(Segment& segment)
{
    std::atomic_ref(segment.At<RecordHeader>(FirstRecord)->state).store(Free, std::memory_order_release);
    segment.end = FirstRecord;
    *segment.At<SegmentHeader>(0) = { .magic = Magic, .sequence = ++_lastSequence, .client = _client, .share = _share, .boot = _boot, .closed = 0 };
}

bool ChangeJournal::Prepare()
{
    if (_share == 0) {
        return false;
    }
    if (_current != nullptr && _current->live == 0 && _current->end > FirstRecord) {
        // The same few pages again and again, instead of all the file.
        Reset(*_current);
    }
    if (_current != nullptr && _current->end + MaxRecord <= SegmentSize) {
        return true;
    }
    auto segment = NewSegment();
    if (segment == nullptr) {
        return false;
    }
    Reset(*segment);
    _current = segment.get();
    _segments.push_back(std::move(segment));
    return true;
}

std::span<std::byte> ChangeJournal::Add(std::uint64_t request, const JournalContext& context, std::size_t contentSize)
{
    assert(_uncommitted == nullptr);
    if (_current == nullptr) {
        return {};
    }
    const auto encoded = Encode(context);
    const std::size_t size = Align(sizeof(RecordHeader) + encoded.size() + contentSize);
    // And the end mark after it.
    if (_current->end + size + sizeof(RecordHeader) > SegmentSize) {
        LOGGER() << "[ChangeJournal] " << "no room for a change of " << size << " bytes";
        return {};
    }
    auto* const header = _current->At<RecordHeader>(_current->end);
    header->contextSize = static_cast<std::uint32_t>(encoded.size());
    header->contentSize = contentSize;
    header->request = request;
    std::ranges::copy(encoded, _current->memory.subspan(_current->end + sizeof(RecordHeader)).begin());
    const auto content = _current->memory.subspan(_current->end + sizeof(RecordHeader) + encoded.size(), contentSize);
    _current->end += size;
    _current->At<RecordHeader>(_current->end)->state = Free;
    _uncommitted = header;
    ++_current->live;
    _records.insert_or_assign(request, Live { .segment = _current, .header = header });
    return content;
}

void ChangeJournal::Commit()
{
    if (_uncommitted != nullptr) {
        std::atomic_ref(_uncommitted->state).store(Waiting, std::memory_order_release);
        _uncommitted = nullptr;
    }
}

void ChangeJournal::Answered(std::uint64_t request)
{
    const auto record = _records.extract(request);
    if (record.empty()) {
        return;
    }
    record.mapped().header->state = Done;
    auto& segment = *record.mapped().segment;
    --segment.live;
    if (segment.live == 0 && &segment != _current) {
        Retire(segment);
    }
}

void ChangeJournal::Retire(Segment& segment)
{
    const auto entry = std::ranges::find_if(_segments, [&](const auto& other) { return other.get() == &segment; });
    if (_spare.size() < MaxSpare) {
        _spare.push_back(std::move(*entry));
    } else {
        std::error_code ignored;
        std::filesystem::remove(segment.file, ignored);
    }
    _segments.erase(entry);
}

void ChangeJournal::Abandon(bool rebooted)
{
    for (auto* const list : { &_segments, &_spare }) {
        for (const auto& segment : *list) {
            if (rebooted) {
                segment->At<SegmentHeader>(0)->boot = {};
            }
        }
        // The requests in them are still used (RequestLog).
        std::ranges::move(*list, std::back_inserter(_abandoned));
        list->clear();
    }
    _records.clear();
    _current = nullptr;
    _share = 0;
}

} // namespace FastTransport::TaskQueue
