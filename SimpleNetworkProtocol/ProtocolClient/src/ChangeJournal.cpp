#include "ChangeJournal.hpp"

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <mutex>
#include <set>
#include <span>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <system_error>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>

#include "FileTree.hpp"
#include "Inode.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "NativeFile.hpp"
#include "RemoteFileHandle.hpp"

namespace FastTransport::TaskQueue {

namespace {
    // Raise it whenever the content of a journaled message changes: an old journal
    // must not be sent as the new format.
    constexpr std::uint64_t Magic = 0x334C4E524A504E53ULL; // "SNPJRNL3"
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
            encoder.Put(place.kind);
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
            place.kind = decoder.Get<FileKind>();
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

namespace {
    // Null if it is empty or cannot be read.
    std::shared_ptr<const std::span<const std::byte>> MapFile(const std::filesystem::path& file)
    {
        const int descriptor = open(file.c_str(), O_RDONLY | O_CLOEXEC); // NOLINT(bugprone-signed-bitwise, hicpp-vararg, cppcoreguidelines-pro-type-vararg)
        struct stat status {};
        void* memory = MAP_FAILED; // NOLINT(cppcoreguidelines-pro-type-cstyle-cast, performance-no-int-to-ptr)
        if (descriptor >= 0 && fstat(descriptor, &status) == 0 && status.st_size > 0) {
            memory = mmap(nullptr, static_cast<std::size_t>(status.st_size), PROT_READ, MAP_SHARED, descriptor, 0);
        }
        if (descriptor >= 0) {
            close(descriptor);
        }
        if (memory == MAP_FAILED) { // NOLINT(cppcoreguidelines-pro-type-cstyle-cast, performance-no-int-to-ptr)
            return nullptr;
        }
        auto* const bytes = new std::span<const std::byte>(static_cast<const std::byte*>(memory), static_cast<std::size_t>(status.st_size)); // NOLINT(cppcoreguidelines-owning-memory)
        return { bytes, [memory](const auto* mapped) {
                    munmap(memory, mapped->size());
                    delete mapped; // NOLINT(cppcoreguidelines-owning-memory)
                } };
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
    // The rest of the message, if it is in a cache file.
    std::uint64_t dataOffset;
    std::uint64_t dataSize;
    // Of the cache file's name, which is between the context and the content; 0: none.
    std::uint64_t nameSize;
};

struct ChangeJournal::Segment {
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

void JournalContext::Need(const FileSystem::Leaf& leaf)
{
    needed = true;
    const auto begin = static_cast<std::ptrdiff_t>(places.size());
    // The neighbours of the last one are often next (FlushTimesJob).
    for (const auto* current = &leaf; current->GetParent() != nullptr && current != lastParent; current = current->GetParent()) {
        const auto* const parent = current->GetParent();
        if (const auto* const tree = leaf.GetTree(); tree != nullptr && parent == tree->GetGoneDirectory()) {
            break; // nobody knows where it is
        }
        places.push_back({
            .inode = current->GetServerInode(),
            .parent = parent->GetParent() == nullptr ? FileSystem::RootInode : parent->GetServerInode(),
            .kind = ToFileKind(current->GetType()),
            .name = current->GetName().native(),
        });
    }
    std::reverse(places.begin() + begin, places.end());
    lastParent = leaf.GetParent();
}

ChangeJournal::ChangeJournal(std::filesystem::path directory, std::filesystem::path cacheFolder)
    : _directory(std::move(directory))
    , _cacheFolder(std::move(cacheFolder))
    , _boot(ReadBootId())
{
    std::filesystem::create_directories(_directory);
    _lock = open((_directory / "lock").c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0600); // NOLINT(bugprone-signed-bitwise, hicpp-vararg, cppcoreguidelines-pro-type-vararg)
    if (_lock < 0 || flock(_lock, LOCK_EX | LOCK_NB) != 0) { // NOLINT(bugprone-signed-bitwise)
        const int error = errno;
        if (_lock >= 0) {
            close(_lock);
        }
        throw std::system_error(error, std::generic_category(), "another client uses " + _directory.string());
    }
    ReadUnfinished();
    _thread = std::jthread([this](const std::stop_token& stop) { Run(stop); });
}

ChangeJournal::~ChangeJournal() // NOLINT(bugprone-exception-escape)
{
    PlaceRest();
    // It writes what waits first.
    _thread.request_stop();
    _thread.join();
    const bool synced = SyncCacheFiles();
    for (const auto* const list : { &_segments, &_spare }) {
        for (const auto& segment : *list) {
            if (segment->live == 0) {
                std::error_code ignored;
                std::filesystem::remove(segment->file, ignored);
            } else if (msync(segment->memory.data(), segment->memory.size(), MS_SYNC) == 0 && synced) { // NOLINT(bugprone-signed-bitwise)
                segment->At<SegmentHeader>(0)->closed = 1;
                msync(segment->memory.data(), FirstRecord, MS_SYNC); // NOLINT(bugprone-signed-bitwise)
            }
        }
    }
    close(_lock);
}

bool ChangeJournal::SyncCacheFiles() const
{
    // By name: a file has many records.
    std::set<std::filesystem::path> files;
    for (const auto& [request, entry] : _entries) {
        if (entry->file != nullptr) {
            entry->file->Keep();
            files.insert(entry->file->GetPath());
        }
    }
    return std::ranges::all_of(files, [](const auto& path) {
        FileSystem::NativeFile file(path);
        file.Open(O_RDONLY);
        const int error = file.IsOpened() ? file.Sync(false) : errno;
        if (error != 0 || file.SyncDirectoryEntry() != 0) {
            LOGGER() << "[ChangeJournal] " << "cannot sync " << path.native() << ". Error: " << error;
            return false;
        }
        return true;
    });
}

ChangeJournal::BootId ChangeJournal::ReadBootId()
{
    BootId boot {};
    std::ifstream("/proc/sys/kernel/random/boot_id").read(boot.data(), boot.size() - 1);
    return boot;
}

void ChangeJournal::SetOwner(std::uint64_t client, std::uint64_t share)
{
    const std::scoped_lock lock(_mutex);
    if (_isAbandoned || (client == _owner && share == _ownerShare)) {
        return;
    }
    _owner = client;
    _ownerShare = share;
    Push({ .kind = Task::Kind::SetOwner, .entry = nullptr, .client = client, .share = share });
}

bool ChangeJournal::IsReady()
{
    const std::scoped_lock lock(_mutex);
    if (_ownerShare == 0) {
        return false;
    }
    if (_failed && !std::exchange(_retrying, true)) {
        Push({ .kind = Task::Kind::Retry, .entry = nullptr, .client = 0, .share = 0 });
    }
    return !_failed;
}

bool ChangeJournal::Add(std::uint64_t request, const JournalContext& context, Bytes head, Data data, DataPlace place)
{
    const std::size_t dataSize = data != nullptr ? data->GetData().Size() : 0;
    const auto state = place == DataPlace::ToldLater ? State::Unplaced : State::Queued;
    auto entry = std::make_shared<Entry>(Entry { .request = request, .context = Encode(context), .head = std::move(head), .data = std::move(data), .state = state, .replies = {}, .written = {}, .segment = nullptr, .header = nullptr, .file = nullptr, .fileOffset = 0, .dataSize = dataSize });
    const std::scoped_lock lock(_mutex);
    if (_ownerShare == 0) {
        return false;
    }
    _entries.insert_or_assign(request, entry);
    if (state == State::Queued) {
        Push({ .kind = Task::Kind::Write, .entry = std::move(entry), .client = 0, .share = 0 });
    }
    return true;
}

void ChangeJournal::Place(std::uint64_t request, CacheFile file, off_t offset)
{
    const std::scoped_lock lock(_mutex);
    const auto found = _entries.find(request);
    if (found == _entries.end() || found->second->state != State::Unplaced || _isAbandoned) {
        return;
    }
    auto& entry = *found->second;
    entry.file = std::move(file);
    entry.fileOffset = offset;
    entry.state = State::Queued;
    Push({ .kind = Task::Kind::Write, .entry = found->second, .client = 0, .share = 0 });
}

void ChangeJournal::PlaceRest()
{
    std::set<std::uint64_t> unplaced;
    {
        const std::scoped_lock lock(_mutex);
        for (const auto& [request, entry] : _entries) {
            if (entry->state == State::Unplaced) {
                unplaced.insert(request);
            }
        }
    }
    for (const auto request : unplaced) {
        Place(request, nullptr, 0);
    }
}

void ChangeJournal::WhenSafe(std::uint64_t request, Reply reply)
{
    {
        const std::scoped_lock lock(_mutex);
        if (const auto entry = _entries.find(request); entry != _entries.end() && entry->second->state != State::Written) {
            entry->second->replies.push_back(std::move(reply));
            return;
        }
    }
    reply();
}

ChangeJournal::Data ChangeJournal::GetData(std::uint64_t request) const
{
    const std::scoped_lock lock(_mutex);
    const auto found = _entries.find(request);
    if (found == _entries.end()) {
        return nullptr;
    }
    return found->second->data;
}

ChangeJournal::Written ChangeJournal::GetWritten(std::uint64_t request) const
{
    std::shared_ptr<Entry> entry;
    {
        const std::scoped_lock lock(_mutex);
        const auto found = _entries.find(request);
        if (found == _entries.end()) {
            return {};
        }
        entry = found->second;
    }
    // It is written: nothing changes these any more.
    if (entry->file == nullptr) {
        return { .bytes = entry->written, .file = nullptr };
    }
    const auto mapped = MapFile(entry->file->GetPath());
    const auto offset = static_cast<std::size_t>(entry->fileOffset);
    if (mapped == nullptr || mapped->size() < offset + entry->dataSize) {
        // Someone else deleted the file. To send other bytes would destroy the
        // server's file, and the next client can still send the rest.
        throw std::runtime_error("cannot read back a write from " + entry->file->GetPath().string());
    }
    return { .bytes = mapped->subspan(offset, entry->dataSize), .file = mapped };
}

void ChangeJournal::Answered(std::uint64_t request)
{
    std::vector<Reply> replies;
    std::shared_ptr<Entry> entry;
    // Its packets are free now, though the entry may wait in the queue.
    Data unwritten;
    {
        const std::scoped_lock lock(_mutex);
        const auto found = _entries.find(request);
        if (found == _entries.end()) {
            return;
        }
        entry = std::move(found->second);
        _entries.erase(found);
        replies.swap(entry->replies);
        if (entry->state == State::Queued || entry->state == State::Unplaced) {
            entry->state = State::Dropped;
            unwritten.swap(entry->data);
        } else if (entry->state != State::Failed && !_isAbandoned) {
            Push({ .kind = Task::Kind::Release, .entry = entry, .client = 0, .share = 0 });
        }
    }
    for (const auto& reply : replies) {
        reply();
    }
}

std::size_t ChangeJournal::Size() const
{
    const std::scoped_lock lock(_mutex);
    return _entries.size();
}

void ChangeJournal::Drain()
{
    std::unique_lock lock(_mutex);
    _idle.wait(lock, [this] { return _tasks.empty() && !_busy; });
}

void ChangeJournal::Pause(bool paused)
{
    const std::scoped_lock lock(_mutex);
    _paused = paused;
    _wake.notify_one();
}

// Under _mutex.
void ChangeJournal::Push(Task&& task)
{
    _tasks.push_back(std::move(task));
    if (_tasks.size() == 1) {
        _wake.notify_one();
    }
}

void ChangeJournal::Run(const std::stop_token& stop)
{
    std::unique_lock lock(_mutex);
    while (true) {
        _wake.wait(lock, stop, [this] { return !_tasks.empty() && !_paused; });
        if (_tasks.empty()) {
            return;
        }
        const Task task = std::move(_tasks.front());
        _tasks.pop_front();
        _busy = true;
        lock.unlock();
        Execute(task);
        lock.lock();
        _busy = false;
        if (_tasks.empty()) {
            _idle.notify_all();
        }
    }
}

void ChangeJournal::Execute(const Task& task)
{
    switch (task.kind) {
    case Task::Kind::Write:
        WriteEntry(*task.entry);
        break;
    case Task::Kind::Release:
        Release(*task.entry);
        // Here rather than on the main queue: it may delete the file.
        task.entry->file.reset();
        break;
    case Task::Kind::SetOwner:
        _client = task.client;
        _share = task.share;
        break;
    case Task::Kind::Retry: {
        (void)Prepare(0);
        const std::scoped_lock lock(_mutex);
        _retrying = false;
        break;
    }
    }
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
    MappedFiles cacheFiles;
    for (const auto& [sequence, file] : files) {
        ReadFile(file, cacheFiles);
    }
}

bool ChangeJournal::FindData(Record& record, const std::string& name, std::uint64_t offset, std::uint64_t size, MappedFiles& cacheFiles) const
{
    const auto [mapped, isNew] = cacheFiles.try_emplace(name);
    if (isNew && std::filesystem::path(name).filename() == name) {
        mapped->second = MapFile(_cacheFolder / name);
    }
    const auto& bytes = mapped->second;
    if (bytes == nullptr || offset > bytes->size() || size > bytes->size() - offset) {
        LOGGER() << "[ChangeJournal] " << "a write is lost, its data is not in the cache file " << name << " offset: " << offset << " size: " << size;
        return false;
    }
    record.data = bytes->subspan(offset, size);
    record.dataFile = bytes;
    return true;
}

void ChangeJournal::ReadFile(const std::filesystem::path& file, MappedFiles& cacheFiles)
{
    const auto mapped = MapFile(file);
    const std::span<const std::byte> all = mapped == nullptr ? std::span<const std::byte>() : *mapped;
    const auto header = Decoder(all).Get<SegmentHeader>();
    const bool lost = header.boot != _boot && header.closed == 0;
    std::vector<Record> records;
    std::set<std::filesystem::path> needed;
    if (header.magic == Magic) {
        std::size_t offset = FirstRecord;
        while (offset + sizeof(RecordHeader) <= all.size()) {
            const auto record = Decoder(all.subspan(offset)).Get<RecordHeader>();
            const std::size_t left = all.size() - offset - sizeof(RecordHeader);
            if ((record.state != Waiting && record.state != Done) || record.contextSize > left || record.nameSize > left - record.contextSize || record.contentSize > left - record.contextSize - record.nameSize) {
                break;
            }
            const auto context = all.subspan(offset + sizeof(RecordHeader), record.contextSize);
            const std::string name = Decoder(all.subspan(offset + sizeof(RecordHeader) + record.contextSize, record.nameSize)).GetString(record.nameSize);
            const auto content = all.subspan(offset + sizeof(RecordHeader) + record.contextSize + record.nameSize, record.contentSize);
            if (Record read { .context = {}, .request = record.request, .content = content, .file = mapped, .data = {}, .dataFile = nullptr };
                record.state == Waiting && Decode(context, read.context) && (lost || name.empty() || FindData(read, name, record.dataOffset, record.dataSize, cacheFiles))) {
                records.push_back(std::move(read));
                if (!name.empty()) {
                    needed.insert(name);
                }
            }
            offset += Align(sizeof(RecordHeader) + record.contextSize + record.nameSize + record.contentSize);
        }
    } else {
        LOGGER() << "[ChangeJournal] " << "not a journal of this version, deleted: " << file;
    }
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
        _unfinished.push_back({ .client = header.client, .share = header.share, .records = {}, .files = {}, .cacheFiles = {} });
        client = std::prev(_unfinished.end());
    }
    client->files.push_back(file);
    client->cacheFiles.merge(needed);
    std::ranges::move(records, std::back_inserter(client->records));
}

void ChangeJournal::DropUnfinished(std::uint64_t client)
{
    std::erase_if(_unfinished, [this, client](const auto& unfinished) {
        if (unfinished.client != client) {
            return false;
        }
        for (const auto& file : unfinished.files) {
            std::error_code ignored;
            std::filesystem::remove(file, ignored);
        }
        for (const auto& name : unfinished.cacheFiles) {
            std::error_code ignored;
            std::filesystem::remove(_cacheFolder / name, ignored);
        }
        return true;
    });
}

std::set<std::filesystem::path> ChangeJournal::GetCacheFiles() const
{
    std::set<std::filesystem::path> names;
    for (const auto& unfinished : _unfinished) {
        names.insert(unfinished.cacheFiles.begin(), unfinished.cacheFiles.end());
    }
    return names;
}

std::unique_ptr<ChangeJournal::Segment> ChangeJournal::NewSegment()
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
        error = posix_fallocate(descriptor, 0, SegmentSize);
        if (error == 0) {
            memory = mmap(nullptr, SegmentSize, PROT_READ | PROT_WRITE, MAP_SHARED, descriptor, 0); // NOLINT(bugprone-signed-bitwise)
            error = memory == MAP_FAILED ? errno : 0; // NOLINT(cppcoreguidelines-pro-type-cstyle-cast, performance-no-int-to-ptr)
        }
        if (error != 0) {
            close(descriptor);
        }
    }
    bool failed = error != 0;
    {
        const std::scoped_lock lock(_mutex);
        std::swap(failed, _failed);
    }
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
    return std::make_unique<Segment>(file, descriptor, std::span(static_cast<std::byte*>(memory), SegmentSize));
}

// The records in it are all answered.
void ChangeJournal::Reset(Segment& segment)
{
    std::atomic_ref(segment.At<RecordHeader>(FirstRecord)->state).store(Free, std::memory_order_release);
    segment.end = FirstRecord;
    *segment.At<SegmentHeader>(0) = { .magic = Magic, .sequence = ++_lastSequence, .client = _client, .share = _share, .boot = _boot, .closed = 0 };
}

bool ChangeJournal::Prepare(std::size_t size)
{
    // And the end mark after it.
    const std::size_t needed = size + sizeof(RecordHeader);
    if (FirstRecord + needed > SegmentSize) {
        LOGGER() << "[ChangeJournal] " << "no room for a change of " << size << " bytes";
        return false;
    }
    if (_current != nullptr && _current->live == 0 && _current->end > FirstRecord) {
        // The same few pages again and again, instead of all the file.
        Reset(*_current);
    }
    if (_current != nullptr && _current->end + needed <= SegmentSize) {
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

void ChangeJournal::WriteEntry(Entry& entry)
{
    {
        const std::scoped_lock lock(_mutex);
        if (entry.state == State::Dropped) {
            entry.file.reset();
            return;
        }
        entry.state = State::Writing;
    }
    // Nobody changes these while it is being written.
    const std::span<const std::byte> head(*entry.head);
    const std::string name = entry.file != nullptr ? entry.file->GetPath().filename().string() : std::string();
    // What goes into the journal of it.
    const std::size_t dataSize = entry.file != nullptr ? 0 : entry.dataSize;
    const std::size_t size = Align(sizeof(RecordHeader) + entry.context.size() + name.size() + head.size() + dataSize);
    if (!Prepare(size)) {
        const std::scoped_lock lock(_mutex);
        entry.state = State::Failed;
        return;
    }
    const std::size_t dataBegin = _current->end + sizeof(RecordHeader) + entry.context.size() + name.size() + head.size();
    if (dataSize != 0) {
        // Straight from the packets, to the pages the mapping shows.
        if (const int error = FileSystem::NativeFile::Write(_current->descriptor, entry.data->GetData(), static_cast<off_t>(dataBegin)); error != 0) {
            LOGGER() << "[ChangeJournal] " << "cannot write to " << _current->file << ", the change waits for the server. Error: " << error;
            // The next ones go to another file, once there is one.
            auto& segment = *std::exchange(_current, nullptr);
            if (segment.live == 0) {
                Retire(segment);
            }
            const std::scoped_lock lock(_mutex);
            entry.state = State::Failed;
            _failed = true;
            return;
        }
    }
    auto* const header = _current->At<RecordHeader>(_current->end);
    header->contextSize = static_cast<std::uint32_t>(entry.context.size());
    header->contentSize = head.size() + dataSize;
    header->request = entry.request;
    header->dataOffset = static_cast<std::uint64_t>(entry.fileOffset);
    header->dataSize = entry.file != nullptr ? entry.dataSize : 0;
    header->nameSize = name.size();
    auto place = _current->memory.subspan(_current->end + sizeof(RecordHeader));
    for (const auto part : { std::span<const std::byte>(entry.context), std::as_bytes(std::span(name)), head }) {
        std::ranges::copy(part, place.begin());
        place = place.subspan(part.size());
    }
    const auto written = _current->memory.subspan(dataBegin, dataSize);
    _current->end += size;
    _current->At<RecordHeader>(_current->end)->state = Free;
    std::atomic_ref(header->state).store(Waiting, std::memory_order_release);
    ++_current->live;

    std::vector<Reply> replies;
    Bytes writtenHead;
    Data writtenData;
    {
        const std::scoped_lock lock(_mutex);
        entry.state = State::Written;
        entry.segment = _current;
        entry.header = header;
        entry.written = written;
        replies.swap(entry.replies);
        writtenHead.swap(entry.head);
        writtenData.swap(entry.data);
    }
    for (const auto& reply : replies) {
        reply();
    }
}

void ChangeJournal::Release(const Entry& entry)
{
    if (entry.header == nullptr) {
        // There was no room for it.
        return;
    }
    entry.header->state = Done;
    auto& segment = *entry.segment;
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
    Drain();
    // The thread has nothing more to do.
    const std::scoped_lock lock(_mutex);
    _isAbandoned = true;
    _ownerShare = 0;
    for (const auto& [request, entry] : _entries) {
        if (entry->file != nullptr) {
            entry->file->Keep();
        }
    }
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
    _current = nullptr;
}

} // namespace FastTransport::TaskQueue
