#include "ChangeJournal.hpp"

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <fcntl.h>
#include <filesystem>
#include <memory>
#include <mutex>
#include <set>
#include <stop_token>
#include <string>
#include <sys/file.h>
#include <sys/types.h>
#include <system_error>
#include <thread>
#include <unistd.h>
#include <utility>

#include "JournalContext.hpp"
#include "JournalFormat.hpp"
#include "JournalSegments.hpp"
#include "Logger.hpp"
#include "NativeFile.hpp"

namespace FastTransport::TaskQueue {

ChangeJournal::ChangeJournal(std::filesystem::path directory, std::filesystem::path cacheFolder)
    : _directory(std::move(directory))
    , _unfinished(std::move(cacheFolder), JournalFormat::ReadBootId())
    , _segments(_directory, JournalFormat::ReadBootId())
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
    _segments.StartAfter(_unfinished.Read(_directory));
    _thread = std::jthread([this](const std::stop_token& stop) { Run(stop); });
}

ChangeJournal::~ChangeJournal() // NOLINT(bugprone-exception-escape)
{
    PlaceRest();
    // It writes what waits first.
    _thread.request_stop();
    _thread.join();
    _segments.Finish(SyncCacheFiles());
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
    return !_failed && _unsaved == 0;
}

bool ChangeJournal::Add(std::uint64_t request, const JournalContext& context, Bytes head, Data data, DataPlace place)
{
    const std::size_t dataSize = data != nullptr ? data->GetData().Size() : 0;
    const auto state = place == DataPlace::ToldLater ? State::Unplaced : State::Queued;
    auto entry = std::make_shared<Entry>(Entry { .request = request, .context = JournalFormat::Encode(context), .head = std::move(head), .data = std::move(data), .state = state, .written = {}, .file = nullptr, .fileOffset = 0, .dataSize = dataSize });
    const std::scoped_lock lock(_mutex);
    if (_ownerShare == 0) {
        return false;
    }
    _entries.insert_or_assign(request, entry);
    // Its place in the order is known, though it may have to wait for Place.
    Push({ .kind = Task::Kind::Write, .entry = std::move(entry), .client = 0, .share = 0 });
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
    _wake.notify_one();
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
        return { .bytes = entry->written.data, .file = {} };
    }
    return { .bytes = {}, .file = { .file = entry->file->GetPath(), .offset = entry->fileOffset, .size = entry->dataSize } };
}

void ChangeJournal::Answered(std::uint64_t request)
{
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
        if (entry->state == State::Queued || entry->state == State::Unplaced) {
            entry->state = State::Dropped;
            unwritten.swap(entry->data);
            // Others may have waited behind it.
            _wake.notify_one();
        } else if (entry->state == State::Failed) {
            --_unsaved;
        } else if (!_isAbandoned) {
            Push({ .kind = Task::Kind::Release, .entry = entry, .client = 0, .share = 0 });
        }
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
    _idle.wait(lock, [this] { return !CanGoOn() && !_busy; });
}

bool ChangeJournal::HasUnwritten() const
{
    const std::scoped_lock lock(_mutex);
    return !_tasks.empty() || _busy;
}

void ChangeJournal::Pause(bool paused)
{
    const std::scoped_lock lock(_mutex);
    _paused = paused;
    _wake.notify_one();
}

// Under _mutex.
bool ChangeJournal::CanGoOn() const
{
    return !_tasks.empty() && (_tasks.front().kind != Task::Kind::Write || _tasks.front().entry->state != State::Unplaced);
}

// Under _mutex.
void ChangeJournal::NoteFailed(Entry& entry)
{
    // The server may have answered it meanwhile.
    if (_entries.contains(entry.request)) {
        entry.state = State::Failed;
        ++_unsaved;
    }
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
        _wake.wait(lock, stop, [this] { return CanGoOn() && !_paused; });
        if (!CanGoOn()) {
            return;
        }
        const Task task = std::move(_tasks.front());
        _tasks.pop_front();
        _busy = true;
        lock.unlock();
        Execute(task);
        lock.lock();
        _busy = false;
        if (!CanGoOn()) {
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
        // Null: there was no room for it.
        if (task.entry->written.header != nullptr) {
            _segments.Release(task.entry->written);
        }
        // Here rather than on the main queue: it may delete the file.
        task.entry->file.reset();
        break;
    case Task::Kind::SetOwner:
        _segments.SetOwner(task.client, task.share);
        break;
    case Task::Kind::Retry: {
        _segments.Retry();
        const std::scoped_lock lock(_mutex);
        _failed = _segments.HasFailed();
        _retrying = false;
        break;
    }
    }
}

void ChangeJournal::WriteEntry(Entry& entry)
{
    {
        const std::scoped_lock lock(_mutex);
        if (entry.state == State::Dropped) {
            entry.file.reset();
            return;
        }
        if (_unsaved != 0) {
            // After a crash it would be done without the one before it.
            NoteFailed(entry);
            return;
        }
        entry.state = State::Writing;
    }
    // Nobody changes these while it is being written.
    const auto record = _segments.Write({
        .request = entry.request,
        .context = entry.context,
        .head = *entry.head,
        .dataSize = entry.dataSize,
        .packets = entry.file == nullptr ? entry.data.get() : nullptr,
        .file = entry.file != nullptr ? entry.file->GetPath().filename().string() : std::string(),
        .fileOffset = entry.fileOffset,
    });

    Bytes writtenHead;
    Data writtenData;
    {
        const std::scoped_lock lock(_mutex);
        _failed = _segments.HasFailed();
        if (!record.has_value()) {
            NoteFailed(entry);
            return;
        }
        entry.state = State::Written;
        entry.written = *record;
        writtenHead.swap(entry.head);
        writtenData.swap(entry.data);
    }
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
    _segments.Abandon(rebooted);
}

} // namespace FastTransport::TaskQueue
