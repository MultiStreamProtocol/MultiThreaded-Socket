#include "RequestProgress.hpp"

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <limits>
#include <mutex>
#include <span>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <system_error>
#include <unistd.h>
#include <utility>

#include "Logger.hpp"

namespace FastTransport::TaskQueue {

namespace {
    // Raise it whenever RequestProgress::State or the meaning of a field changes: an
    // old file must not be read with the new layout.
    constexpr std::uint64_t Magic = 0x31474F5250504E53ULL; // "SNPPROG1"

    // Returns the error. On the disk at once: after a crash of the system the new
    // magic number must not be there beside old pages.
    int Clear(int descriptor, std::span<std::byte> memory)
    {
        std::ranges::fill(memory, std::byte { 0 });
        // It may have been longer.
        if (ftruncate(descriptor, static_cast<off_t>(memory.size())) != 0 || msync(memory.data(), memory.size(), MS_SYNC) != 0) {
            return errno;
        }
        return 0;
    }
} // namespace

RequestProgress::BootId RequestProgress::ReadBootId()
{
    BootId boot {};
    std::ifstream("/proc/sys/kernel/random/boot_id").read(boot.data(), boot.size() - 1);
    return boot;
}

RequestProgress::RequestProgress(const std::filesystem::path& file)
{
    std::filesystem::create_directories(file.parent_path());
    static_assert(sizeof(State) == 328976, "the layout of the file has changed: raise Magic, then correct this number");
    const int descriptor = open(file.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0600); // NOLINT(bugprone-signed-bitwise, hicpp-vararg, cppcoreguidelines-pro-type-vararg)
    int error = descriptor < 0 ? errno : 0;
    void* memory = MAP_FAILED; // NOLINT(cppcoreguidelines-pro-type-cstyle-cast, performance-no-int-to-ptr)
    bool isNew = false;
    bool isForeign = false;
    if (descriptor >= 0) {
        struct stat status {};
        error = fstat(descriptor, &status) == 0 ? 0 : errno;
        isNew = error == 0 && status.st_size == 0;
        if (error == 0) {
            // Reserved now: a write to a mapped page without space is a SIGBUS.
            // What the file has already is kept.
            error = posix_fallocate(descriptor, 0, sizeof(State));
        }
        if (error == 0) {
            memory = mmap(nullptr, sizeof(State), PROT_READ | PROT_WRITE, MAP_SHARED, descriptor, 0); // NOLINT(bugprone-signed-bitwise)
            error = memory == MAP_FAILED ? errno : 0; // NOLINT(cppcoreguidelines-pro-type-cstyle-cast, performance-no-int-to-ptr)
        }
        if (memory != MAP_FAILED) { // NOLINT(cppcoreguidelines-pro-type-cstyle-cast, performance-no-int-to-ptr)
            isForeign = !isNew && (std::cmp_not_equal(status.st_size, sizeof(State)) || static_cast<const State*>(memory)->magic != Magic);
            if (isForeign) {
                error = Clear(descriptor, std::span(static_cast<std::byte*>(memory), sizeof(State)));
            }
        }
        close(descriptor);
    }
    if (error != 0 || memory == MAP_FAILED) { // NOLINT(cppcoreguidelines-pro-type-cstyle-cast, performance-no-int-to-ptr)
        if (memory != MAP_FAILED) { // NOLINT(cppcoreguidelines-pro-type-cstyle-cast, performance-no-int-to-ptr)
            munmap(memory, sizeof(State));
        }
        if (isNew) {
            // The next start would take what is left for a file of another version.
            std::error_code ignored;
            std::filesystem::remove(file, ignored);
        }
        throw std::system_error(error, std::generic_category(), "cannot reserve or map " + file.string());
    }
    _state = static_cast<State*>(memory);
    if (isForeign) {
        _state->wasReset = 1;
    }
    // Last: until then the file counts as one of another version.
    _state->magic = Magic;
    if (isForeign) {
        LOGGER() << "[RequestProgress] " << "not a file of this version, reset: " << file << ". Journals of earlier clients will not be accepted";
    }
}

RequestProgress::~RequestProgress()
{
    munmap(_state, sizeof(State));
}

bool RequestProgress::Knows(std::uint64_t client) const noexcept
{
    return std::ranges::contains(_state->clients, client, &ClientState::client);
}

bool RequestProgress::SetClient(std::uint64_t client)
{
    const BootId boot = ReadBootId();
    const std::scoped_lock lock(_mutex);
    auto* state = std::ranges::find(_state->clients, client, &ClientState::client);
    if (state == _state->clients.end()) {
        state = std::ranges::min_element(_state->clients, {}, &ClientState::used);
        *state = {};
        _state->early.at(static_cast<std::size_t>(state - _state->clients.begin())) = {};
        if (_state->wasReset != 0) {
            // It may be the client whose progress was in the file of another version.
            state->begun = std::numeric_limits<std::uint64_t>::max();
        }
        state->client = client;
        state->boot = boot;
        _state->wasReset = 0;
    }
    state->used = std::ranges::max(_state->clients, {}, &ClientState::used).used + 1;
    if (state->boot != boot) {
        state->boot = boot;
        state->begun = std::numeric_limits<std::uint64_t>::max();
        // What they wrote may not have reached the disk.
        for (auto& slot : _state->early.at(static_cast<std::size_t>(state - _state->clients.begin()))) {
            slot.isDone = 0;
        }
    }
    _done = state->done;
    _begun = state->begun;
    _passed = 0;
    _started = 0;
    return std::exchange(_client, state) != state;
}

void RequestProgress::Begin(std::uint64_t request)
{
    const std::scoped_lock lock(_mutex);
    if (_client != nullptr) {
        _started = std::max(_started, request);
        _client->begun = _started;
    }
}

void RequestProgress::Finish(std::uint64_t request, int error)
{
    const std::scoped_lock lock(_mutex);
    if (_client == nullptr) {
        return;
    }
    NoteFailure(request, error);
    _client->done = std::max(_client->done, request);
}

void RequestProgress::NoteError(std::uint64_t request, int error)
{
    const std::scoped_lock lock(_mutex);
    if (_client != nullptr) {
        NoteFailure(request, error);
    }
}

void RequestProgress::NoteDone(std::uint64_t request)
{
    const std::scoped_lock lock(_mutex);
    if (_client != nullptr) {
        _client->done = std::max(_client->done, request);
    }
}

void RequestProgress::NotePassed(std::uint64_t request)
{
    const std::scoped_lock lock(_mutex);
    _passed = std::max(_passed, request);
}

void RequestProgress::NoteFailure(std::uint64_t request, int error) noexcept
{
    if (error != 0) {
        const std::size_t slot = _client->failures++ % MaxFailures;
        _client->lastFailures.at(slot) = { .request = request, .error = static_cast<std::uint64_t>(error) };
    }
}

void RequestProgress::BeginEarly(std::uint64_t request)
{
    const std::scoped_lock lock(_mutex);
    if (_client == nullptr) {
        return;
    }
    auto& slots = GetSlots();
    if (std::ranges::contains(slots, request, &EarlySlot::request)) {
        // Sent again.
        return;
    }
    const auto isFree = [this](const EarlySlot& slot) { return slot.request <= _client->done; };
    auto* slot = std::ranges::find_if(slots, isFree);
    if (slot == slots.end()) {
        _client->done = std::max(_client->done, _passed);
        slot = std::ranges::find_if(slots, isFree);
    }
    if (slot == slots.end()) {
        // The client keeps to MaxEarly.
        LOGGER() << "[RequestProgress] " << "no place to note a request done ahead of its order: " << request;
        return;
    }
    slot->isDone = 0;
    slot->request = request;
}

void RequestProgress::FinishEarly(std::uint64_t request, int error)
{
    const std::scoped_lock lock(_mutex);
    if (_client == nullptr) {
        return;
    }
    NoteFailure(request, error);
    auto& slots = GetSlots();
    if (auto* const slot = std::ranges::find(slots, request, &EarlySlot::request); slot != slots.end()) {
        slot->isDone = 1;
    }
}

RequestProgress::Early RequestProgress::GetEarly(std::uint64_t request) const
{
    const std::scoped_lock lock(_mutex);
    if (_client == nullptr || request == 0) {
        return Early::No;
    }
    const auto& slots = GetSlots();
    const auto* const slot = std::ranges::find(slots, request, &EarlySlot::request);
    if (slot == slots.end()) {
        return Early::No;
    }
    return slot->isDone != 0 ? Early::Done : Early::Begun;
}

int RequestProgress::GetError(std::uint64_t request) const
{
    const std::scoped_lock lock(_mutex);
    if (_client != nullptr) {
        for (const auto& failure : _client->lastFailures) {
            if (failure.request == request) {
                return static_cast<int>(failure.error);
            }
        }
    }
    return 0;
}

} // namespace FastTransport::TaskQueue
