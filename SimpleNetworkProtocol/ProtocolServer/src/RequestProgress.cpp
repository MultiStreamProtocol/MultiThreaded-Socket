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
#include <sys/mman.h>
#include <system_error>
#include <unistd.h>
#include <utility>

#include "Logger.hpp"

namespace FastTransport::TaskQueue {

RequestProgress::BootId RequestProgress::ReadBootId()
{
    BootId boot {};
    std::ifstream("/proc/sys/kernel/random/boot_id").read(boot.data(), boot.size() - 1);
    return boot;
}

RequestProgress::RequestProgress(const std::filesystem::path& file)
{
    std::filesystem::create_directories(file.parent_path());
    const int descriptor = open(file.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0600); // NOLINT(bugprone-signed-bitwise, hicpp-vararg, cppcoreguidelines-pro-type-vararg)
    void* memory = MAP_FAILED; // NOLINT(cppcoreguidelines-pro-type-cstyle-cast, performance-no-int-to-ptr)
    if (descriptor >= 0) {
        if (ftruncate(descriptor, sizeof(State)) == 0) {
            memory = mmap(nullptr, sizeof(State), PROT_READ | PROT_WRITE, MAP_SHARED, descriptor, 0); // NOLINT(bugprone-signed-bitwise)
        }
        close(descriptor);
    }
    if (memory == MAP_FAILED) { // NOLINT(cppcoreguidelines-pro-type-cstyle-cast, performance-no-int-to-ptr)
        throw std::system_error(errno, std::generic_category(), "cannot map " + file.string());
    }
    _state = static_cast<State*>(memory);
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
        state->client = client;
        state->boot = boot;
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
    return std::exchange(_client, state) != state;
}

void RequestProgress::Begin(std::uint64_t request)
{
    const std::scoped_lock lock(_mutex);
    if (_client != nullptr) {
        _client->begun = request;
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
