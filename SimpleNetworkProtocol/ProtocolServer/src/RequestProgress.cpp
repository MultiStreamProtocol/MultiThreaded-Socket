#include "RequestProgress.hpp"

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <limits>
#include <sys/mman.h>
#include <system_error>
#include <unistd.h>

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
    const int descriptor = open(file.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0600); // NOLINT(hicpp-signed-bitwise, hicpp-vararg, cppcoreguidelines-pro-type-vararg)
    void* memory = MAP_FAILED; // NOLINT(cppcoreguidelines-pro-type-cstyle-cast, performance-no-int-to-ptr)
    if (descriptor >= 0) {
        if (ftruncate(descriptor, sizeof(State)) == 0) {
            memory = mmap(nullptr, sizeof(State), PROT_READ | PROT_WRITE, MAP_SHARED, descriptor, 0); // NOLINT(hicpp-signed-bitwise)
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

void RequestProgress::SetClient(std::uint64_t client)
{
    const BootId boot = ReadBootId();
    if (_state->client != client) {
        *_state = {};
        _state->client = client;
        _state->boot = boot;
    }
    if (_state->boot != boot) {
        _state->boot = boot;
        _state->begun = std::numeric_limits<std::uint64_t>::max();
    }
    _done = _state->done;
    _begun = _state->begun;
}

void RequestProgress::Finish(std::uint64_t request, int error) noexcept
{
    if (error != 0) {
        const std::size_t slot = _state->failures++ % MaxFailures;
        _state->lastFailures.at(slot) = { .request = request, .error = static_cast<std::uint64_t>(error) };
    }
    _state->done = request;
}

int RequestProgress::GetError(std::uint64_t request) const noexcept
{
    for (const auto& failure : _state->lastFailures) {
        if (failure.request == request) {
            return static_cast<int>(failure.error);
        }
    }
    return 0;
}

} // namespace FastTransport::TaskQueue
