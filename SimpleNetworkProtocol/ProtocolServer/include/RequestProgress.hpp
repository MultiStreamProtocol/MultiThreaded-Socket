#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <filesystem>

namespace FastTransport::TaskQueue {

// Server, used by the requests in the RequestLane, one at a time: which of the client's requests that change files were
// done. Kept in a file mapped into memory, so it survives the process, and the
// next one can tell the client what need not be done again.
class RequestProgress {
public:
    explicit RequestProgress(const std::filesystem::path& file);
    RequestProgress(const RequestProgress&) = delete;
    RequestProgress(RequestProgress&&) = delete;
    RequestProgress& operator=(const RequestProgress&) = delete;
    RequestProgress& operator=(RequestProgress&&) = delete;
    ~RequestProgress();

    // The last clients are remembered: one that crashed comes back for the
    // changes in its journal, maybe after others.
    static constexpr std::size_t MaxClients = 16;
    [[nodiscard]] bool Knows(std::uint64_t client) const noexcept;
    // The requests that follow are of this client. A new one begins at 0.
    // Returns whether those before were of another.
    bool SetClient(std::uint64_t client);
    void Begin(std::uint64_t request) noexcept;
    void Finish(std::uint64_t request, int error) noexcept;

    // As of SetClient, i.e. what the last run of the server had done.
    [[nodiscard]] std::uint64_t GetDone() const noexcept { return _done; }
    // Requests between GetDone and this one may have been done or not. After a
    // crash of the system the file may be older than the files it tells of:
    // that holds for all later requests then.
    [[nodiscard]] std::uint64_t GetBegun() const noexcept { return _begun; }
    // How a done request ended, if it is one of the last.
    [[nodiscard]] int GetError(std::uint64_t request) const noexcept;

    // For a test: the system was started anew.
    void ForgetBoot() noexcept { _client->boot = {}; }

private:
    using BootId = std::array<char, 40>;
    struct Failure {
        std::uint64_t request;
        std::uint64_t error;
    } __attribute__((aligned(16)));
    static constexpr std::size_t MaxFailures = 256;
    struct ClientState { // NOLINT(altera-struct-pack-align): the layout of the file
        std::uint64_t client;
        // Grows with each SetClient.
        std::uint64_t used;
        std::uint64_t begun;
        std::uint64_t done;
        std::uint64_t failures;
        BootId boot;
        std::array<Failure, MaxFailures> lastFailures;
    };
    struct State { // NOLINT(altera-struct-pack-align): the layout of the file
        std::array<ClientState, MaxClients> clients;
    };

    static BootId ReadBootId();

    State* _state;
    // Null before SetClient.
    ClientState* _client = nullptr;
    std::uint64_t _done = 0;
    std::uint64_t _begun = 0;
};

} // namespace FastTransport::TaskQueue
