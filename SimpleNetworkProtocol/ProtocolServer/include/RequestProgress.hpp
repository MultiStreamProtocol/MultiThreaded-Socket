#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <mutex>

#include "MessageType.hpp"

namespace FastTransport::TaskQueue {

// Server: which of the client's requests that change files were done. Kept in a
// file mapped into memory, so it survives the process, and the next one can tell
// the client what need not be done again. Any thread.
//
// The last request before which all are done tells it for these. Writes that were
// done after it may be done once more, in order. Those
// done ahead of their order (RequestLane) are noted one by one until the others
// have caught up.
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
    void Begin(std::uint64_t request);
    void Finish(std::uint64_t request, int error);
    // Instead of Finish, for writes, which may end before earlier ones: first how it
    // ended, then, when all before it are done too, NoteDone.
    void NoteError(std::uint64_t request, int error);
    void NoteDone(std::uint64_t request);

    // One in order that changes nothing: all before it are done.
    void NotePassed(std::uint64_t request);
    // One that is done ahead of its order. Those after it wait for it.
    void BeginEarly(std::uint64_t request);
    void FinishEarly(std::uint64_t request, int error);
    enum class Early : std::uint8_t {
        No,
        // It may have been done or not.
        Begun,
        Done,
    };
    [[nodiscard]] Early GetEarly(std::uint64_t request) const;
    // As many as the client may ask for.
    static constexpr std::size_t MaxEarly = MaxHurriedRequests;

    // As of SetClient, i.e. what the last run of the server had done.
    [[nodiscard]] std::uint64_t GetDone() const noexcept { return _done; }
    // Requests between GetDone and this one may have been done or not. After a
    // crash of the system the file may be older than the files it tells of:
    // that holds for all later requests then. So it does for the first new client
    // after a file of another version was reset.
    [[nodiscard]] std::uint64_t GetBegun() const noexcept { return _begun; }
    // How a done request ended, if it is one of the last.
    [[nodiscard]] int GetError(std::uint64_t request) const;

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
    struct EarlySlot {
        // 0: free. Free too when all up to the request are done.
        std::uint64_t request;
        std::uint64_t isDone;
    } __attribute__((aligned(16)));
    struct State { // NOLINT(altera-struct-pack-align): the layout of the file
        // Another one: the file is not of this version.
        std::uint64_t magic;
        // Not 0: a file of another version was here. The first client that is not
        // remembered may have requests that were done.
        std::uint64_t wasReset;
        std::array<ClientState, MaxClients> clients;
        // By the place in `clients`.
        std::array<std::array<EarlySlot, MaxEarly>, MaxClients> early;
    };

    static BootId ReadBootId();
    [[nodiscard]] std::array<EarlySlot, MaxEarly>& GetSlots() const { return _state->early.at(static_cast<std::size_t>(_client - _state->clients.data())); }
    // Under _mutex.
    void NoteFailure(std::uint64_t request, int error) noexcept;

    mutable std::mutex _mutex;
    std::uint64_t _passed = 0;
    // The last one that began since SetClient.
    std::uint64_t _started = 0;

    State* _state;
    // Null before SetClient.
    ClientState* _client = nullptr;
    std::uint64_t _done = 0;
    std::uint64_t _begun = 0;
};

} // namespace FastTransport::TaskQueue
