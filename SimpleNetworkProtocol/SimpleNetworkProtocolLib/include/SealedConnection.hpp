#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <stop_token>
#include <vector>

#include "IConnection.hpp"
#include "IPacket.hpp"
#include "Opener.hpp"
#include "ReplayWindow.hpp"
#include "Sealer.hpp"
#include "SendPool.hpp"
#include "SessionKeys.hpp"

namespace FastTransport::Protocol {

// Encrypts what goes through another connection, whose sides have made a secret (KeyRing).
// It seems to be a connection like the other: the same messages come out of it, with the
// data in the same packets.
//
// It has packets of its own for the messages of the application. Those of the connection
// below carry only sealed ones. So both need their packets at start (PacketPools::GiveTo).
//
// A message is sealed on the thread that sends it, whose cache still has the data. The
// thread that receives opens them.
//
// A sealed message begins with the number of its packets and its ID, as each message does:
// the connection below looks at the ID (SendHurrying). They are repeated inside. Frames
// (Sealer) follow.
class SealedConnection final : public IConnection {
public:
    enum class Side : std::uint8_t {
        Connecting,
        Accepting,
    };

    // The connection below must be used by nobody else from now on.
    SealedConnection(IConnection::Ptr below, Side side);
    SealedConnection(const SealedConnection&) = delete;
    SealedConnection(SealedConnection&&) = delete;
    SealedConnection& operator=(const SealedConnection&) = delete;
    SealedConnection& operator=(SealedConnection&&) = delete;
    ~SealedConnection() override;

    // First of all: waits until the other side has answered. What is sent before has no
    // secret and is dropped. Returns false on `stop`, or if there will be no answer.
    [[nodiscard]] bool Begin(const std::stop_token& stop);

    [[nodiscard]] bool IsConnected() const override { return _below->IsConnected(); }
    [[nodiscard]] const IStatistics& GetStatistics() const override { return _below->GetStatistics(); }
    [[nodiscard]] ConnectionContext& GetContext() override { return _below->GetContext(); }

    [[nodiscard]] IPacket::List GetFreeSendPackets(std::stop_token stop) override;
    [[nodiscard]] IPacket::List TryGetFreeSendPackets() override { return _plainToSend->TakeAll(); }
    // They come back once the message is sealed, not when the other side has it.
    [[nodiscard]] std::shared_ptr<SendPool> GetSendPool() override { return _plainToSend; }
    void Send(IPacket::List&& data) override;
    [[nodiscard]] IPacket::List Send2(std::stop_token stop, IPacket::List&& data) override;
    // One message each time. For one thread, with Restart.
    [[nodiscard]] IPacket::List Recv(std::stop_token stop, IPacket::List&& freePackets) override;
    [[nodiscard]] IPacket::List Recv(std::size_t size, std::stop_token stop, IPacket::List&& freePackets) override;
    void AddFreeRecvPackets(IPacket::List&& freePackets) override { _plainReceived->GiveBack(std::move(freePackets)); }
    void AddFreeSendPackets(IPacket::List&& freePackets) override { _plainToSend->GiveBack(std::move(freePackets)); }

    [[nodiscard]] std::chrono::steady_clock::duration GetSilence() const override { return _below->GetSilence(); }
    void ExpectRestart() override { _below->ExpectRestart(); }
    [[nodiscard]] bool IsLost() const override { return _below->IsLost(); }
    [[nodiscard]] bool Restart(std::stop_token stop) override;
    [[nodiscard]] std::uint32_t GetSession() const override;
    void SendInSession(std::uint32_t session, IPacket::List&& data) override;
    void SendUrgent(std::uint32_t session, IPacket::List&& data) override;
    void SendHurrying(std::uint32_t session, IPacket::List&& data, std::vector<std::uint64_t>&& needed) override;
    void StopSending() noexcept override { _stopSending.request_stop(); }

    void Close() override;
    [[nodiscard]] bool IsClosed() const override { return _below->IsClosed(); }

private:
    // More than any message has: the other side may be wrong.
    static constexpr std::size_t MaxPackets = 8192;

    // What is sent in one session. Any thread.
    class Session {
    public:
        Session(std::uint32_t number, std::shared_ptr<SessionKeys> keys);
        [[nodiscard]] std::uint32_t GetNumber() const noexcept { return _number; }
        // Each is for one thread at a time.
        [[nodiscard]] std::unique_ptr<Sealer> TakeSealer();
        void GiveBack(std::unique_ptr<Sealer> sealer);

    private:
        std::uint32_t _number;
        std::shared_ptr<SessionKeys> _keys;
        std::mutex _mutex;
        std::vector<std::unique_ptr<Sealer>> _idle; // under _mutex
    };

    [[nodiscard]] std::shared_ptr<Session> GetCurrentSession() const;
    // Waits until the connection below has a secret for its session.
    [[nodiscard]] bool BeginSession(const std::stop_token& stop);
    // Nothing if the session is over. The packets of `plain` go back in any case.
    [[nodiscard]] IPacket::List Seal(std::uint32_t session, IPacket::List&& plain);
    [[nodiscard]] IPacket::List TakePacketsToSeal(std::uint32_t session, std::size_t count);

    // The receiving thread.
    [[nodiscard]] IPacket::List Open(const std::stop_token& stop, IPacket::List&& sealed);
    // The connection cannot be used after that. Returns no packets.
    IPacket::List Refuse(const char* reason, IPacket::List&& sealed);

    IConnection::Ptr _below;
    Side _side;
    std::shared_ptr<SendPool> _plainToSend = std::make_shared<SendPool>();
    std::shared_ptr<SendPool> _plainReceived = std::make_shared<SendPool>();
    std::stop_source _stopSending;
    // One message after another takes its packets: a long one would never get them if
    // short ones took each that comes back.
    std::mutex _takingPackets;

    mutable std::mutex _sessionMutex;
    std::shared_ptr<Session> _session; // under _sessionMutex

    // Of the receiving thread.
    IPacket::List _sealed;
    std::optional<Opener> _opener;
    ReplayWindow _replay;
};

} // namespace FastTransport::Protocol
