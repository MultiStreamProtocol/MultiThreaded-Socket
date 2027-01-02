#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <stop_token>
#include <vector>

#include "Hkdf.hpp"
#include "IPacket.hpp"

namespace FastTransport::Protocol {

class ConnectionContext;
class IStatistics;
class SendPool;

class IConnection {
public:
    using Ptr = std::shared_ptr<IConnection>;

    IConnection() = default;
    IConnection(const IConnection&) = default;
    IConnection(IConnection&&) = default;
    IConnection& operator=(const IConnection&) = default;
    IConnection& operator=(IConnection&&) = default;
    virtual ~IConnection() = default;

    [[nodiscard]] virtual bool IsConnected() const = 0;
    [[nodiscard]] virtual const IStatistics& GetStatistics() const = 0;
    [[nodiscard]] virtual ConnectionContext& GetContext() = 0;

    [[nodiscard]] virtual IPacket::List GetFreeSendPackets(std::stop_token stop) = 0;
    [[nodiscard]] virtual IPacket::List TryGetFreeSendPackets() = 0;
    // Where the free send packets are. It may outlive the connection.
    [[nodiscard]] virtual std::shared_ptr<SendPool> GetSendPool() = 0;
    // It goes through what nobody needs of `pool`, as through its own (SendPool::ReleaseUnused). For one
    // that uses this connection and has packets besides.
    virtual void ReleaseUnusedOf(const std::shared_ptr<SendPool>& /*pool*/) { }
    virtual void Send(IPacket::List&& data) = 0;
    [[nodiscard]] virtual IPacket::List Send2(std::stop_token stop, IPacket::List&& data) = 0;
    // First the messages that came before their turn (MessageWriter::AnyOrderBit), each whole:
    // only their packets have an IPacket::GetMessagePlace. Then the packets that have their
    // turn, in the order they were sent.
    [[nodiscard]] virtual IPacket::List Recv(std::stop_token stop, IPacket::List&& freePackets) = 0;
    [[nodiscard]] virtual IPacket::List Recv(std::size_t size, std::stop_token stop, IPacket::List&& freePackets) = 0;

    virtual void AddFreeRecvPackets(IPacket::List&& freePackets) = 0;
    virtual void AddFreeSendPackets(IPacket::List&& freePackets) = 0;

    // How many full packets the way to the other side holds: its speed times the shortest round
    // trip. 0 if that is not known. Any thread.
    [[nodiscard]] virtual std::size_t GetLinkPackets() const { return 0; }

    // How long nothing has come from the other side. While it is alive and
    // reachable, this stays below a few KeepAliveInterval.
    [[nodiscard]] virtual std::chrono::steady_clock::duration GetSilence() const = 0;
    static constexpr std::chrono::seconds KeepAliveInterval { 3 };

    // The program on the other side may be started anew. It knows nothing of this
    // connection then, and what was on its way is lost. An application that can
    // recover from that calls ExpectRestart at start; the connection is then lost
    // (IsLost) instead of closed, Recv returns nothing once everything received
    // before is taken, and packets to send go straight back to the free ones.
    // Restart begins the next session, with the same packet pools; it waits for
    // the other side if that is the one that connects, and returns false on `stop`.
    // A transport without this never loses a connection.
    virtual void ExpectRestart() { }
    [[nodiscard]] virtual bool IsLost() const { return false; }
    [[nodiscard]] virtual bool Restart(std::stop_token /*stop*/) { return false; }
    // Grows with each Restart. A message made for an earlier session is not sent.
    [[nodiscard]] virtual std::uint32_t GetSession() const { return 0; }
    // What only the two programs know, another one in each session. Nothing before the
    // connection is there, or if the programs have no keys (KeyRing). It is given once in each session
    // and not kept: who takes it wipes it once the keys are made.
    [[nodiscard]] virtual std::optional<Secret> TakeSecret() { return std::nullopt; }
    virtual void SendInSession(std::uint32_t /*session*/, IPacket::List&& data) { Send(std::move(data)); }
    // The same for a message that may arrive before those given earlier: it goes
    // ahead of what still waits to be sent, but not into the middle of what was
    // given to one call. Urgent messages keep their order. A transport may have
    // only the common order.
    virtual void SendUrgent(std::uint32_t session, IPacket::List&& data) { SendInSession(session, std::move(data)); }
    // The same for a message that needs those with the IDs `needed` (MessageWriter)
    // to arrive first: what of them still waits goes just before it, in the order
    // it was given, marked with MessageWriter::HurriedBit.
    virtual void SendHurrying(std::uint32_t session, IPacket::List&& data, std::vector<std::uint64_t>&& /*needed*/) { SendUrgent(session, std::move(data)); } // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)

    // The application ends: a Send that waits for the other side gives up, and its message
    // is dropped. Most transports never wait there.
    virtual void StopSending() noexcept { }

    // The other side sent something nobody can read, or somebody else did in its name. The
    // session ends as if the other side had been started anew: the connection is lost, and
    // the application calls Restart. Without ExpectRestart it is closed.
    virtual void Abandon() { Close(); }

    virtual void Close() = 0;
    [[nodiscard]] virtual bool IsClosed() const = 0;
};
} // namespace FastTransport::Protocol
