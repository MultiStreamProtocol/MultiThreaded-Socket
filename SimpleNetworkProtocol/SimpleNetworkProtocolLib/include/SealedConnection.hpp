#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <stop_token>
#include <vector>

#include "CompressionRule.hpp"
#include "FrameKey.hpp"
#include "IConnection.hpp"
#include "IPacket.hpp"
#include "Opener.hpp"
#include "OrderedLane.hpp"
#include "Sealer.hpp"
#include "SendPool.hpp"
#include "SessionKeys.hpp"
#include "WorkerPool.hpp"

namespace FastTransport::Protocol {

// Encrypts what goes through another connection, whose sides have made a secret (KeyRing).
// It seems to be a connection like the other: the same messages come out of it, with the
// data in the same packets.
//
// It has packets of its own for the messages of the application. Those of the connection
// below carry only sealed ones. So both need their packets at start (PacketPools::GiveTo).
//
// Who seals a message is chosen at start (SealOn). The thread that receives opens a single one
// itself; of several that came together the workers open some too. Messages keep the
// order of the connection below in both directions: only one that need not wait for its turn
// (MessageWriter::AnyOrderBit) may come earlier, and whole, as each message does.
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

    enum class SealOn : std::uint8_t {
        // The thread that sends: its cache still has the data. For a program that sends
        // its data on several threads.
        Sender,
        // The workers, but for small messages. For one that sends on one thread.
        Workers,
    };

    // The connection below must be used by nobody else from now on.
    SealedConnection(IConnection::Ptr below, Side side, SealOn sealOn, Compression compression);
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
    [[nodiscard]] std::size_t GetLinkPackets() const override { return _below->GetLinkPackets(); }
    void ExpectRestart() override { _below->ExpectRestart(); }
    [[nodiscard]] bool IsLost() const override { return _below->IsLost(); }
    [[nodiscard]] bool Restart(std::stop_token stop) override;
    [[nodiscard]] std::uint32_t GetSession() const override;
    void SendInSession(std::uint32_t session, IPacket::List&& data) override;
    void SendUrgent(std::uint32_t session, IPacket::List&& data) override;
    void SendHurrying(std::uint32_t session, IPacket::List&& data, std::vector<std::uint64_t>&& needed) override;
    void StopSending() noexcept override { _stopSending.request_stop(); }

    void Abandon() override;
    void Close() override;
    [[nodiscard]] bool IsClosed() const override { return _below->IsClosed(); }

private:
    // More than any message has: the other side may be wrong.
    static constexpr std::size_t MaxPackets = 8192;

    // They work beside the thread that receives, and that which sends.
    static constexpr std::size_t WorkerThreads = 4;
    // To wake a worker costs more than to seal so many bytes.
    static constexpr std::size_t LeastForWorker = 16384;
    // Opened ahead of the application: as many as the threads need to stay busy.
    static constexpr std::size_t MaxAhead = 4 * WorkerThreads;

    // Of LZ4, whose fastest is far slower than the encryption.
    static constexpr Sealer::Acceleration Acceleration = 1;
    // The rest is for the application, the disk and the network.
    static constexpr double CoresToCompress = 2.0;

    // What one session needs to seal and to open. Any thread.
    class Session {
    public:
        Session(std::uint32_t number, std::shared_ptr<SentKeys> sent);
        [[nodiscard]] std::uint32_t GetNumber() const noexcept { return _number; }
        // Each is for one thread at a time.
        [[nodiscard]] std::unique_ptr<Sealer> TakeSealer();
        void GiveBack(std::unique_ptr<Sealer> sealer);
        [[nodiscard]] std::unique_ptr<Opener> TakeOpener();
        void GiveBack(std::unique_ptr<Opener> opener);

    private:
        std::uint32_t _number;
        std::shared_ptr<SentKeys> _sent;
        std::mutex _mutex;
        // Under _mutex.
        std::vector<std::unique_ptr<Sealer>> _sealers;
        std::vector<std::unique_ptr<Opener>> _openers;
    };

    // A message on its way to be sent.
    struct Outgoing {
        std::shared_ptr<Session> session;
        IPacket::List plain;
        std::vector<std::size_t> ends;
        IPacket::List free; // for the sealed message
    } __attribute__((aligned(128)));

    // A message that came, to be opened by the first thread that has time.
    struct Incoming {
        std::shared_ptr<Session> session;
        IPacket::List sealed;
        IPacket::List free; // for the plain message
        FrameKeys keys;
        std::uint64_t messageId = 0;
        std::atomic<bool> isTaken { false };
        // The rest is for the receiving thread again once this is set.
        std::atomic<bool> isDone { false };
        const char* error = nullptr;
        IPacket::List opened;
    } __attribute__((aligned(128)));

    using Forward = std::move_only_function<void(IPacket::List&&)>;

    [[nodiscard]] std::shared_ptr<Session> GetCurrentSession() const;
    // Waits until the connection below has a secret for its session.
    [[nodiscard]] bool BeginSession(const std::stop_token& stop);
    // Seals `plain` here or on a worker and passes it on, unless the session is over.
    void SealAndSend(std::uint32_t session, IPacket::List&& plain, Forward forward);
    // Nothing if that is not possible. The packets it does not need go back in any case.
    [[nodiscard]] IPacket::List Seal(Outgoing& message);
    [[nodiscard]] bool ShouldCompress(CompressionRule::Clock::time_point now);
    [[nodiscard]] IPacket::List TakePacketsToSeal(std::uint32_t session, std::size_t count);

    // The receiving thread.
    // Puts them into _sealed, those that came before their turn (IConnection::Recv) in front.
    void Accept(IPacket::List&& received);
    // Prepares the message at the front of _sealed, if all of it is there. False if
    // it must be tried again, after a wait of `patience` for free packets.
    [[nodiscard]] bool BeginOpening(std::chrono::milliseconds patience);
    [[nodiscard]] IPacket::List TakeOpened();
    // Any thread.
    void Open(Incoming& message);
    // Gives back the packets of all that came and was not delivered.
    void DropReceived();
    // The session ends (IConnection::Abandon). Returns no packets.
    IPacket::List Refuse(const char* reason, IPacket::List&& sealed);

    IConnection::Ptr _below;
    Side _side;
    SealOn _sealOn;
    Compression _compression;
    CompressionRule _rule;
    // Those of the connection below, for sealed messages: how many there are, and how many were
    // filled since the start.
    std::atomic<std::size_t> _sealedPackets { 0 };
    std::atomic<std::uint64_t> _filledPackets { 0 };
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
    std::deque<std::shared_ptr<Incoming>> _incoming;
    const char* _refused = nullptr; // what is wrong with the message after _incoming
    std::unique_ptr<ReceivedKeys> _receivedKeys; // of _session

    OrderedLane _lane; // only for SealOn::Workers
    // The last one: its threads use all the others.
    WorkerPool _workers { WorkerThreads };
};

} // namespace FastTransport::Protocol
