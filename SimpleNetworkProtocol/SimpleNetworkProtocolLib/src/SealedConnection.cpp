#include "SealedConnection.hpp"

#include <Tracy.hpp>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <openssl/crypto.h>
#include <stop_token>
#include <thread>
#include <utility>
#include <vector>

#include "IConnection.hpp"
#include "IPacket.hpp"
#include "Logger.hpp"
#include "MessageWriter.hpp"
#include "Opener.hpp"
#include "PayloadParts.hpp"
#include "ReplayWindow.hpp"
#include "SealedFrame.hpp"
#include "Sealer.hpp"
#include "SessionKeys.hpp"

namespace FastTransport::Protocol {

namespace {
    constexpr std::size_t Whole = std::numeric_limits<std::size_t>::max();
    // How often a thread that waits for packets looks whether that is still of use.
    constexpr std::chrono::milliseconds Patience { 50 };

    std::uint32_t ReadCount(IPacket& first)
    {
        std::uint32_t count = 0;
        std::memcpy(&count, first.GetPayload().data(), sizeof(count));
        return count;
    }

    // The bit is set on the way (SendQueue::Hurry).
    MessageContext GetContextOf(std::uint64_t messageId) { return { .messageId = messageId & ~MessageWriter::HurriedBit, .part = 0 }; }
} // namespace

SealedConnection::Session::Session(std::uint32_t number, std::shared_ptr<SessionKeys> keys)
    : _number(number)
    , _keys(std::move(keys))
{
}

std::unique_ptr<Sealer> SealedConnection::Session::TakeSealer()
{
    {
        const std::scoped_lock lock(_mutex);
        if (!_idle.empty()) {
            // The one used last: its buffers may still be in the cache.
            auto sealer = std::move(_idle.back());
            _idle.pop_back();
            return sealer;
        }
    }
    return std::make_unique<Sealer>(_keys);
}

void SealedConnection::Session::GiveBack(std::unique_ptr<Sealer> sealer)
{
    const std::scoped_lock lock(_mutex);
    _idle.push_back(std::move(sealer));
}

SealedConnection::SealedConnection(IConnection::Ptr below, Side side)
    : _below(std::move(below))
    , _side(side)
{
}

SealedConnection::~SealedConnection() = default;

bool SealedConnection::Begin(const std::stop_token& stop)
{
    ExpectRestart();
    return BeginSession(stop) || (IsLost() && Restart(stop));
}

bool SealedConnection::BeginSession(const std::stop_token& stop)
{
    using namespace std::chrono_literals;
    while (!stop.stop_requested() && !IsClosed() && !IsLost()) {
        if (auto secret = _below->GetSecret()) {
            const bool connects = _side == Side::Connecting;
            // The server connects.
            const auto sent = connects ? Direction::ServerToClient : Direction::ClientToServer;
            const auto received = connects ? Direction::ClientToServer : Direction::ServerToClient;
            _opener.emplace(std::make_shared<const SessionKeys>(*secret, received, CipherType::Aes256Gcm, 0));
            _replay = ReplayWindow();
            auto session = std::make_shared<Session>(_below->GetSession(), std::make_shared<SessionKeys>(*secret, sent, CipherType::Aes256Gcm, 0));
            OPENSSL_cleanse(secret->data(), secret->size());
            const std::scoped_lock lock(_sessionMutex);
            _session = std::move(session);
            return true;
        }
        std::this_thread::sleep_for(5ms);
    }
    return false;
}

bool SealedConnection::Restart(std::stop_token stop)
{
    _below->AddFreeRecvPackets(std::move(_sealed));
    while (_below->Restart(stop)) {
        if (BeginSession(stop)) {
            return true;
        }
        if (!IsLost()) {
            break;
        }
    }
    return false;
}

std::shared_ptr<SealedConnection::Session> SealedConnection::GetCurrentSession() const
{
    const std::scoped_lock lock(_sessionMutex);
    return _session;
}

std::uint32_t SealedConnection::GetSession() const
{
    const auto session = GetCurrentSession();
    return session == nullptr ? 0 : session->GetNumber();
}

IPacket::List SealedConnection::GetFreeSendPackets(std::stop_token stop)
{
    return _plainToSend->WaitAndTakeAll(stop, [this] { return IsClosed(); });
}

void SealedConnection::Send(IPacket::List&& data)
{
    SendInSession(GetSession(), std::move(data));
}

IPacket::List SealedConnection::Send2(std::stop_token stop, IPacket::List&& data)
{
    Send(std::move(data));
    return GetFreeSendPackets(std::move(stop));
}

void SealedConnection::SendInSession(std::uint32_t session, IPacket::List&& data)
{
    if (auto sealed = Seal(session, std::move(data)); !sealed.empty()) {
        _below->SendInSession(session, std::move(sealed));
    }
}

void SealedConnection::SendUrgent(std::uint32_t session, IPacket::List&& data)
{
    if (auto sealed = Seal(session, std::move(data)); !sealed.empty()) {
        _below->SendUrgent(session, std::move(sealed));
    }
}

void SealedConnection::SendHurrying(std::uint32_t session, IPacket::List&& data, std::vector<std::uint64_t>&& needed)
{
    if (auto sealed = Seal(session, std::move(data)); !sealed.empty()) {
        _below->SendHurrying(session, std::move(sealed), std::move(needed));
    }
}

IPacket::List SealedConnection::TakePacketsToSeal(std::uint32_t session, std::size_t count)
{
    ZoneScopedN("SealedConnection::TakePacketsToSeal");
    const auto pool = _below->GetSendPool();
    const auto stop = _stopSending.get_token();
    const std::scoped_lock lock(_takingPackets);
    while (!IsClosed() && !IsLost() && _below->GetSession() == session) {
        if (auto packets = pool->Take(stop, count, count, 0, Patience); !packets.empty()) {
            return packets;
        }
        if (stop.stop_requested()) {
            break;
        }
    }
    return {};
}

IPacket::List SealedConnection::Seal(std::uint32_t session, IPacket::List&& plain) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    ZoneScopedN("SealedConnection::Seal");
    if (plain.empty()) {
        return {};
    }
    IPacket::List sealed;
    if (const auto current = GetCurrentSession(); current != nullptr && current->GetNumber() == session) {
        const std::size_t capacity = plain.front()->GetCapacity();
        const PayloadParts parts(plain, 0, Whole);
        std::vector<std::size_t> ends;
        std::size_t position = 0;
        std::size_t left = plain.size();
        for (const auto& packet : plain) {
            const std::size_t size = packet->GetPayload().size();
            position += size;
            if (--left != 0 && size < capacity) {
                ends.push_back(position);
            }
        }
        if (auto free = TakePacketsToSeal(session, Sealer::CountPackets(parts, ends, capacity, MessageWriter::HeaderSize)); !free.empty()) {
            const std::uint64_t messageId = MessageWriter::ReadId(*plain.front());
            auto sealer = current->TakeSealer();
            if (auto result = sealer->Seal(parts, ends, GetContextOf(messageId), free, Sealer::NoCompression, MessageWriter::HeaderSize)) {
                sealed = std::move(*result);
                const auto count = static_cast<std::uint32_t>(sealed.size());
                std::memcpy(sealed.front()->GetPayload().data(), &count, sizeof(count));
                MessageWriter::WriteId(*sealed.front(), messageId);
            }
            current->GiveBack(std::move(sealer));
            _below->AddFreeSendPackets(std::move(free));
        }
    }
    _plainToSend->GiveBack(std::move(plain));
    return sealed;
}

IPacket::List SealedConnection::Recv(std::stop_token stop, IPacket::List&& freePackets)
{
    ZoneScopedN("SealedConnection::Recv");
    AddFreeRecvPackets(std::move(freePackets));
    while (!IsClosed()) {
        if (!_sealed.empty()) {
            if (_sealed.front()->GetPayload().size() < MessageWriter::HeaderSize) {
                return Refuse("its first packet is too short", {});
            }
            const std::size_t count = ReadCount(*_sealed.front());
            if (count == 0 || count > MaxPackets) {
                return Refuse("it has a wrong number of packets", {});
            }
            if (count <= _sealed.size()) {
                return Open(stop, _sealed.TryGenerate(count));
            }
        }
        auto received = _below->Recv(stop, IPacket::List());
        if (received.empty()) {
            return {};
        }
        _sealed.splice(std::move(received));
    }
    return {};
}

IPacket::List SealedConnection::Recv(std::size_t size, std::stop_token stop, IPacket::List&& freePackets)
{
    AddFreeRecvPackets(std::move(freePackets));
    IPacket::List result;
    while (result.size() < size) {
        auto message = Recv(stop, IPacket::List());
        if (message.empty()) {
            break;
        }
        result.splice(std::move(message));
    }
    return result;
}

IPacket::List SealedConnection::Open(const std::stop_token& stop, IPacket::List&& sealed)
{
    ZoneScopedN("SealedConnection::Open");
    const std::uint64_t messageId = MessageWriter::ReadId(*sealed.front());
    const PayloadParts parts(sealed, MessageWriter::HeaderSize, Whole);
    const auto info = Opener::Inspect(parts, sealed.front()->GetCapacity());
    if (!_opener || !info || info->packets > MaxPackets) {
        return Refuse("it is not encrypted, or cut", std::move(sealed));
    }
    if (!_replay.Accept(info->firstNumber, info->frames)) {
        return Refuse("it came before", std::move(sealed));
    }
    IPacket::List free;
    while (free.empty()) {
        if (stop.stop_requested() || IsClosed()) {
            _below->AddFreeRecvPackets(std::move(sealed));
            return {};
        }
        free = _plainReceived->Take(stop, info->packets, info->packets, 0, Patience);
    }
    auto opened = _opener->Open(parts, GetContextOf(messageId), free);
    AddFreeRecvPackets(std::move(free));
    if (!opened) {
        return Refuse("it was changed on the way, or made with another key", std::move(sealed));
    }
    auto& first = *opened->front();
    if (first.GetPayload().size() < MessageWriter::HeaderSize || ReadCount(first) != opened->size()) {
        AddFreeRecvPackets(std::move(*opened));
        return Refuse("the number of packets in it is wrong", std::move(sealed));
    }
    MessageWriter::WriteId(first, MessageWriter::ReadId(first) | (messageId & MessageWriter::HurriedBit));
    // At once: the other side may send as many more.
    _below->AddFreeRecvPackets(std::move(sealed));
    return std::move(*opened);
}

IPacket::List SealedConnection::Refuse(const char* reason, IPacket::List&& sealed)
{
    LOGGER() << "[SealedConnection] " << "the connection is closed, a message cannot be opened: " << reason;
    _below->AddFreeRecvPackets(std::move(sealed));
    _below->AddFreeRecvPackets(std::move(_sealed));
    Close();
    return {};
}

void SealedConnection::Close()
{
    _below->Close();
    // As Connection::Close does.
    (void)_plainToSend->CountFree();
    _plainToSend->WakeAll();
}

} // namespace FastTransport::Protocol
