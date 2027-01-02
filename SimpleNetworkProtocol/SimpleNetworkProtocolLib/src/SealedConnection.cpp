#include "SealedConnection.hpp"

#include <Tracy.hpp>
#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <stop_token>
#include <thread>
#include <utility>
#include <vector>

#include "CompressionRule.hpp"
#include "FrameKey.hpp"
#include "Hkdf.hpp"
#include "IConnection.hpp"
#include "IPacket.hpp"
#include "Logger.hpp"
#include "MessageWriter.hpp"
#include "Opener.hpp"
#include "PayloadParts.hpp"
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

    template <class T>
    std::unique_ptr<T> TakeLast(std::mutex& mutex, std::vector<std::unique_ptr<T>>& idle)
    {
        const std::scoped_lock lock(mutex);
        if (idle.empty()) {
            return nullptr;
        }
        auto last = std::move(idle.back());
        idle.pop_back();
        return last;
    }
} // namespace

SealedConnection::Session::Session(std::uint32_t number, std::shared_ptr<SentKeys> sent)
    : _number(number)
    , _sent(std::move(sent))
{
}

std::unique_ptr<Sealer> SealedConnection::Session::TakeSealer()
{
    // The one used last: its buffers may still be in the cache.
    auto sealer = TakeLast(_mutex, _sealers);
    return sealer != nullptr ? std::move(sealer) : std::make_unique<Sealer>(_sent);
}

void SealedConnection::Session::GiveBack(std::unique_ptr<Sealer> sealer)
{
    const std::scoped_lock lock(_mutex);
    _sealers.push_back(std::move(sealer));
}

std::unique_ptr<Opener> SealedConnection::Session::TakeOpener()
{
    auto opener = TakeLast(_mutex, _openers);
    return opener != nullptr ? std::move(opener) : std::make_unique<Opener>();
}

void SealedConnection::Session::GiveBack(std::unique_ptr<Opener> opener)
{
    const std::scoped_lock lock(_mutex);
    _openers.push_back(std::move(opener));
}

SealedConnection::SealedConnection(IConnection::Ptr below, Side side, SealOn sealOn, Compression compression)
    : _below(std::move(below))
    , _side(side)
    , _sealOn(sealOn)
    , _compression(compression)
    , _rule(CoresToCompress)
{
}

SealedConnection::~SealedConnection() = default;

bool SealedConnection::Begin(const std::stop_token& stop)
{
    _sealedPackets = _below->GetSendPool()->CountFree();
    _below->ReleaseUnusedOf(_plainToSend);
    _below->ReleaseUnusedOf(_plainReceived);
    ExpectRestart();
    return BeginSession(stop) || (IsLost() && Restart(stop));
}

bool SealedConnection::BeginSession(const std::stop_token& stop)
{
    using namespace std::chrono_literals;
    while (!stop.stop_requested() && !IsClosed() && !IsLost()) {
        if (auto secret = _below->TakeSecret()) {
            const bool connects = _side == Side::Connecting;
            // The server connects.
            const auto sent = connects ? Direction::ServerToClient : Direction::ClientToServer;
            const auto received = connects ? Direction::ClientToServer : Direction::ServerToClient;
            auto session = std::make_shared<Session>(_below->GetSession(), std::make_shared<SentKeys>(*secret, sent, CipherType::Aes256Gcm, 0));
            _receivedKeys = std::make_unique<ReceivedKeys>(*secret, received, CipherType::Aes256Gcm, 0);
            Wipe(*secret);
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
    // It is of the old session, whose keys and numbers end here.
    DropReceived();
    _refused = nullptr;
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
    SealAndSend(session, std::move(data), [this, session](IPacket::List&& sealed) { _below->SendInSession(session, std::move(sealed)); });
}

void SealedConnection::SendUrgent(std::uint32_t session, IPacket::List&& data)
{
    SealAndSend(session, std::move(data), [this, session](IPacket::List&& sealed) { _below->SendUrgent(session, std::move(sealed)); });
}

void SealedConnection::SendHurrying(std::uint32_t session, IPacket::List&& data, std::vector<std::uint64_t>&& needed)
{
    // The lane passes it on after all that was given before: what it needs is there then.
    SealAndSend(session, std::move(data), [this, session, needed = std::move(needed)](IPacket::List&& sealed) mutable { _below->SendHurrying(session, std::move(sealed), std::move(needed)); });
} // NOLINT(clang-analyzer-cplusplus.NewDeleteLeaks): move_only_function frees what it holds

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

void SealedConnection::SealAndSend(std::uint32_t session, IPacket::List&& plain, Forward forward) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    if (plain.empty()) {
        return;
    }
    Outgoing message { .session = GetCurrentSession(), .plain = std::move(plain), .ends = {}, .free = {} };
    const std::size_t capacity = message.plain.front()->GetCapacity();
    std::size_t size = 0;
    std::size_t left = message.plain.size();
    for (const auto& packet : message.plain) {
        const std::size_t part = packet->GetPayload().size();
        size += part;
        if (--left != 0 && part < capacity) {
            message.ends.push_back(size);
        }
    }
    if (message.session != nullptr && message.session->GetNumber() == session) {
        // Here, so that the messages get their packets in their order.
        message.free = TakePacketsToSeal(session, Sealer::CountPackets(PayloadParts(message.plain, 0, Whole), message.ends, capacity, MessageWriter::HeaderSize));
    }
    if (message.free.empty()) {
        _plainToSend->GiveBack(std::move(message.plain));
        return;
    }
    if (_sealOn == SealOn::Sender) {
        if (auto sealed = Seal(message); !sealed.empty()) {
            forward(std::move(sealed));
        }
        return;
    }
    auto seal = [message = std::move(message), forward = std::move(forward), place = _lane.Reserve(), this] mutable noexcept {
        if (auto sealed = Seal(message); !sealed.empty()) {
            place.Complete([forward = std::move(forward), sealed = std::move(sealed)] mutable noexcept { forward(std::move(sealed)); });
        }
    };
    if (size < LeastForWorker) {
        seal();
    } else {
        _workers.Run(std::move(seal));
    }
}

bool SealedConnection::ShouldCompress(CompressionRule::Clock::time_point now)
{
    if (_compression != Compression::Auto) {
        return _compression == Compression::Always;
    }
    // Those that are not free wait to be sent or for their acknowledgement, or a thread is
    // filling them.
    const auto pool = _below->GetSendPool();
    const std::uint64_t filled = _filledPackets;
    const std::size_t used = _sealedPackets - std::min(_sealedPackets.load(), pool->CountFree());
    return _rule.IsWorthIt(now, (filled - std::min<std::uint64_t>(filled, used)) * pool->GetPayloadSize());
}

IPacket::List SealedConnection::Seal(Outgoing& message)
{
    ZoneScopedN("SealedConnection::Seal");
    const std::uint64_t messageId = MessageWriter::ReadId(*message.plain.front());
    const auto start = CompressionRule::Clock::now();
    const bool compress = ShouldCompress(start);
    const std::size_t plainSize = PayloadParts(message.plain, 0, Whole).Size();
    const std::size_t capacity = message.free.front()->GetCapacity();
    auto sealer = message.session->TakeSealer();
    auto sealed = sealer->Seal(PayloadParts(message.plain, 0, Whole), message.ends, GetContextOf(messageId), message.free, compress ? Acceleration : Sealer::NoCompression, MessageWriter::HeaderSize);
    message.session->GiveBack(std::move(sealer));
    _plainToSend->GiveBack(std::move(message.plain));
    _below->AddFreeSendPackets(std::move(message.free));
    if (!sealed) {
        return {};
    }
    _filledPackets += sealed->size();
    _rule.Note(plainSize, sealed->size() * capacity, compress ? std::optional(CompressionRule::Clock::now() - start) : std::nullopt);
    const auto count = static_cast<std::uint32_t>(sealed->size());
    std::memcpy(sealed->front()->GetPayload().data(), &count, sizeof(count));
    MessageWriter::WriteId(*sealed->front(), messageId);
    return std::move(*sealed);
}

IPacket::List SealedConnection::Recv(std::stop_token stop, IPacket::List&& freePackets)
{
    using namespace std::chrono_literals;
    ZoneScopedN("SealedConnection::Recv");
    AddFreeRecvPackets(std::move(freePackets));
    while (!IsClosed() && !stop.stop_requested()) {
        // The workers begin with those behind the first one, which this thread takes itself.
        while (_incoming.size() < MaxAhead && BeginOpening(0ms)) {
            if (_incoming.size() > 1) {
                _workers.Run([this, message = _incoming.back()] noexcept { Open(*message); });
            }
        }
        if (!_incoming.empty()) {
            return TakeOpened();
        }
        if (_refused != nullptr) {
            return Refuse(_refused, {});
        }
        if (!_sealed.empty() && ReadCount(*_sealed.front()) <= _sealed.size()) {
            // The application has all the packets. What it holds back does not depend on this
            // message: those before it are delivered.
            (void)BeginOpening(Patience);
            continue;
        }
        auto received = _below->Recv(stop, IPacket::List());
        if (received.empty()) {
            return {};
        }
        Accept(std::move(received));
    }
    return {};
}

void SealedConnection::Accept(IPacket::List&& received) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    const auto end = std::ranges::find_if(received, [](const auto& packet) { return packet->GetMessagePlace() == 0; });
    const auto count = static_cast<std::size_t>(std::ranges::distance(received.begin(), end));
    if (count != 0) {
        // Whole messages: _sealed may have only a part of the one whose turn it is.
        auto ahead = received.TryGenerate(count);
        ahead.splice(std::move(_sealed));
        _sealed = std::move(ahead);
    }
    _sealed.splice(std::move(received));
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

bool SealedConnection::BeginOpening(std::chrono::milliseconds patience)
{
    if (_sealed.empty() || _refused != nullptr) {
        return false;
    }
    auto& first = *_sealed.front();
    if (first.GetPayload().size() < MessageWriter::HeaderSize) {
        _refused = "its first packet is too short";
        return false;
    }
    const std::size_t count = ReadCount(first);
    if (count == 0 || count > MaxPackets) {
        _refused = "it has a wrong number of packets";
        return false;
    }
    if (count > _sealed.size()) {
        return false;
    }
    auto message = std::make_shared<Incoming>();
    message->sealed = _sealed.TryGenerate(count);
    const auto info = Opener::Inspect(PayloadParts(message->sealed, MessageWriter::HeaderSize, Whole), first.GetCapacity());
    if (!info || info->packets > MaxPackets) {
        _refused = "it is not encrypted, or cut";
    } else {
        message->free = _plainReceived->Take({}, info->packets, info->packets, 0, patience);
        if (!message->free.empty()) {
            if (auto keys = _receivedKeys->Accept(info->firstNumber, info->frames)) {
                message->keys = std::move(*keys);
            } else {
                _refused = "it came before, or nobody can have sent it yet";
                AddFreeRecvPackets(std::move(message->free));
            }
        }
    }
    if (message->free.empty()) {
        // To the front again.
        message->sealed.splice(std::move(_sealed));
        _sealed = std::move(message->sealed);
        return false;
    }
    message->session = GetCurrentSession();
    message->messageId = MessageWriter::ReadId(first);
    _incoming.push_back(std::move(message));
    return true;
}

IPacket::List SealedConnection::TakeOpened()
{
    const auto message = std::move(_incoming.front());
    _incoming.pop_front();
    Open(*message);
    // Another thread may be at it.
    message->isDone.wait(false);
    if (message->error != nullptr) {
        return Refuse(message->error, std::move(message->sealed));
    }
    return std::move(message->opened);
}

void SealedConnection::Open(Incoming& message)
{
    if (message.isTaken.exchange(true)) {
        return;
    }
    ZoneScopedN("SealedConnection::Open");
    auto opener = message.session->TakeOpener();
    auto opened = opener->Open(PayloadParts(message.sealed, MessageWriter::HeaderSize, Whole), message.keys, GetContextOf(message.messageId), message.free);
    message.keys = FrameKeys();
    message.session->GiveBack(std::move(opener));
    AddFreeRecvPackets(std::move(message.free));
    if (!opened) {
        message.error = "it was changed on the way, or made with another key";
    } else if (auto& first = *opened->front(); first.GetPayload().size() < MessageWriter::HeaderSize || ReadCount(first) != opened->size()) {
        message.error = "the number of packets in it is wrong";
        AddFreeRecvPackets(std::move(*opened));
    } else {
        MessageWriter::WriteId(first, MessageWriter::ReadId(first) | (message.messageId & MessageWriter::HurriedBit));
        message.opened = std::move(*opened);
        // At once: the other side may send as many more.
        _below->AddFreeRecvPackets(std::move(message.sealed));
    }
    message.isDone = true;
    message.isDone.notify_one();
}

void SealedConnection::DropReceived()
{
    _below->AddFreeRecvPackets(std::move(_sealed));
    for (const auto& message : std::exchange(_incoming, {})) {
        Open(*message);
        message->isDone.wait(false);
        AddFreeRecvPackets(std::move(message->opened));
        _below->AddFreeRecvPackets(std::move(message->sealed));
    }
}

IPacket::List SealedConnection::Refuse(const char* reason, IPacket::List&& sealed)
{
    LOGGER() << "[SealedConnection] " << "the session ends, a message cannot be opened: " << reason;
    _below->AddFreeRecvPackets(std::move(sealed));
    DropReceived();
    _refused = nullptr;
    Abandon();
    // The rest of the session is of no use either: nobody can tell where a message begins.
    while (_below->IsLost()) {
        auto rest = _below->Recv({}, {});
        if (rest.empty()) {
            break;
        }
        _below->AddFreeRecvPackets(std::move(rest));
    }
    return {};
}

void SealedConnection::Abandon()
{
    _below->Abandon();
    if (_below->IsClosed()) {
        Close();
    }
}

void SealedConnection::Close()
{
    _below->Close();
    // As Connection::Close does.
    (void)_plainToSend->CountFree();
    _plainToSend->WakeAll();
}

} // namespace FastTransport::Protocol
