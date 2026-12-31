
#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <span>
#include <string>
#include <vector>

#include "Concepts.hpp"
#include "IPacket.hpp"

namespace FastTransport::Protocol {

class MessageWriter final {
public:
    explicit MessageWriter(IPacket::List&& packets);
    MessageWriter(const MessageWriter&) = delete;
    MessageWriter(MessageWriter&&) noexcept;
    MessageWriter& operator=(const MessageWriter&) = delete;
    MessageWriter& operator=(MessageWriter&&) noexcept;
    ~MessageWriter();

    template <trivial T>
    MessageWriter& operator<<(const T& trivial); // NOLINT(fuchsia-overloaded-operator)
    MessageWriter& operator<<(IPacket::List&& packets); // NOLINT(fuchsia-overloaded-operator)

    template <class T>
    MessageWriter& operator<<(const std::basic_string<T>& string); // NOLINT(fuchsia-overloaded-operator)
    MessageWriter& operator<<(const std::filesystem::path& path); // NOLINT(fuchsia-overloaded-operator)

    template <trivial T>
    MessageWriter& operator<<(std::span<T> span); // NOLINT(fuchsia-overloaded-operator)
                                                  //
    // The message begins with the number of its packets and an ID: requests are
    // numbered, an answer carries the ID of its request, others have 0.
    static constexpr std::size_t HeaderSize = sizeof(std::uint32_t) + sizeof(std::uint64_t);
    // Set in the ID of a request that is sent again because the other side was
    // started anew. It may have been done before.
    static constexpr std::uint64_t RepeatedBit = 1ULL << 63U;
    // Set in the ID of a request that need not wait for any request before it
    // that is not answered yet (IConnection::SendUrgent).
    static constexpr std::uint64_t OvertakesBit = 1ULL << 62U;
    // Set in the ID of a request that was sent ahead of its order, because a later
    // one needs it soon (IConnection::SendHurrying). That one follows and names it.
    static constexpr std::uint64_t HurriedBit = 1ULL << 61U;
    // Set in the ID of an answer that the other side may get before what was sent earlier
    // and is still on its way, so that it need not wait for a lost packet of another
    // message. Those sent later and without this bit still wait for it.
    static constexpr std::uint64_t AnyOrderBit = 1ULL << 60U;
    static constexpr std::uint64_t FlagBits = RepeatedBit | OvertakesBit | HurriedBit | AnyOrderBit;
    // Of a message that is ready to be sent: its ID with the flags.
    [[nodiscard]] static std::uint64_t ReadId(IPacket& first);
    static void WriteId(IPacket& first, std::uint64_t messageId);
    void SetId(std::uint64_t messageId) noexcept { _id = messageId; }
    [[nodiscard]] std::uint64_t GetId() const noexcept { return _id; }
    // What was written, without the header. Not for messages that took over
    // packets (operator<<(IPacket::List&&)). Before GetWritedPackets.
    [[nodiscard]] std::vector<std::byte> CopyWritten();
    // The same into `content`: the first bytes, if it is smaller than GetWrittenSize.
    void CopyWritten(std::span<std::byte> content);
    [[nodiscard]] std::size_t GetWrittenSize();

    MessageWriter& write(const void* data, std::size_t size);
    // The next `size` bytes of the message are the caller's to fill, before the
    // message is taken (GetWritedPackets). In the order of the message.
    [[nodiscard]] std::vector<std::span<std::byte>> Reserve(std::size_t size);
    // What follows begins in the next packet. The one the writer is in ends here: it must
    // have something in it.
    void EndPacket();
    // The next `size` bytes are in the packets already, starting at `offset` of
    // the first payload: that has to be where the writer is.
    void Accept(std::size_t offset, std::size_t size);
    [[nodiscard]] IPacket::List GetPackets();
    // The last packet ends where the writer is: what is not used is not sent.
    [[nodiscard]] IPacket::List GetWritedPackets();
    // How much each of the packets carries.
    [[nodiscard]] std::size_t GetPayloadSize();
    [[nodiscard]] IPacket::List GetDataPackets(std::size_t size);
    void AddFreePackets(IPacket::List&& freePackets);

private:
    IPacket& GetPacket();
    IPacket& GetNextPacket();
    // Force the packet currently under `_packet` to advertise its full
    // buffer. The writer's `_offset` advances against
    // `GetPayload().size()`; if a packet enters the writer with a stale
    // shorter size in its header, that arithmetic underflows and the next
    // `subspan(_offset)` call asserts in libstdc++ debug mode.
    void NormalizeCurrentPacket();

    IPacket::List _packets;
    IPacket::List::Iterator _packet;
    std::uint32_t _writedPacketNumber { 1 };
    std::uint64_t _id { 0 };
    std::size_t _offset { HeaderSize };
};

template <trivial T>
MessageWriter& MessageWriter::operator<<(const T& trivial) // NOLINT(fuchsia-overloaded-operator)
{
    return write(&trivial, sizeof(T)); // NOLINT(bugprone-sizeof-expression, bugprone-multi-level-implicit-pointer-conversion)
}

template <class T>
MessageWriter& MessageWriter::operator<<(const std::basic_string<T>& string) // NOLINT(fuchsia-overloaded-operator)
{
    static_assert(sizeof(std::int64_t) == sizeof(typename std::basic_string<T>::size_type));
    operator<<(string.size());
    write(string.c_str(), string.size() * sizeof(T));
    return *this;
}

template <trivial T>
MessageWriter& MessageWriter::operator<<(std::span<T> span) // NOLINT(fuchsia-overloaded-operator)
{
    static_assert(sizeof(std::uint64_t) == sizeof(typename std::span<T>::size_type));
    operator<<(span.size());
    return write(span.data(), span.size() * sizeof(T));
}

} // namespace FastTransport::Protocol
