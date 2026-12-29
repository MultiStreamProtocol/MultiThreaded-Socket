#pragma once

#include "cstddef"
#include <cstring>
#include <span>

#include "HeaderTypes.hpp"

namespace FastTransport::Protocol {

const MagicNumber Magic_Number = 0x12345678;
class Header : protected std::span<std::byte> {
public:
    Header(std::byte* start, size_t size)
        : std::span<std::byte>(start, size)
    {
    }

    // The size is what arrived, not that of the buffer.
    [[nodiscard]] bool IsValid() const
    {
        if (size() < HeaderSize) {
            return false;
        }
        MagicNumber magic {};
        std::memcpy(&magic, data(), sizeof(magic));
        if (magic != Magic_Number) {
            return false;
        }
        const std::size_t payloadSize = GetPayloadSize();
        if (payloadSize > size() - HeaderSize) {
            return false;
        }
        return GetPacketType() != PacketType::Sack || payloadSize % sizeof(SeqNumberType) == 0;
    }

    [[nodiscard]] PacketType GetPacketType() const
    {
        PacketType result {};
        std::memcpy(&result, subspan(sizeof(MagicNumber)).data(), sizeof(result));
        return result;
    }

    [[nodiscard]] ConnectionID GetSrcConnectionID() const
    {
        ConnectionID result {};
        std::memcpy(&result, subspan(sizeof(MagicNumber) + sizeof(PacketType)).data(), sizeof(result));
        return result;
    }

    [[nodiscard]] ConnectionID GetDstConnectionID() const
    {
        ConnectionID result {};
        std::memcpy(&result, subspan(sizeof(MagicNumber) + sizeof(PacketType) + sizeof(ConnectionID)).data(), sizeof(result));
        return result;
    }

    [[nodiscard]] SeqNumberType GetSeqNumber() const
    {
        SeqNumberType result {};
        std::memcpy(&result, subspan(sizeof(MagicNumber) + sizeof(PacketType) + sizeof(ConnectionID) + sizeof(ConnectionID)).data(), sizeof(result));
        return result;
    }

    [[nodiscard]] SeqNumberType GetAckNumber() const
    {
        SeqNumberType result {};
        std::memcpy(&result, subspan(sizeof(MagicNumber) + sizeof(PacketType) + sizeof(ConnectionID) + sizeof(ConnectionID) + sizeof(SeqNumberType)).data(), sizeof(result));
        return result;
    }

    [[nodiscard]] PayloadSizeType GetPayloadSize() const
    {
        PayloadSizeType result {};
        std::memcpy(&result, subspan(sizeof(MagicNumber) + sizeof(PacketType) + sizeof(ConnectionID) + sizeof(ConnectionID) + sizeof(SeqNumberType) + sizeof(SeqNumberType)).data(), sizeof(result));
        return result;
    }

    void SetMagic()
    {
        std::memcpy(data(), &Magic_Number, sizeof(Magic_Number));
    }

    void SetPacketType(PacketType type)
    {
        std::memcpy(subspan(sizeof(MagicNumber)).data(), &type, sizeof(type));
    }

    void SetSrcConnectionID(ConnectionID connectionId)
    {
        std::memcpy(subspan(sizeof(MagicNumber) + sizeof(PacketType)).data(), &connectionId, sizeof(connectionId));
    }

    void SetDstConnectionID(ConnectionID connectionId)
    {
        std::memcpy(subspan(sizeof(MagicNumber) + sizeof(PacketType) + sizeof(ConnectionID)).data(), &connectionId, sizeof(connectionId));
    }

    void SetSeqNumber(SeqNumberType seq)
    {
        std::memcpy(subspan(sizeof(MagicNumber) + sizeof(PacketType) + sizeof(ConnectionID) + sizeof(ConnectionID)).data(), &seq, sizeof(seq));
    }

    void SetAckNumber(SeqNumberType ack)
    {
        std::memcpy(subspan(sizeof(MagicNumber) + sizeof(PacketType) + sizeof(ConnectionID) + sizeof(ConnectionID) + sizeof(SeqNumberType)).data(), &ack, sizeof(ack));
    }

    void SetPayloadSize(PayloadSizeType payloadSize)
    {
        std::memcpy(subspan(sizeof(MagicNumber) + sizeof(PacketType) + sizeof(ConnectionID) + sizeof(ConnectionID) + sizeof(SeqNumberType) + sizeof(SeqNumberType)).data(), &payloadSize, sizeof(payloadSize));
    }
};

} // namespace FastTransport::Protocol
