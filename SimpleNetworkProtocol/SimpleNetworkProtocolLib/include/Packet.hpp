#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <span>
#include <vector>

#include "ConnectionAddr.hpp"
#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "PayloadSize.hpp"

namespace FastTransport::Protocol {

class Packet final : public IPacket {
public:
    using Ptr = std::shared_ptr<Packet>;

    Packet(const Packet& that) = delete;
    Packet& operator=(const Packet& that) = delete;
    Packet(Packet&& that) = delete;
    Packet& operator=(Packet&& that) = delete;

    explicit Packet(int size);
    ~Packet() override;

    // Of the whole process: packets are created only at start.
    [[nodiscard]] static std::size_t GetCreatedCount() noexcept { return _created.load(std::memory_order_relaxed); }
    [[nodiscard]] static std::size_t GetDestroyedCount() noexcept { return _destroyed.load(std::memory_order_relaxed); }

    [[nodiscard]] std::span<SeqNumberType> GetAcks() override;
    void SetAcks(std::span<const SeqNumberType> acks) override;

    [[nodiscard]] PacketType GetPacketType() const override;
    void SetPacketType(PacketType type) override;
    [[nodiscard]] ConnectionID GetSrcConnectionID() const override;
    void SetSrcConnectionID(ConnectionID connectionId) override;
    [[nodiscard]] ConnectionID GetDstConnectionID() const override;
    void SetDstConnectionID(ConnectionID connectionId) override;
    [[nodiscard]] SeqNumberType GetSeqNumber() const override;
    void SetSeqNumber(SeqNumberType seq) override;
    [[nodiscard]] SeqNumberType GetAckNumber() const override;
    void SetAckNumber(SeqNumberType ack) override;
    void SetMagic() override;
    void SetReceivedSize(std::size_t size) override;
    [[nodiscard]] bool IsValid() const override;

    std::span<ElementType> GetPayload() override;
    void SetPayload(std::span<const ElementType> payload) override;
    void SetPayloadSize(std::size_t size) override;
    [[nodiscard]] std::size_t GetCapacity() const override { return _element.size() - PacketOverhead; }

    [[nodiscard]] const ConnectionAddr& GetDstAddr() const override
    {
        return _dstAddr;
    }

    // TODO: remove and use GetDstAddr for assign
    void SetAddr(const ConnectionAddr& addr) override
    {
        _dstAddr = addr;
    }

    [[nodiscard]] std::chrono::nanoseconds GetTime() const
    {
        return _time;
    }

    void SetTime(const std::chrono::nanoseconds& time)
    {
        _time = time;
    }

    std::vector<ElementType>& GetElement() override
    {
        return _element;
    }

    std::span<ElementType> GetBuffer() override;

private:
    inline static std::atomic<std::size_t> _created { 0 };
    inline static std::atomic<std::size_t> _destroyed { 0 };

    mutable std::vector<ElementType> _element;
    std::size_t _receivedSize; // the whole buffer if the packet was made here

    ConnectionAddr _dstAddr;
    std::chrono::nanoseconds _time;
};

} // namespace FastTransport::Protocol
