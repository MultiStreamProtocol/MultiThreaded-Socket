#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <memory>
#include <span>
#include <vector>

#include "ConnectionAddr.hpp"
#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "PacketMemory.hpp"

namespace FastTransport::Protocol {

class Packet final : public IPacket {
public:
    using Ptr = std::shared_ptr<Packet>;

    Packet(const Packet& that) = delete;
    Packet& operator=(const Packet& that) = delete;
    Packet(Packet&& that) = delete;
    Packet& operator=(Packet&& that) = delete;

    // `size`: of the header and the payload, which lie in a row.
    explicit Packet(int size);
    // Number `index` of those in `memory`.
    Packet(std::shared_ptr<PacketMemory> memory, std::size_t index);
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
    void SetWholePayload() override { _isWhole = true; }
    void ReleaseMemory() override;
    void ClaimMemory() override;
    [[nodiscard]] std::size_t GetCapacity() const override { return _payload.size(); }

    [[nodiscard]] const ConnectionAddr& GetDstAddr() const override
    {
        return _dstAddr;
    }

    // TODO: remove and use GetDstAddr for assign
    void SetAddr(const ConnectionAddr& addr) override
    {
        _dstAddr = addr;
    }

    std::span<ElementType> GetHeader() override;
    std::span<ElementType> GetPayloadBuffer() override { return _payload; }
    void SetDatagram(std::span<const ElementType> datagram) override;

private:
    inline static std::atomic<std::size_t> _created { 0 };
    inline static std::atomic<std::size_t> _destroyed { 0 };

    [[nodiscard]] std::size_t GetSize() const { return HeaderSize + _payload.size(); }

    std::vector<ElementType> _inRow; // the header and the payload, or empty
    std::array<ElementType, HeaderSize> _apart {}; // the header, if only the payload is in `_memory`
    std::shared_ptr<PacketMemory> _memory;
    std::size_t _index = 0; // there
    ElementType* _header; // in one of the first three
    std::span<ElementType> _payload;
    // The size in the header does not count: it is the capacity, and is written there before anybody reads it.
    bool _isWhole = false;
    std::size_t _receivedSize; // the whole buffer if the packet was made here

    ConnectionAddr _dstAddr;
};

} // namespace FastTransport::Protocol
