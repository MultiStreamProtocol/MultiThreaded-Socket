#pragma once

#include <chrono>
#include <cstdint>

#include "IPacket.hpp"
#include "MultiList.hpp" // IWYU pragma: export
#include "SpeedController.hpp"

namespace FastTransport::Protocol {

class OutgoingPacket {
    using clock = std::chrono::steady_clock;

public:
    using List = FastTransport::Containers::MultiList<OutgoingPacket>;

    OutgoingPacket() = default;
    OutgoingPacket(const OutgoingPacket&) = delete;
    OutgoingPacket(OutgoingPacket&&) = default;
    OutgoingPacket(IPacket::Ptr&& packet, bool needAck);
    OutgoingPacket& operator=(const OutgoingPacket&) = delete;
    OutgoingPacket& operator=(OutgoingPacket&&) = default;
    ~OutgoingPacket() = default;

    [[nodiscard]] const IPacket::Ptr& GetPacket() const;
    IPacket::Ptr& GetPacket();
    [[nodiscard]] bool NeedAck() const;
    [[nodiscard]] clock::time_point GetSendTime() const;
    void SetSendTime(clock::time_point sendTime);
    // The connection that sent it (Connection::GetNumber); 0: none, it is a reset.
    [[nodiscard]] std::uint32_t GetSender() const noexcept { return _sender; }
    void SetSender(std::uint32_t sender) noexcept { _sender = sender; }
    [[nodiscard]] const SpeedController::Stamp& GetStamp() const noexcept { return _stamp; }
    // It was sent an odd number of times, more than once: the last time as a repetition
    // of a lost one, and no copy followed.
    [[nodiscard]] bool IsRepeatedOnce() const noexcept { return _repeatedOnce; }
    // Remembers that the packet was sent before.
    void SetStamp(const SpeedController::Stamp& stamp) noexcept;

private:
    SpeedController::Stamp _stamp;
    IPacket::Ptr _packet;
    clock::time_point _sendTime;
    std::uint32_t _sender {};
    bool _sent {};
    bool _repeatedOnce {};
    bool _needAck {};
};
} // namespace FastTransport::Protocol
