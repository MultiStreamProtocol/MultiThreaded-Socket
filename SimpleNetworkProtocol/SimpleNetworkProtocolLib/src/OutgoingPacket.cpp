#include "OutgoingPacket.hpp"

#include <utility>

#include "IPacket.hpp"

namespace FastTransport::Protocol {

OutgoingPacket::OutgoingPacket(IPacket::Ptr&& packet, bool needAck)
    : _packet(std::move(packet))
    , _needAck(needAck)
{
}

const IPacket::Ptr& OutgoingPacket::GetPacket() const
{
    return _packet;
}

IPacket::Ptr& OutgoingPacket::GetPacket()
{
    return _packet;
}

bool OutgoingPacket::NeedAck() const
{
    return _needAck;
}

OutgoingPacket::clock::time_point OutgoingPacket::GetSendTime() const
{
    return _sendTime;
}

void OutgoingPacket::SetSendTime(clock::time_point sendTime)
{
    _sendTime = sendTime;
}

void OutgoingPacket::SetStamp(const SpeedController::Stamp& stamp) noexcept
{
    _stamp = stamp;
    _stamp.repeated = _sent;
    _repeatedOnce = _sent && !_repeatedOnce;
    _sent = true;
}

} // namespace FastTransport::Protocol
