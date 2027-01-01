#pragma once

#include <chrono>
#include <cstddef>
#include <memory>
#include <tuple>

#include "ConnectionState.hpp"
#include "IPacket.hpp"
#include "IncomingSyns.hpp"
#include "KeyRing.hpp"

namespace FastTransport::Protocol {

class Connection;
class IConnectionInternal;

class IConnectionState {
public:
    IConnectionState() = default;
    IConnectionState(const IConnectionState&) = default;
    IConnectionState(IConnectionState&&) = default;
    IConnectionState& operator=(const IConnectionState&) = default;
    IConnectionState& operator=(IConnectionState&&) = default;
    virtual ~IConnectionState() = default;

    virtual std::tuple<ConnectionState, IPacket::List> OnRecvPackets(IPacket::Ptr&& packet, IConnectionInternal& connection) = 0;
    virtual ConnectionState SendPackets(IConnectionInternal& connection) = 0;
    virtual ConnectionState OnTimeOut(IConnectionInternal& connection) = 0;
    [[nodiscard]] virtual std::chrono::milliseconds GetTimeout() const = 0;
    virtual void ProcessInflightPackets(IConnectionInternal& connection) = 0;
};

// OnRecvPackets has no default: each state says what it does with a packet.
class BasicConnectionState : public IConnectionState {
public:
    ConnectionState SendPackets(IConnectionInternal& /*connection*/) override;
    ConnectionState OnTimeOut(IConnectionInternal& /*connection*/) override;
    [[nodiscard]] std::chrono::milliseconds GetTimeout() const override;
    void ProcessInflightPackets(IConnectionInternal& connection) override;
};

class ConnectionEvents;

class ListenState {
public:
    // The connection that answers `syn`. Null if there are `keys` and the SYN was made without them.
    static std::shared_ptr<Connection> Listen(const IncomingSyn& syn, ConnectionID myID, ConnectionEvents& subscriber, std::shared_ptr<const KeyRing> keys, std::size_t receiveSlots);
};

class SendingSynState final : public BasicConnectionState {
public:
    std::tuple<ConnectionState, IPacket::List> OnRecvPackets(IPacket::Ptr&& packet, IConnectionInternal& connection) override;
    ConnectionState SendPackets(IConnectionInternal& connection) override;
};

class WaitingSynAckState final : public BasicConnectionState {
public:
    std::tuple<ConnectionState, IPacket::List> OnRecvPackets(IPacket::Ptr&& packet, IConnectionInternal& connection) override;
    ConnectionState SendPackets(IConnectionInternal& connection) override;
    ConnectionState OnTimeOut(IConnectionInternal& connection) override;
    // The other side may not be there yet: SYN is repeated this often.
    [[nodiscard]] std::chrono::milliseconds GetTimeout() const override;
};

class SendingSynAckState final : public BasicConnectionState {
public:
    std::tuple<ConnectionState, IPacket::List> OnRecvPackets(IPacket::Ptr&& packet, IConnectionInternal& connection) override;
    ConnectionState SendPackets(IConnectionInternal& connection) override;
};

class DataState final : public BasicConnectionState {
public:
    std::tuple<ConnectionState, IPacket::List> OnRecvPackets(IPacket::Ptr&& packet, IConnectionInternal& connection) override;
    ConnectionState SendPackets(IConnectionInternal& connection) override;
    [[nodiscard]] ConnectionState OnTimeOut(IConnectionInternal& connection) override;
    [[nodiscard]] std::chrono::milliseconds GetTimeout() const override;
};

class ClosingState final : public BasicConnectionState {
public:
    std::tuple<ConnectionState, IPacket::List> OnRecvPackets(IPacket::Ptr&& packet, IConnectionInternal& connection) override;
};

class ClosedState final : public BasicConnectionState {
public:
    std::tuple<ConnectionState, IPacket::List> OnRecvPackets(IPacket::Ptr&& packet, IConnectionInternal& connection) override;
};
} // namespace FastTransport::Protocol
