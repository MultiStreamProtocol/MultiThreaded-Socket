#pragma once

#include <functional>

#include "ConnectionKey.hpp"
#include "HeaderTypes.hpp"

namespace FastTransport::Protocol {

class ConnectionEvents {
public:
    ConnectionEvents() = default;
    ConnectionEvents(const ConnectionEvents&) = default;
    ConnectionEvents(ConnectionEvents&&) = default;
    ConnectionEvents& operator=(const ConnectionEvents&) = default;
    ConnectionEvents& operator=(ConnectionEvents&&) = default;
    virtual ~ConnectionEvents() = default;
    virtual void OnSendPacket() = 0;
    // There are only acknowledgements to send: they may wait a little for others.
    virtual void OnSendAck() { OnSendPacket(); }
    // Calls `work` while no other thread receives for the connection. Not for the receiver itself.
    virtual void RunAsReceiver(const std::function<void()>& work) { work(); }
    // The connection `key` has ended its session with `peer`, which must learn of it.
    virtual void OnAbandoned(const ConnectionKey& /*key*/, ConnectionID /*peer*/) { }
    // The connection `key` begins a session with the same program: returns the ID it has from now
    // on. With the old one, packets that are late would belong to the new session.
    [[nodiscard]] virtual ConnectionID OnNewSession(const ConnectionKey& key) { return key.GetID(); }
};

} // namespace FastTransport::Protocol
