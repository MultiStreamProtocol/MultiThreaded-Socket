#pragma once

namespace FastTransport::Protocol {

enum class ConnectionState {
    SendingSynState,
    WaitingSynAckState,
    SendingSynAckState,
    DataState,
    ClosingState,
    ClosedState,
};

} // namespace FastTransport::Protocol
