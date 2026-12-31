#pragma once

#include <type_traits>

namespace FastTransport::Protocol {

// What a message can carry. Not an address: it means nothing to the other side, and one
// that comes back must not be trusted. Send an ID and look it up.
template <class T>
concept trivial = std::is_trivial_v<T> && !std::is_pointer_v<T> && !std::is_null_pointer_v<T>;
} // namespace FastTransport::Protocol
