#pragma once

#include <string_view>

namespace FastTransport::TaskQueue {

// Whether `name` is one path component, so that it stays in the directory it is
// joined to. Returns 0 or an errno. Every handler that reads the name of a file
// from the client calls this before it uses the name.
[[nodiscard]] int CheckEntryName(std::string_view name) noexcept;

} // namespace FastTransport::TaskQueue
