#pragma once

#include <filesystem>
#include <string>
#include <string_view>

namespace FastTransport::TaskQueue {

// Those of a listxattr(2) result that the client may see (IsServedXattr).
std::string KeepServedXattrs(std::string_view names, bool trusted);
// Whether it is certain that the client may see none, trusted.* included.
bool HasNoXattrs(const std::filesystem::path& path);
// The same for an entry of an open directory: the kernel does not walk the whole path again.
bool HasNoXattrs(int directory, const std::string& name);

} // namespace FastTransport::TaskQueue
