#pragma once

#ifdef __linux__

#include <filesystem>

#include "RemoteServers.hpp"

namespace FastTransport::Test {

// Chains of changes in which each needs the ones before: names used again,
// files moved in and out of directories that are themselves moved.
bool ChangeNames(const std::filesystem::path& mount);

bool NamesAreChanged(const std::filesystem::path& root);

// The last of them is there: the truncate.
bool MadeAllChanges(const std::filesystem::path& root);

// The client knows the names in the root, so that it needs no answer for them.
bool PrepareNames(const RestartSetup& setup);

} // namespace FastTransport::Test

#endif // __linux__
