#include "UnsentNames.hpp"

#include <algorithm>
#include <optional>
#include <string>
#include <utility>

namespace FastTransport::FileSystem {

void UnsentNames::Keep(const Leaf& directory, std::string after, Names names)
{
    Forget(directory);
    if (_directories.size() == MaxDirectories) {
        _directories.pop_front();
    }
    _directories.push_back({ .leaf = &directory, .after = std::move(after), .names = std::move(names) });
}

std::optional<UnsentNames::Names> UnsentNames::Take(const Leaf& directory, const std::string& after)
{
    const auto found = std::ranges::find(_directories, &directory, &Directory::leaf);
    if (found == _directories.end() || found->after != after) {
        return std::nullopt;
    }
    auto names = std::move(found->names);
    _directories.erase(found);
    return names;
}

std::optional<UnsentNames::Rest> UnsentNames::TakeRest(const Leaf& directory)
{
    const auto found = std::ranges::find(_directories, &directory, &Directory::leaf);
    if (found == _directories.end()) {
        return std::nullopt;
    }
    Rest rest { .after = std::move(found->after), .names = std::move(found->names) };
    _directories.erase(found);
    return rest;
}

void UnsentNames::Forget(const Leaf& directory)
{
    std::erase_if(_directories, [&directory](const Directory& known) { return known.leaf == &directory; });
}

} // namespace FastTransport::FileSystem
