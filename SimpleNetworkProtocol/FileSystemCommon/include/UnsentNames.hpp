#pragma once

#include <cstddef>
#include <deque>
#include <optional>
#include <string>
#include <vector>

namespace FastTransport::FileSystem {

class Leaf;

// Server, main queue: the names in large directories the client got only the first parts of
// (ResponseDirectoryJob), so that a directory is read once and not for each part. They may be
// old: the client is told of every change since they were read.
class UnsentNames {
public:
    static constexpr std::size_t MaxDirectories = 8;

    struct Name {
        std::string name;
        // Not certain: some file systems do not tell the type.
        bool mayBeDirectory = false;
    } __attribute__((aligned(64)));
    using Names = std::vector<Name>;

    // Those after `after`. Of the directory used longest ago they are forgotten.
    void Keep(const Leaf& directory, std::string after, Names names);
    // Nothing if they are not kept: then the directory is read again.
    [[nodiscard]] std::optional<Names> Take(const Leaf& directory, const std::string& after);
    // The same, wherever the client is.
    struct Rest {
        std::string after;
        Names names;
    } __attribute__((aligned(64)));
    [[nodiscard]] std::optional<Rest> TakeRest(const Leaf& directory);
    void Forget(const Leaf& directory);
    void Clear() noexcept { _directories.clear(); }

private:
    struct Directory {
        const Leaf* leaf;
        std::string after;
        Names names;
    } __attribute__((aligned(64)));
    std::deque<Directory> _directories;
};

} // namespace FastTransport::FileSystem
