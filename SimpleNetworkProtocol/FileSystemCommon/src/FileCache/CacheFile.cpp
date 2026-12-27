#include "CacheFile.hpp"

#include <atomic>
#include <cstdint>
#include <filesystem>
#include <random>
#include <string>
#include <system_error>
#include <utility>

namespace FastTransport::FileSystem::FileCache {

CacheFile::CacheFile(std::filesystem::path path)
    : _path(std::move(path))
{
}

CacheFile::~CacheFile()
{
    if (!_isKept) {
        std::error_code ignored;
        std::filesystem::remove(_path, ignored);
    }
}

std::filesystem::path CacheFile::MakeName()
{
    // A random start: files of an earlier client may still be there.
    static std::atomic<std::uint64_t> next = [] {
        std::random_device random;
        return static_cast<std::uint64_t>(random()) << 31U;
    }();
    return "leaf-" + std::to_string(next++);
}

} // namespace FastTransport::FileSystem::FileCache
