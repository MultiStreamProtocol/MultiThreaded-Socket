#pragma once

#include <atomic>
#include <filesystem>

namespace FastTransport::FileSystem::FileCache {

// The name of a cache file on the disk. BlockCache holds it, and so does each change in
// the journal whose data is there (ChangeJournal): the file is deleted with the last
// of them. Any thread.
class CacheFile {
public:
    explicit CacheFile(std::filesystem::path path);
    CacheFile(const CacheFile&) = delete;
    CacheFile(CacheFile&&) = delete;
    CacheFile& operator=(const CacheFile&) = delete;
    CacheFile& operator=(CacheFile&&) = delete;
    ~CacheFile();

    [[nodiscard]] const std::filesystem::path& GetPath() const noexcept { return _path; }
    // The next client needs it.
    void Keep() const noexcept { _isKept = true; }

    // A name no other cache file has, those an earlier client left included.
    [[nodiscard]] static std::filesystem::path MakeName();

private:
    std::filesystem::path _path;
    mutable std::atomic<bool> _isKept { false };
} __attribute__((aligned(64)));

} // namespace FastTransport::FileSystem::FileCache
