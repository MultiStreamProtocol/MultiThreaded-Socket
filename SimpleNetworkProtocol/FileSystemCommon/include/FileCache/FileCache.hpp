#pragma once

#include <filesystem>
#include <list>
#include <memory>
#include <mutex>
#include <unordered_map>

namespace FastTransport::FileSystem {

class NativeFile;
} // namespace FastTransport::FileSystem

namespace FastTransport::FileSystem::FileCache {

// The open cache files. Any thread.
class FileCache {
    static constexpr int MaxFiles = 100;
    static constexpr int CleanupFiles = 50;

public:
    // The cache file at `path`, created if missing. nullptr if it cannot be
    // opened (errno set); such a failure is not cached.
    std::shared_ptr<NativeFile> GetFile(const std::filesystem::path& path);
    // Closes the file, if it is open. Its other holders keep it.
    void Remove(const std::filesystem::path& path);
    // Deletes the cache files a client that did not end properly left in
    // `folder`: nobody knows what is in them.
    static void RemoveLeftovers(const std::filesystem::path& folder);

private:
    void CleanupOldFiles();

    std::mutex _mutex;

    std::unordered_map<std::filesystem::path, std::pair<std::shared_ptr<NativeFile>, std::list<std::filesystem::path>::iterator>> _openedFiles;
    std::list<std::filesystem::path> _lruList;
};

} // namespace FastTransport::FileSystem::FileCache
