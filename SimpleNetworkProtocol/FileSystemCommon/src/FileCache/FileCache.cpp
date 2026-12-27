#include "FileCache.hpp"

#include <algorithm>
#include <filesystem>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#include "NativeFile.hpp"

namespace FastTransport::FileSystem::FileCache {
std::shared_ptr<NativeFile> FileCache::GetFile(const std::filesystem::path& path)
{
    const std::scoped_lock lock(_mutex);
    const auto openedFile = _openedFiles.find(path);
    if (openedFile != _openedFiles.end()) {
        _lruList.splice(_lruList.begin(), _lruList, openedFile->second.second);
        return openedFile->second.first;
    }

    if (_openedFiles.size() >= MaxFiles) {
        CleanupOldFiles();
    }

    auto file = std::make_shared<NativeFile>(path);
    file->Create();
    if (!file->IsOpened()) {
        // Not cached, so a later call tries again (e.g. once space is freed).
        return nullptr;
    }
    _lruList.push_front(path);
    _openedFiles[path] = { file, _lruList.begin() };
    return file;
}

void FileCache::CleanupOldFiles()
{
    for (int i = 0; i < CleanupFiles && !_lruList.empty(); ++i) {
        const auto last = _lruList.back();
        _openedFiles.erase(last);
        _lruList.pop_back();
    }
}

void FileCache::Remove(const std::filesystem::path& path)
{
    const std::scoped_lock lock(_mutex);
    if (const auto openedFile = _openedFiles.find(path); openedFile != _openedFiles.end()) {
        _lruList.erase(openedFile->second.second);
        _openedFiles.erase(openedFile);
    }
}

void FileCache::RemoveLeftovers(const std::filesystem::path& folder, const std::set<std::filesystem::path>& needed)
{
    // The names CacheFile::MakeName gives.
    constexpr std::string_view Prefix = "leaf-";
    std::error_code errCode;
    std::vector<std::filesystem::path> leftovers;
    for (const auto& entry : std::filesystem::directory_iterator(folder, errCode)) {
        const std::string name = entry.path().filename();
        const bool isCacheFile = name.size() > Prefix.size() && name.starts_with(Prefix)
            && std::ranges::all_of(name.substr(Prefix.size()), [](char symbol) { return symbol >= '0' && symbol <= '9'; });
        if (isCacheFile && !needed.contains(entry.path().filename()) && entry.symlink_status(errCode).type() == std::filesystem::file_type::regular) {
            leftovers.push_back(entry.path());
        }
    }
    for (const auto& path : leftovers) {
        std::filesystem::remove(path, errCode);
    }
}

} // namespace FastTransport::FileSystem::FileCache
