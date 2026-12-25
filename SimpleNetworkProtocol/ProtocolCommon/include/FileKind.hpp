#pragma once

#include <cstdint>
#include <filesystem>
#include <sys/stat.h>

namespace FastTransport::TaskQueue {

// The type of a file in messages and in the journal. Special files count as
// Regular: the kernel opens them without the client.
enum class FileKind : std::uint8_t {
    Regular = 0,
    Directory = 1,
    Symlink = 2,
};

inline FileKind ToFileKind(std::filesystem::file_type type) noexcept
{
    switch (type) {
    case std::filesystem::file_type::directory:
        return FileKind::Directory;
    case std::filesystem::file_type::symlink:
        return FileKind::Symlink;
    default:
        return FileKind::Regular;
    }
}

inline FileKind ToFileKind(mode_t mode) noexcept
{
    if (S_ISDIR(mode)) { // NOLINT(bugprone-signed-bitwise)
        return FileKind::Directory;
    }
    return S_ISLNK(mode) ? FileKind::Symlink : FileKind::Regular; // NOLINT(bugprone-signed-bitwise)
}

inline std::filesystem::file_type ToFileType(FileKind kind) noexcept
{
    switch (kind) {
    case FileKind::Directory:
        return std::filesystem::file_type::directory;
    case FileKind::Symlink:
        return std::filesystem::file_type::symlink;
    case FileKind::Regular:
        break;
    }
    return std::filesystem::file_type::regular;
}

} // namespace FastTransport::TaskQueue
