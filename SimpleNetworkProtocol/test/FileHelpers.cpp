#include "FileHelpers.hpp"
#include <gtest/gtest.h>

#ifdef __linux__

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <dirent.h>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <random>
#include <string>
#include <string_view>
#include <sys/stat.h>
#include <sys/types.h>
#include <thread>
#include <unistd.h>
#include <vector>

namespace FastTransport::Test {

using namespace std::chrono_literals;

void CreateTestFileAt(const std::filesystem::path& path, size_t size, char seed)
{
    std::filesystem::create_directories(path.parent_path());
    std::ofstream file(path, std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(file) << "Failed to create test file: " << path;
    constexpr size_t ChunkSize = 1024UL * 1024UL;
    std::vector<char> chunk(ChunkSize);
    for (size_t written = 0; written < size; written += ChunkSize) {
        const size_t toWrite = std::min(ChunkSize, size - written);
        for (size_t j = 0; j < toWrite; ++j) {
            chunk[j] = static_cast<char>((written + j + static_cast<size_t>(seed)) % 256);
        }
        file.write(chunk.data(), static_cast<std::streamsize>(toWrite));
    }
}

size_t CountDirEntries(const std::string& path)
{
    size_t count = 0;
    DIR* dir = opendir(path.c_str());
    if (dir == nullptr) {
        return 0;
    }
    while (struct dirent* entry = readdir(dir)) { // NOLINT(concurrency-mt-unsafe)
        // NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-array-to-pointer-decay,hicpp-no-array-decay)
        const std::string_view name(entry->d_name);
        if (name != "." && name != "..") {
            ++count;
        }
    }
    closedir(dir);
    return count;
}

bool ListsName(const std::string& directory, const std::string& name)
{
    std::error_code error;
    return std::ranges::any_of(std::filesystem::directory_iterator(directory, error), [&name](const auto& entry) { return entry.path().filename() == name; });
}

bool SyncFile(const std::filesystem::path& path)
{
    const int file = open(path.c_str(), O_RDONLY | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg)
    const bool synced = file >= 0 && fsync(file) == 0;
    if (file >= 0) {
        close(file);
    }
    return synced;
}

bool WaitOnServer(const std::filesystem::path& path, bool expected)
{
    for (int attempt = 0; attempt < 100; ++attempt) { // NOLINT(readability-magic-numbers)
        if (std::filesystem::exists(path) == expected) {
            return true;
        }
        std::this_thread::sleep_for(20ms);
    }
    return false;
}

std::string ReadWhole(const std::filesystem::path& path)
{
    std::ifstream stream(path, std::ios::binary);
    return { std::istreambuf_iterator<char>(stream), std::istreambuf_iterator<char>() };
}

bool SameContent(const std::string& actual, const std::string& expected, const char* what)
{
    if (actual == expected) {
        return true;
    }
    const auto [actualEnd, expectedEnd] = std::ranges::mismatch(actual, expected);
    std::cerr << "[test] " << what << " failed: size " << actual.size() << ", expected " << expected.size()
              << ", first difference at " << (actualEnd - actual.begin()) << "\n";
    return false;
}

bool WriteAll(int file, const std::string& data, off_t offset)
{
    return pwrite(file, data.data(), data.size(), offset) == static_cast<ssize_t>(data.size());
}

bool CreateWith(const std::filesystem::path& path, const std::string& data)
{
    constexpr mode_t FileMode = 0644;
    const int file = open(path.c_str(), O_CREAT | O_WRONLY | O_TRUNC | O_CLOEXEC, FileMode); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
    if (file < 0) {
        return false;
    }
    const bool written = WriteAll(file, data, 0);
    close(file);
    return written;
}

bool WaitForExists(const std::filesystem::path& path, bool expected)
{
    const auto deadline = std::chrono::steady_clock::now() + 3s;
    while (std::chrono::steady_clock::now() < deadline) {
        struct stat stbuf {};
        if ((stat(path.c_str(), &stbuf) == 0) == expected) {
            return true;
        }
        std::this_thread::sleep_for(50ms);
    }
    return false;
}

std::string Pattern(size_t size, unsigned seed)
{
    std::string text(size, '\0');
    for (size_t i = 0; i < size; ++i) {
        text[i] = static_cast<char>('a' + ((i + (i / 1000) + seed) % 26));
    }
    return text;
}

std::string Noise(size_t size, unsigned seed)
{
    std::minstd_rand random(seed); // NOLINT(cert-msc32-c,cert-msc51-cpp,bugprone-random-generator-seed): the same each time
    std::string text(size, '\0');
    std::ranges::generate(text, [&random] { return static_cast<char>(random() >> 8U); });
    return text;
}

int OpenNew(const std::filesystem::path& path)
{
    constexpr mode_t FileMode = 0644;
    return open(path.c_str(), O_CREAT | O_RDWR | O_TRUNC | O_CLOEXEC, FileMode); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg,bugprone-signed-bitwise)
}

struct stat StatusOf(const std::filesystem::path& path)
{
    struct stat status {};
    if (lstat(path.c_str(), &status) != 0) {
        status = {};
    }
    return status;
}

} // namespace FastTransport::Test

#endif // __linux__
