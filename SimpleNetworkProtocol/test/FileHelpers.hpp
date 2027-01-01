#pragma once

#ifdef __linux__

#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstring>
#include <filesystem>
#include <future>
#include <iostream>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <thread>

namespace FastTransport::Test {

// Block size must match Leaf::BlockSize
inline constexpr size_t FuseBlockSize = 128UL * 1024;

void CreateTestFileAt(const std::filesystem::path& path, size_t size, char seed);

size_t CountDirEntries(const std::string& path);

// Here for clang-tidy: it must see that a failed check returns false.
inline bool Check(bool condition, const char* what)
{
    if (!condition) {
        std::cerr << "[test] " << what << " failed: " << std::strerror(errno) << "\n"; // NOLINT(concurrency-mt-unsafe)
    }
    return condition;
}

bool ListsName(const std::string& directory, const std::string& name);

// fsync through any handle waits for the writes of all, and for every change
// before it: the server does them in order.
bool SyncFile(const std::filesystem::path& path);

// Changes the client sends without waiting (unlink) reach the server soon
// after the call returns.
bool WaitOnServer(const std::filesystem::path& path, bool expected);

std::string ReadWhole(const std::filesystem::path& path);

// Compares file contents; on a mismatch tells the sizes and the first
// differing offset.
bool SameContent(const std::string& actual, const std::string& expected, const char* what);

bool WriteAll(int file, const std::string& data, off_t offset);

bool CreateWith(const std::filesystem::path& path, const std::string& data);

// Waits until `exists(path)` matches `expected` through the mount.
template <class Condition>
bool WaitFor(const Condition& condition)
{
    for (int i = 0; i < 500 && !condition(); ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    return condition();
}

bool WaitForExists(const std::filesystem::path& path, bool expected);

std::string Pattern(size_t size, unsigned seed);
// Compression does not make it smaller: for tests in which a slow link has to hold it back.
std::string Noise(size_t size, unsigned seed);

int OpenNew(const std::filesystem::path& path);

template <class Future>
bool Finishes(Future& future, std::chrono::milliseconds limit)
{
    return future.wait_for(limit) == std::future_status::ready;
}

struct stat StatusOf(const std::filesystem::path& path);

} // namespace FastTransport::Test

#endif // __linux__
