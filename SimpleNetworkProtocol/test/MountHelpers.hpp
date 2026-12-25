#pragma once

#ifdef __linux__

#include <atomic>
#include <cerrno>
#include <cstdint>
#include <functional>
#include <stop_token>

#include "FileTree.hpp"

namespace FastTransport::Test {

void UnmountAt(const char* mountPoint);

void LazyUnmountAt(const char* mountPoint);

// `fusermount3 -uz` only detaches the mount point (`umount2(MNT_DETACH)`); it
// returns ENODEV to *new* syscalls but leaves any thread already blocked inside
// an in-flight FUSE request waiting forever for a reply that no longer comes
// (the daemon side has been torn down). Writing 1 to a connection's `abort`
// file fails all queued and in-flight requests with ECONNABORTED, unblocking
// any process stuck in pread/write/etc. Used in test stuck-recovery paths.
void AbortAllFuseConnections();

void PrepareTestDirectories(const char* mountPoint, const char* cacheDir);

void RunServer(std::stop_token stop, uint16_t port, const char* root, const char* cacheDir);

void RunServerWithInotify(std::stop_token stop, uint16_t port, const char* root, const char* cacheDir);

// Helper: sets up client (connect, FUSE start, session), runs body(stop), then tears down.
// body should signal stopSource when done.
void RunClientWithNotify(std::stop_token stop, uint16_t port, const char* mountPoint, const char* cacheDir,
    const char* serverRoot, const std::stop_source& stopSource, std::atomic<bool>& result, const std::function<bool(std::stop_token, FileSystem::FileTree&, const char*)>& body);

} // namespace FastTransport::Test

#endif // __linux__
