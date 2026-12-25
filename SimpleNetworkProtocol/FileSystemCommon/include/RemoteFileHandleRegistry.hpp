#pragma once

#include <cstdint>
#include <memory>
#include <mutex>
#include <random>
#include <unordered_map>

#include "RemoteFileHandle.hpp"

namespace FastTransport::FileSystem {

// Server-side ownership registry for RemoteFileHandle.
//
// The wire protocol identifies an open file/dir by a RemoteFileId the server
// issued in ResponseOpenJob/ResponseOpenDirJob and the client echoes back.
// Two hazards drive the design:
//
// 1. Read jobs hop to the disk thread while Release jobs run on the main
//    queue. If a Release happens before a queued Read reaches the disk
//    thread, the Read must not touch freed memory. The registry keeps a
//    shared_ptr per live handle; Read jobs Acquire a copy, Release jobs Take
//    the registry's owning copy, so the handle survives until the Read ends.
//
// 2. A stale ID must never resolve to a *different* handle. IDs therefore
//    come from a monotonically increasing 64-bit counter and are never
//    reused (an earlier version keyed by the raw pointer, and the allocator
//    could hand a released handle's address to the next Open, so a late Read
//    for file A would silently read file B).
//
// Owned per-instance by ServerFiles — no global state, so multiple servers in
// the same process (e.g. tests) keep their handle namespaces isolated.
// Unused on the client side (RemoteFileHandle is server-only state).
class RemoteFileHandleRegistry {
public:
    RemoteFileHandleRegistry() = default;
    RemoteFileHandleRegistry(const RemoteFileHandleRegistry&) = delete;
    RemoteFileHandleRegistry(RemoteFileHandleRegistry&&) = delete;
    RemoteFileHandleRegistry& operator=(const RemoteFileHandleRegistry&) = delete;
    RemoteFileHandleRegistry& operator=(RemoteFileHandleRegistry&&) = delete;
    ~RemoteFileHandleRegistry() = default;

    // Inserts a new handle and returns a fresh, never-reused wire ID.
    RemoteFileId Register(std::shared_ptr<RemoteFileHandle> handle);

    // The same under the ID the client chose, so it need not wait for one.
    // Returns false, and keeps nothing, if the ID is not one a client may issue
    // or is in use.
    [[nodiscard]] bool RegisterAs(RemoteFileId handleId, std::shared_ptr<RemoteFileHandle> handle);

    // Returns the shared_ptr for `handleId` if still registered, or nullptr if it
    // was never issued or has already been Take-n by a Release. Call this on
    // the worker thread that is about to dereference the handle.
    std::shared_ptr<RemoteFileHandle> Acquire(RemoteFileId handleId);

    // Removes `handleId` from the registry and returns the registry's owning
    // shared_ptr (which may still be aliased by an in-flight Acquire'd
    // copy), or nullptr if `handleId` is unknown (duplicate/stale Release).
    std::shared_ptr<RemoteFileHandle> Take(RemoteFileId handleId);

    // The client had this handle before the server was started anew.
    void Reclaim(RemoteFileId handleId, std::shared_ptr<RemoteFileHandle> handle);
    // Another client begins.
    void Clear();

private:
    std::mutex _mutex;
    // Runs of the server count from different numbers: a client may still hold
    // IDs of an earlier one (Reclaim). Below ClientFileIdBit.
    static constexpr std::uint64_t Epochs = 1ULL << 31U;
    std::uint64_t _nextId { ((std::random_device {}() % Epochs) << 32U) + 1 };
    std::unordered_map<RemoteFileId, std::shared_ptr<RemoteFileHandle>> _handles;
};

} // namespace FastTransport::FileSystem
