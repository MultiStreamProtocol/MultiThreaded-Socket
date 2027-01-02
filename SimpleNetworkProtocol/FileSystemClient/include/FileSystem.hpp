#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <stop_token>
#include <string>
#include <string_view>
#include <sys/types.h>
#include <thread>

#include "FuseNotifier.hpp"
#include "KernelReadAhead.hpp"

struct stat;

namespace FastTransport::FileSystem {
class FileSystem { // NOLINT(clang-analyzer-optin.performance.Padding): the operations stay together
public:
    // mountOptions: optional comma-separated FUSE mount options (as for
    // `-o`), e.g. "fsname=snp". See GetMountOptions for those that are added.
    explicit FileSystem(std::string_view mountpoint);
    FileSystem(std::string_view mountpoint, std::string_view mountOptions);
    FileSystem(const FileSystem&) = delete;
    FileSystem(FileSystem&&) = delete;
    FileSystem& operator=(const FileSystem&) = delete;
    FileSystem& operator=(FileSystem&&) = delete;
    ~FileSystem();
    // `options` and those that let other users in: the kernel turns everybody
    // else away otherwise. Only if root mounts, others need the consent of
    // /etc/fuse.conf and ask for it with allow_other. Then the kernel must check
    // the permissions, since neither the client nor the server does.
    [[nodiscard]] static std::string GetMountOptions(std::string_view options, bool isRoot);
    // Synchronously creates the FUSE session and mounts the filesystem.
    // After Init() returns, GetSession() yields a valid pointer. Idempotent.
    // Allows callers to wire the session into other subsystems before Start()
    // launches the event loop, avoiding races where requests arrive before
    // dependent globals are set.
    void Init();
    void Start(std::stop_token stop);
    [[nodiscard]] fuse_session* GetSession() const noexcept { return _session; }
    // Whether the kernel drops every page a direct write makes stale. The kernel
    // tells its version when it is mounted. Any thread.
    static std::atomic<bool> directWritesSafe; // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)

    // Kernel cache invalidations must go through this (never call
    // fuse_lowlevel_notify_* from a job queue — see FuseNotifier.hpp).
    // Valid after Init(); nullptr before.
    [[nodiscard]] FuseNotifier* GetNotifier() const noexcept { return _notifier.get(); }
    // Valid after Init(); nullptr before.
    [[nodiscard]] KernelReadAhead* GetKernelReadAhead() const noexcept { return _kernelReadAhead.get(); }
    // Stop the FUSE session loop and wait for the fuse thread to exit.
    // Must be called before destroying the scheduler that handles FUSE callbacks,
    // otherwise the fuse_session_loop thread races against the scheduler's destructor
    // (FUSE callbacks keep calling scheduler->Schedule() while queues are being torn down).
    void RequestStopAndWait();
    // Returns when the filesystem was unmounted or a signal ended the session.
    void WaitUntilUnmounted();

protected:
    // Set by the derived class. Left empty, the operation is not offered to the kernel (ENOSYS).
    // NOLINTBEGIN
    std::function<void(fuse_req_t, fuse_ino_t, fuse_file_info*)> _getattr;
    std::function<void(fuse_req_t, fuse_ino_t, const char*)> _lookup;
    std::function<void(fuse_req_t, fuse_ino_t, fuse_file_info*)> _open;
    std::function<void(fuse_req_t, fuse_ino_t, fuse_file_info*)> _opendir;
    std::function<void(fuse_req_t, fuse_ino_t, uint64_t)> _forget;
    std::function<void(fuse_req_t, size_t, fuse_forget_data*)> _forgetMulti;
    std::function<void(fuse_req_t, fuse_ino_t, fuse_file_info*)> _release;
    std::function<void(fuse_req_t, fuse_ino_t, fuse_file_info*)> _releaseDir;
    std::function<void(fuse_req_t, fuse_ino_t, size_t, off_t, fuse_file_info*)> _read;
    std::function<void(fuse_req_t, fuse_ino_t, size_t, off_t, fuse_file_info*)> _readDir;
    std::function<void(fuse_req_t, fuse_ino_t, size_t, off_t, fuse_file_info*)> _readDirPlus;
    std::function<void(fuse_req_t, fuse_ino_t, fuse_bufvec*, off_t, fuse_file_info*)> _writeBuf;
    std::function<void(fuse_req_t, fuse_ino_t, struct stat*, int, fuse_file_info*)> _setattr;
    std::function<void(fuse_req_t, fuse_ino_t, const char*, mode_t, dev_t)> _mknod;
    std::function<void(fuse_req_t, fuse_ino_t, const char*, mode_t)> _mkdir;
    std::function<void(fuse_req_t, const char*, fuse_ino_t, const char*)> _symlink;
    std::function<void(fuse_req_t, fuse_ino_t)> _readlink;
    std::function<void(fuse_req_t, fuse_ino_t, fuse_ino_t, const char*)> _link;
    std::function<void(fuse_req_t, fuse_ino_t, const char*)> _unlink;
    std::function<void(fuse_req_t, fuse_ino_t, const char*)> _rmdir;
    std::function<void(fuse_req_t, fuse_ino_t, const char*, fuse_ino_t, const char*, unsigned int)> _rename;
    std::function<void(fuse_req_t, fuse_ino_t, const char*, mode_t, fuse_file_info*)> _create;
    std::function<void(fuse_req_t, fuse_ino_t, fuse_file_info*)> _flush;
    std::function<void(fuse_req_t, fuse_ino_t, int, fuse_file_info*)> _fsync;
    std::function<void(fuse_req_t, fuse_ino_t, int, fuse_file_info*)> _fsyncDir;
    std::function<void(fuse_req_t, fuse_ino_t, const char*, const char*, size_t, int)> _setxattr;
    std::function<void(fuse_req_t, fuse_ino_t, const char*, size_t)> _getxattr;
    std::function<void(fuse_req_t, fuse_ino_t, size_t)> _listxattr;
    std::function<void(fuse_req_t, fuse_ino_t, const char*)> _removexattr;
    std::function<void(fuse_req_t, fuse_ino_t, off_t, fuse_file_info*, fuse_ino_t, off_t, fuse_file_info*, size_t, int)> _copyFileRange;
    // NOLINTEND

    // What this client asks the kernel for.
    static void FuseInit(void* userdata, struct fuse_conn_info* conn);

private:
    fuse_lowlevel_ops _fuseOperations {};
    std::string _mountpoint;
    std::string _mountOptions;
    fuse_session* _session = nullptr;
    std::unique_ptr<FuseNotifier> _notifier;
    std::unique_ptr<KernelReadAhead> _kernelReadAhead;
    std::jthread _fuseThread;
};

} // namespace FastTransport::FileSystem
