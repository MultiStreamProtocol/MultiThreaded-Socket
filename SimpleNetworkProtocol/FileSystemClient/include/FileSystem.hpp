#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <stop_token>
#include <thread>

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <fuse3/fuse_lowlevel.h>

#include "File.hpp"
#include "FileTree.hpp"
#include "FuseNotifier.hpp"

struct stat;

namespace FastTransport::FileSystem {
class FileSystem { // NOLINT(clang-analyzer-optin.performance.Padding): the operations stay together
    using FilePtr = std::unique_ptr<File>;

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
    // Kernel cache invalidations must go through this (never call
    // fuse_lowlevel_notify_* from a job queue — see FuseNotifier.hpp).
    // Whether the kernel drops every page a direct write makes stale. The kernel
    // tells its version when it is mounted. Any thread.
    static std::atomic<bool> directWritesSafe; // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)

    // Valid after Init(); nullptr before.
    [[nodiscard]] FuseNotifier* GetNotifier() const noexcept { return _notifier.get(); }
    // Stop the FUSE session loop and wait for the fuse thread to exit.
    // Must be called before destroying the scheduler that handles FUSE callbacks,
    // otherwise the fuse_session_loop thread races against the scheduler's destructor
    // (FUSE callbacks keep calling scheduler->Schedule() while queues are being torn down).
    void RequestStopAndWait();
    // Returns when the filesystem was unmounted or a signal ended the session.
    void WaitUntilUnmounted();

protected:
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
    std::function<void(fuse_req_t, fuse_ino_t, fuse_bufvec*, off_t, fuse_file_info*)> _writeBuf = &FileSystem::FuseWriteBuf;
    // Optional: left empty, the operation is not offered to the kernel (ENOSYS).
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
    std::function<void(fuse_req_t, fuse_ino_t, off_t, fuse_file_info*, fuse_ino_t, off_t, fuse_file_info*, size_t, int)> _copyFileRange = &FileSystem::FuseCopyFileRange;
    // NOLINTEND

private:
    struct dirbuf {
        char* p;
        size_t size;
    } __attribute__((aligned(16)));

    static void FuseInit(void* userdata, struct fuse_conn_info* conn);
    static void BufferAddFile(fuse_req_t req, struct dirbuf* buffer, const char* name, fuse_ino_t ino);
    static int ReplyBufferLimited(fuse_req_t req, const char* buffer, size_t bufferSize, off_t off, size_t maxSize);
    static void Stat(fuse_ino_t ino, struct stat* stbuf, const Leaf& file);

    static void FuseLookup(fuse_req_t req, fuse_ino_t parentId, const char* name);
    static void FuseForget(fuse_req_t req, fuse_ino_t inode, uint64_t nlookup);
    static void FuseGetattr(fuse_req_t req, fuse_ino_t inode, fuse_file_info* fileInfo);
    static void FuseReaddir(fuse_req_t req, fuse_ino_t inode, size_t size, off_t off, struct fuse_file_info* fileInfo);
    static void FuseOpen(fuse_req_t req, fuse_ino_t inode, fuse_file_info* fileInfo);
    static void FuseRead(fuse_req_t req, fuse_ino_t inode, size_t size, off_t off, struct fuse_file_info* fileInfo);
    static void FuseWriteBuf(fuse_req_t req, fuse_ino_t ino, struct fuse_bufvec* bufv, off_t off, struct fuse_file_info* fileInfo);
    static void FuseOpendir(fuse_req_t req, fuse_ino_t inode, fuse_file_info* fileInfo);
    static void FuseForgetmulti(fuse_req_t req, size_t count, fuse_forget_data* forgets);
    static void FuseRelease(fuse_req_t req, fuse_ino_t inode, struct fuse_file_info* fileInfo);
    static void FuseReleasedir(fuse_req_t req, fuse_ino_t inode, struct fuse_file_info* fileInfo);
    static void FuseCopyFileRange(fuse_req_t req, fuse_ino_t ino_in,
        off_t off_in, struct fuse_file_info* fi_in,
        fuse_ino_t ino_out, off_t off_out,
        struct fuse_file_info* fi_out, size_t len,
        int flags);

    fuse_lowlevel_ops _fuseOperations;
    FileTree _tree;
    std::string _mountpoint;
    std::string _mountOptions;
    fuse_session* _session = nullptr;
    std::unique_ptr<FuseNotifier> _notifier;
    std::jthread _fuseThread;
};

} // namespace FastTransport::FileSystem
