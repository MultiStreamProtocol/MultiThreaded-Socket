#pragma once

#include <atomic>
#include <cstddef>
#include <string_view>

#include "FileSystem.hpp"
#include "FuseNotifier.hpp"
#include "IPacket.hpp"
#include "ITaskScheduler.hpp"
#include "KernelReadAhead.hpp"
#include "SendPool.hpp"

namespace FastTransport::TaskQueue {

class RemoteFileSystem : public FileSystem::FileSystem {
public:
    explicit RemoteFileSystem(std::string_view mountPoint);
    // mountOptions: comma-separated FUSE mount options, see FileSystem.
    RemoteFileSystem(std::string_view mountPoint, std::string_view mountOptions);
    static ITaskScheduler* scheduler; // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)
    // Set to the mounted filesystem's notifier after Init(); jobs use it to
    // queue kernel cache invalidations (never notify from a job queue directly).
    static std::atomic<FastTransport::FileSystem::FuseNotifier*> notifier; // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)
    // The same for its KernelReadAhead.
    static std::atomic<FastTransport::FileSystem::KernelReadAhead*> kernelReadAhead; // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)

private:
    // See IClientTaskScheduler::ScheduleFlushTimes.
    static void FlushTimes();
    static void FuseGetattr(fuse_req_t req, fuse_ino_t inode, fuse_file_info* fileInfo);
    static void FuseLookup(fuse_req_t req, fuse_ino_t parentId, const char* name);
    static void FuseOpendir(fuse_req_t request, fuse_ino_t inode, fuse_file_info* fileInfo);
    static void FuseOpen(fuse_req_t request, fuse_ino_t inode, fuse_file_info* fileInfo);
    static void FuseForget(fuse_req_t request, fuse_ino_t inode, std::uint64_t nlookup);
    static void FuseForgetmulti(fuse_req_t request, size_t count, fuse_forget_data* forgets);
    static void FuseRelease(fuse_req_t request, fuse_ino_t inode, fuse_file_info* fileInfo);
    static void FuseReleaseDir(fuse_req_t request, fuse_ino_t inode, fuse_file_info* fileInfo);
    static void FuseRead(fuse_req_t request, fuse_ino_t inode, size_t size, off_t offset, fuse_file_info* fileInfo);
    static void FuseReadDir(fuse_req_t request, fuse_ino_t inode, size_t size, off_t offset, fuse_file_info* fileInfo);
    static void FuseReadDirPlus(fuse_req_t request, fuse_ino_t inode, size_t size, off_t offset, fuse_file_info* fileInfo);
    static void FuseSetattr(fuse_req_t request, fuse_ino_t inode, struct stat* attr, int toSet, fuse_file_info* fileInfo);
    static void FuseMknod(fuse_req_t request, fuse_ino_t parent, const char* name, mode_t mode, dev_t rdev);
    static void FuseMkdir(fuse_req_t request, fuse_ino_t parent, const char* name, mode_t mode);
    static void FuseSymlink(fuse_req_t request, const char* target, fuse_ino_t parent, const char* name);
    static void FuseReadlink(fuse_req_t request, fuse_ino_t inode);
    static void FuseLink(fuse_req_t request, fuse_ino_t inode, fuse_ino_t newParent, const char* newName);
    static void FuseUnlink(fuse_req_t request, fuse_ino_t parent, const char* name);
    static void FuseRmdir(fuse_req_t request, fuse_ino_t parent, const char* name);
    static void FuseRename(fuse_req_t request, fuse_ino_t parent, const char* name, fuse_ino_t newParent, const char* newName, unsigned int flags);
    static void FuseCreate(fuse_req_t request, fuse_ino_t parent, const char* name, mode_t mode, fuse_file_info* fileInfo);
    // Free ones for a write of `size` bytes, which may take a while. Empty if the request was
    // interrupted: it is answered then.
    static Protocol::IPacket::List TakePacketsForWrite(Protocol::SendPool& pool, fuse_req_t request, std::size_t size);
    static void FuseWriteBuf(fuse_req_t request, fuse_ino_t inode, fuse_bufvec* bufv, off_t offset, fuse_file_info* fileInfo);
    static void FuseFlush(fuse_req_t request, fuse_ino_t inode, fuse_file_info* fileInfo);
    static void FuseFsync(fuse_req_t request, fuse_ino_t inode, int dataOnly, fuse_file_info* fileInfo);
    static void FuseFsyncDir(fuse_req_t request, fuse_ino_t inode, int dataOnly, fuse_file_info* fileInfo);
    static void FuseSetxattr(fuse_req_t request, fuse_ino_t inode, const char* name, const char* value, size_t size, int flags);
    static void FuseGetxattr(fuse_req_t request, fuse_ino_t inode, const char* name, size_t size);
    static void FuseListxattr(fuse_req_t request, fuse_ino_t inode, size_t size);
    static void FuseRemovexattr(fuse_req_t request, fuse_ino_t inode, const char* name);
    static void ScheduleFsync(fuse_req_t request, fuse_ino_t inode, bool dataOnly, fuse_file_info* fileInfo);
    static void FuseCopyFileRange(fuse_req_t request, fuse_ino_t inodeIn, off_t offsetIn, fuse_file_info* fileInfoIn,
        fuse_ino_t inodeOut, off_t offsetOut, fuse_file_info* fileInfoOut, size_t length, int flags);
};

} // namespace FastTransport::TaskQueue
