#include <gtest/gtest.h>

#ifdef __linux__

#include <array>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <dirent.h>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <mutex>
#include <spawn.h>
#include <stop_token>
#include <string>
#include <sys/stat.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

#include "FileCache/ReadFileCacheJob.hpp"
#include "FileCache/ReadReplyJob.hpp"
#include "FileHandle.hpp"
#include "FileSystem/ResponseReleaseDirInJob.hpp"
#include "FileSystem/ResponseReleaseInJob.hpp"
#include "FileTree.hpp"
#include "IClientTaskScheduler.hpp"
#include "MessageReader.hpp"
#include "MessageWriter.hpp"
#include "NativeFile.hpp"
#include "Packet.hpp"

// The kernel sends RELEASE/RELEASEDIR asynchronously, after close() has
// already returned. Nothing keeps the mount busy at that point, so the mount
// can be unmounted while the request is still waiting for its network round
// trip. When the server's response finally arrives, fuse_reply_err() fails
// (the kernel aborted the connection on unmount) and the reply must not
// assert. This reproduces CI crashes in RemoteFileSystemTest teardown:
//   FuseRequestTracker: 1 unreplied request(s) at session exit: op=releasedir
//   ResponseReleaseDirInJob ... Assertion `result == 0' failed.
// The same holds for a READ of the kernel's own read-ahead: no process waits
// for it.

namespace {

using FastTransport::FileSystem::FileHandle;
using FastTransport::FileSystem::FileTree;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::Protocol::Packet;

constexpr fuse_ino_t RootInode = FUSE_ROOT_ID;
constexpr fuse_ino_t FileInode = 2;
constexpr const char* FileName = "file";
constexpr off_t FileSize = 4096;

// NOLINTBEGIN(cppcoreguidelines-rvalue-reference-param-not-moved)
class StubScheduler : public FastTransport::TaskQueue::IClientTaskScheduler { // NOLINT(fuchsia-multiple-inheritance,misc-multiple-inheritance)
public:
    void Schedule(std::unique_ptr<FastTransport::TaskQueue::Job>&& /*job*/) override { }
    void Wait(std::stop_token /*stop*/) override { }
    void ScheduleMainJob(std::unique_ptr<FastTransport::TaskQueue::MainJob>&& /*job*/) override { }
    void ScheduleMainReadJob(std::unique_ptr<FastTransport::TaskQueue::MainReadJob>&& /*job*/) override { }
    void ScheduleWriteNetworkJob(std::unique_ptr<FastTransport::TaskQueue::WriteNetworkJob>&& /*job*/) override { }
    void ScheduleReadNetworkJob(std::unique_ptr<FastTransport::TaskQueue::ReadNetworkJob>&& /*job*/) override { }
    void ScheduleDiskJob(std::unique_ptr<FastTransport::TaskQueue::DiskJob>&& /*job*/) override { }
    void ScheduleCacheTreeJob(std::unique_ptr<FastTransport::TaskQueue::CacheTreeJob>&& /*job*/) override { }
    void ReturnFreeDiskPackets(IPacket::List&& /*packets*/) override { }
    void ReturnFreeRecvPackets(IPacket::List&& /*packets*/) override { }
    void ScheduleFuseNetworkJob(std::unique_ptr<FastTransport::TaskQueue::FuseNetworkJob>&& /*job*/) override { }
    void ScheduleResponseInFuseNetworkJob(std::unique_ptr<FastTransport::TaskQueue::ResponseInFuseNetworkJob>&& /*job*/) override { }
    void ScheduleFlushTimes() override { }
    void ScheduleReadReply(std::unique_ptr<FastTransport::FileCache::ReadReplyJob>&& job) override { job->Reply(); }
};
// NOLINTEND(cppcoreguidelines-rvalue-reference-param-not-moved)

// Release requests the daemon has received but not replied to yet — the
// state a client is in while the release round-trips to the server.
struct HeldReleases {
    std::mutex mutex;
    std::condition_variable changed;
    fuse_req_t dir { nullptr };
    fuse_req_t file { nullptr };
    fuse_req_t read { nullptr };
} __attribute__((aligned(128)));

HeldReleases& Held(fuse_req_t request)
{
    return *static_cast<HeldReleases*>(fuse_req_userdata(request));
}

void FillAttr(fuse_ino_t inode, struct stat& attr)
{
    attr = {};
    attr.st_ino = inode;
    if (inode == RootInode) {
        attr.st_mode = S_IFDIR | 0755; // NOLINT(bugprone-signed-bitwise)
        attr.st_nlink = 2;
    } else {
        attr.st_mode = S_IFREG | 0444; // NOLINT(bugprone-signed-bitwise)
        attr.st_nlink = 1;
        attr.st_size = FileSize;
    }
}

void Lookup(fuse_req_t request, fuse_ino_t parent, const char* name)
{
    if (parent != RootInode || std::strcmp(name, FileName) != 0) {
        fuse_reply_err(request, ENOENT);
        return;
    }
    fuse_entry_param entry {};
    entry.ino = FileInode;
    FillAttr(FileInode, entry.attr);
    fuse_reply_entry(request, &entry);
}

void GetAttr(fuse_req_t request, fuse_ino_t inode, fuse_file_info* /*fileInfo*/)
{
    if (inode != RootInode && inode != FileInode) {
        fuse_reply_err(request, ENOENT);
        return;
    }
    struct stat attr {};
    FillAttr(inode, attr);
    fuse_reply_attr(request, &attr, 0);
}

void Open(fuse_req_t request, fuse_ino_t /*inode*/, fuse_file_info* fileInfo) // NOLINT(misc-const-correctness): the type of a FUSE callback
{
    fuse_reply_open(request, fileInfo);
}

void Read(fuse_req_t request, fuse_ino_t /*inode*/, size_t /*size*/, off_t /*offset*/, fuse_file_info* /*fileInfo*/)
{
    auto& held = Held(request);
    const std::scoped_lock lock(held.mutex);
    held.read = request;
    held.changed.notify_all();
}

void Release(fuse_req_t request, fuse_ino_t /*inode*/, fuse_file_info* /*fileInfo*/)
{
    auto& held = Held(request);
    const std::scoped_lock lock(held.mutex);
    held.file = request;
    held.changed.notify_all();
}

void ReleaseDir(fuse_req_t request, fuse_ino_t /*inode*/, fuse_file_info* /*fileInfo*/)
{
    auto& held = Held(request);
    const std::scoped_lock lock(held.mutex);
    held.dir = request;
    held.changed.notify_all();
}

// fusermount3 -u from a child process, the same way the integration tests
// unmount. Called on the thread that mounted, after mounting, so reading the
// environment does not race with libfuse's setenv("_FUSE_COMMFD").
void Unmount(const char* mountPoint)
{
    std::string prog = "fusermount3";
    std::string flag = "-u";
    std::string path = mountPoint;
    std::array<char*, 4> args = { prog.data(), flag.data(), path.data(), nullptr };
    pid_t pid = 0;
    if (posix_spawnp(&pid, args[0], nullptr, nullptr, args.data(), environ) != 0) { // NOLINT(misc-include-cleaner)
        return;
    }
    waitpid(pid, nullptr, 0);
}

MessageReader EncodeReleaseResponse(std::uint64_t requestId, FileHandle* handle)
{
    IPacket::List packets;
    for (int i = 0; i < 4; i++) {
        packets.push_back(std::make_unique<Packet>(1500));
    }
    MessageWriter writer(std::move(packets));
    writer << requestId;
    writer << 0; // error
    writer << handle;
    return MessageReader(writer.GetWritedPackets());
}

// Mounts a minimal FUSE filesystem whose release/releasedir handlers hold
// the request instead of replying.
class HeldReleaseMount {
public:
    explicit HeldReleaseMount(const char* mountPoint)
        : _mountPoint(mountPoint)
    {
        Unmount(mountPoint); // leftover from a crashed run
        std::filesystem::create_directories(mountPoint);

        _operations.lookup = Lookup;
        _operations.getattr = GetAttr;
        _operations.open = Open;
        _operations.read = Read;
        _operations.release = Release;
        _operations.opendir = Open;
        _operations.releasedir = ReleaseDir;

        std::string program = "FuseReplyAfterUnmountTest";
        std::array<char*, 1> argv = { program.data() };
        fuse_args args = FUSE_ARGS_INIT(static_cast<int>(argv.size()), argv.data());
        _session = fuse_session_new(&args, &_operations, sizeof(_operations), &_held);
        fuse_opt_free_args(&args);
        if (_session == nullptr || fuse_session_mount(_session, mountPoint) != 0) {
            throw std::runtime_error("HeldReleaseMount: failed to mount");
        }
        _loop = std::jthread([session = _session] { fuse_session_loop(session); });
    }

    HeldReleaseMount(const HeldReleaseMount&) = delete;
    HeldReleaseMount(HeldReleaseMount&&) = delete;
    HeldReleaseMount& operator=(const HeldReleaseMount&) = delete;
    HeldReleaseMount& operator=(HeldReleaseMount&&) = delete;

    ~HeldReleaseMount()
    {
        if (_loop.joinable()) {
            UnmountAndStopLoop();
        }
        fuse_session_unmount(_session); // frees the name of the mount point
        fuse_session_destroy(_session);
    }

    // Waits until the kernel has delivered a release (or releasedir) request.
    fuse_req_t WaitHeld(fuse_req_t HeldReleases::* slot)
    {
        std::unique_lock lock(_held.mutex);
        _held.changed.wait_for(lock, std::chrono::seconds(10), [this, slot] { return _held.*slot != nullptr; });
        return _held.*slot;
    }

    // Unmounts the way the test teardown does; the loop sees ENODEV and returns.
    void UnmountAndStopLoop()
    {
        Unmount(_mountPoint.c_str());
        _loop.join();
    }

private:
    HeldReleases _held;
    fuse_session* _session { nullptr };
    std::jthread _loop;
    std::string _mountPoint;
    fuse_lowlevel_ops _operations {};
};

template <class Job>
void ReplyFromNetwork(fuse_req_t request)
{
    FileTree tree("/tmp/test", "/tmp/test/cache");
    StubScheduler scheduler;
    constexpr std::uint64_t RequestId = 1;
    scheduler.GetPendingRequests().Add(RequestId, request);
    const std::stop_source stopSource;
    Job job;
    job.InitReader(EncodeReleaseResponse(RequestId, tree.GetClientSession().NewFileHandle(FastTransport::FileSystem::RemoteFileId::Invalid, 0)));
    job.ExecuteResponse(scheduler, stopSource.get_token(), tree);
}

} // namespace

TEST(FuseReplyAfterUnmountTest, ReleaseDirResponseAfterUnmount)
{
    constexpr const char* MountPoint = "/tmp/mnt_reply_after_unmount_dir";
    HeldReleaseMount mount(MountPoint);

    DIR* dir = opendir(MountPoint);
    ASSERT_NE(dir, nullptr) << std::strerror(errno); // NOLINT(concurrency-mt-unsafe)
    closedir(dir);

    fuse_req_t request = mount.WaitHeld(&HeldReleases::dir);
    ASSERT_NE(request, nullptr) << "kernel never sent RELEASEDIR";

    // Nothing holds the mount any more, so unmount succeeds while the
    // releasedir is still "on the network".
    mount.UnmountAndStopLoop();

    // The server's response arrives after the session is gone. Must not abort.
    ReplyFromNetwork<FastTransport::TaskQueue::ResponseReleaseDirInJob>(request);
}

TEST(FuseReplyAfterUnmountTest, ReleaseResponseAfterUnmount)
{
    constexpr const char* MountPoint = "/tmp/mnt_reply_after_unmount_file";
    HeldReleaseMount mount(MountPoint);

    const std::string path = std::string(MountPoint) + "/" + FileName;
    const int fileDescriptor = open(path.c_str(), O_RDONLY | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg)
    ASSERT_GE(fileDescriptor, 0) << std::strerror(errno); // NOLINT(concurrency-mt-unsafe)
    close(fileDescriptor);

    fuse_req_t request = mount.WaitHeld(&HeldReleases::file);
    ASSERT_NE(request, nullptr) << "kernel never sent RELEASE";

    mount.UnmountAndStopLoop();

    ReplyFromNetwork<FastTransport::TaskQueue::ResponseReleaseInJob>(request);
}

TEST(FuseReplyAfterUnmountTest, ReadReplyAfterUnmount)
{
    constexpr const char* MountPoint = "/tmp/mnt_reply_after_unmount_read";
    constexpr const char* CacheFile = "/tmp/reply_after_unmount_cache";
    std::ofstream(CacheFile) << std::string(FileSize, 'x');
    HeldReleaseMount mount(MountPoint);

    const std::string path = std::string(MountPoint) + "/" + FileName;
    const int fileDescriptor = open(path.c_str(), O_RDONLY | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg)
    ASSERT_GE(fileDescriptor, 0) << std::strerror(errno); // NOLINT(concurrency-mt-unsafe)
    ASSERT_EQ(posix_fadvise(fileDescriptor, 0, FileSize, POSIX_FADV_WILLNEED), 0);
    close(fileDescriptor);

    fuse_req_t request = mount.WaitHeld(&HeldReleases::read);
    ASSERT_NE(request, nullptr) << "kernel never sent READ";

    mount.UnmountAndStopLoop();

    const auto file = std::make_shared<FastTransport::FileSystem::NativeFile>(CacheFile);
    file->Open();
    ASSERT_TRUE(file->IsOpened());
    StubScheduler scheduler;
    FastTransport::FileCache::ReadFileCacheJob(request, file, FileSize, 0, nullptr).ExecuteDisk(scheduler, {});
    std::filesystem::remove(CacheFile);
}

#endif // __linux__
