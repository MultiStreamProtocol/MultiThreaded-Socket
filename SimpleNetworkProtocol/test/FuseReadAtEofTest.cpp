#include <gtest/gtest.h>

#ifdef __linux__

#include <array>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <spawn.h>
#include <stop_token>
#include <string>
#include <sys/stat.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

#include "FileCache/FuseReadFileJob.hpp"
#include "FileTree.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "RemoteFileHandle.hpp"

// read() at or past EOF must return 0 bytes. FuseReadFileJob replied EIO when
// the offset was not below the size its Leaf knows. The kernel clips reads to
// its own idea of the size, so this hits whenever the two disagree, e.g. the
// file shrank on the server and the kernel's attributes are not refreshed yet:
// the reader got an I/O error instead of EOF. Reproduced with a minimal FUSE
// mount whose getattr reports a larger size than the Leaf, and whose read
// handler runs the real FuseReadFileJob.

namespace {

using FastTransport::FileCache::FuseReadFileJob;
using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::Leaf;
using FastTransport::Protocol::IPacket;
using FastTransport::TaskQueue::ITaskScheduler;

constexpr fuse_ino_t RootInode = FUSE_ROOT_ID;
constexpr fuse_ino_t FileInode = 2;
constexpr const char* FileName = "file";
constexpr const char* MountPoint = "/tmp/mnt_fuse_read_eof";
constexpr off_t KernelFileSize = 8192; // what getattr tells the kernel
constexpr uintmax_t LeafFileSize = 4096; // what the client cache knows (stale)

// NOLINTBEGIN(cppcoreguidelines-rvalue-reference-param-not-moved)
class StubScheduler : public ITaskScheduler {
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
};
// NOLINTEND(cppcoreguidelines-rvalue-reference-param-not-moved)

struct Context {
    FileTree tree { "/tmp/test", "/tmp/test/cache" };
    Leaf* leaf { nullptr };
    StubScheduler scheduler;
} __attribute__((aligned(128)));

Context& GetContext(fuse_req_t request)
{
    return *static_cast<Context*>(fuse_req_userdata(request));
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
        attr.st_size = KernelFileSize;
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
    entry.attr_timeout = 60;
    entry.entry_timeout = 60;
    FillAttr(FileInode, entry.attr);
    fuse_reply_entry(request, &entry);
}

void GetAttr(fuse_req_t request, fuse_ino_t inode, fuse_file_info* /*fileInfo*/)
{
    struct stat attr {};
    FillAttr(inode, attr);
    fuse_reply_attr(request, &attr, 60);
}

void Open(fuse_req_t request, fuse_ino_t /*inode*/, fuse_file_info* fileInfo) // NOLINT(misc-const-correctness): the type of a FUSE callback
{
    fuse_reply_open(request, fileInfo);
}

void Read(fuse_req_t request, fuse_ino_t /*inode*/, size_t size, off_t offset, fuse_file_info* /*fileInfo*/)
{
    auto& context = GetContext(request);
    const auto leafInode = static_cast<fuse_ino_t>(reinterpret_cast<std::uintptr_t>(context.leaf)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    FuseReadFileJob job(request, leafInode, size, offset, FastTransport::FileSystem::RemoteFileId::Invalid);
    const std::stop_source stopSource;
    job.ExecuteCachedTree(context.scheduler, stopSource.get_token(), context.tree);
}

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

} // namespace

TEST(FuseReadAtEofTest, ReadPastLeafSizeReturnsZeroBytes)
{
    Unmount(MountPoint); // leftover from a crashed run
    std::filesystem::create_directories(MountPoint);

    Context context;
    context.leaf = &context.tree.GetRoot().AddChild(FileName, std::filesystem::file_type::regular, LeafFileSize);

    fuse_lowlevel_ops operations {};
    operations.lookup = Lookup;
    operations.getattr = GetAttr;
    operations.open = Open;
    operations.read = Read;

    std::string program = "FuseReadAtEofTest";
    std::array<char*, 1> argv = { program.data() };
    fuse_args args = FUSE_ARGS_INIT(static_cast<int>(argv.size()), argv.data());
    fuse_session* session = fuse_session_new(&args, &operations, sizeof(operations), &context);
    fuse_opt_free_args(&args);
    ASSERT_NE(session, nullptr);
    ASSERT_EQ(fuse_session_mount(session, MountPoint), 0);
    std::jthread loop([session] { fuse_session_loop(session); });

    const std::string path = std::string(MountPoint) + "/" + FileName;
    const int fileDescriptor = open(path.c_str(), O_RDONLY | O_CLOEXEC); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg)
    EXPECT_GE(fileDescriptor, 0) << std::strerror(errno); // NOLINT(concurrency-mt-unsafe)
    if (fileDescriptor >= 0) {
        std::array<char, LeafFileSize> buffer {};
        errno = 0;
        const ssize_t got = pread(fileDescriptor, buffer.data(), buffer.size(), static_cast<off_t>(LeafFileSize));
        EXPECT_EQ(got, 0) << std::strerror(errno); // NOLINT(concurrency-mt-unsafe)
        close(fileDescriptor);
    }

    Unmount(MountPoint);
    loop.join();
    fuse_session_unmount(session); // frees the name of the mount point
    fuse_session_destroy(session);
}

#endif
