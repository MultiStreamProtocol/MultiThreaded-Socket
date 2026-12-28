#include <gtest/gtest.h>

#ifdef __linux__

#include <array>
#include <cerrno>
#include <cstddef>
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
#include <sys/types.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>

#include "CacheTreeJob.hpp"
#include "FileCache/FuseReadFileJob.hpp"
#include "FileCache/ReadReplyJob.hpp"
#include "FileSystem/ResponseReadFileInJob.hpp"
#include "FileTree.hpp"
#include "IClientTaskScheduler.hpp"
#include "Leaf.hpp"
#include "MessageReader.hpp"
#include "MessageWriter.hpp"
#include "Packet.hpp"
#include "PieceStatus.hpp"
#include "RemoteFileHandle.hpp"

// The client thinks the file is two blocks long, the server's copy has shrunk
// to one block. A read that starts in block 0 (cached) and runs into block 1
// waits for block 1, whose fetch the server answers with 0 bytes (EOF). The
// read must then return the bytes of block 0 up to EOF. The server used to
// turn EOF into EIO, which the client passed on to the waiting read, so the
// application got an I/O error. Reproduced with a minimal FUSE mount whose
// read handler runs the real client read path and answers block fetches the
// way the server does.

namespace {

using FastTransport::FileCache::FuseReadFileJob;
using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::Leaf;
using FastTransport::FileSystem::PieceStatus;
using FastTransport::FileSystem::RemoteFileId;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::Protocol::Packet;
using FastTransport::TaskQueue::CacheTreeJob;
using FastTransport::TaskQueue::ResponseReadFileInJob;

constexpr fuse_ino_t RootInode = FUSE_ROOT_ID;
constexpr fuse_ino_t FileInode = 2;
constexpr const char* FileName = "file";
constexpr const char* MountPoint = "/tmp/mnt_fuse_read_shrunk";
constexpr auto ClientFileSize = static_cast<off_t>(2 * Leaf::BlockSize); // what the client knows (stale)
constexpr auto ServerFileSize = static_cast<off_t>(Leaf::BlockSize); // the server's copy now
constexpr auto Handle = static_cast<RemoteFileId>(1);
constexpr size_t PacketPayload = 1300;
constexpr char FileByte = 'x';
// Upper bound on cache-tree jobs per FUSE read: the read path must settle in a
// few steps; a job left over after that is destroyed, which replies EIO.
constexpr int MaxCacheTreeJobs = 100;

// NOLINTBEGIN(cppcoreguidelines-rvalue-reference-param-not-moved)
class ClientScheduler : public FastTransport::TaskQueue::IClientTaskScheduler { // NOLINT(fuchsia-multiple-inheritance,misc-multiple-inheritance)
public:
    void Schedule(std::unique_ptr<FastTransport::TaskQueue::Job>&& /*job*/) override { }
    void Wait(std::stop_token /*stop*/) override { }
    void ScheduleMainJob(std::unique_ptr<FastTransport::TaskQueue::MainJob>&& /*job*/) override { }
    void ScheduleMainReadJob(std::unique_ptr<FastTransport::TaskQueue::MainReadJob>&& /*job*/) override { }
    void ScheduleWriteNetworkJob(std::unique_ptr<FastTransport::TaskQueue::WriteNetworkJob>&& /*job*/) override { }
    void ScheduleReadNetworkJob(std::unique_ptr<FastTransport::TaskQueue::ReadNetworkJob>&& /*job*/) override { }
    void ScheduleDiskJob(std::unique_ptr<FastTransport::TaskQueue::DiskJob>&& /*job*/) override { }
    void ScheduleCacheTreeJob(std::unique_ptr<CacheTreeJob>&& job) override { cacheTreeJobs.push_back(std::move(job)); }
    void ReturnFreeDiskPackets(IPacket::List&& /*packets*/) override { }
    void ReturnFreeRecvPackets(IPacket::List&& /*packets*/) override { }
    void ScheduleFuseNetworkJob(std::unique_ptr<FastTransport::TaskQueue::FuseNetworkJob>&& /*job*/) override { }
    void ScheduleResponseInFuseNetworkJob(std::unique_ptr<FastTransport::TaskQueue::ResponseInFuseNetworkJob>&& /*job*/) override { }
    void ScheduleFlushTimes() override { }
    void ScheduleReadReply(std::unique_ptr<FastTransport::FileCache::ReadReplyJob>&& job) override { job->Reply(); }

    void RunCacheTreeJobs(FileTree& tree)
    {
        const std::stop_source stopSource;
        for (int i = 0; i < MaxCacheTreeJobs && !cacheTreeJobs.empty(); i++) {
            auto job = std::move(cacheTreeJobs.front());
            cacheTreeJobs.erase(cacheTreeJobs.begin());
            job->ExecuteCachedTree(*this, stopSource.get_token(), tree);
        }
        cacheTreeJobs.clear();
    }

private:
    std::vector<std::unique_ptr<CacheTreeJob>> cacheTreeJobs;
};
// NOLINTEND(cppcoreguidelines-rvalue-reference-param-not-moved)

struct Context {
    FileTree tree { "/tmp/test", "/tmp/test/cache" };
    Leaf* leaf { nullptr };
    ClientScheduler scheduler;
} __attribute__((aligned(128)));

Context& GetContext(fuse_req_t request)
{
    return *static_cast<Context*>(fuse_req_userdata(request));
}

fuse_ino_t LeafInode(const Leaf& leaf)
{
    return static_cast<fuse_ino_t>(reinterpret_cast<std::uintptr_t>(&leaf)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
}

IPacket::List MakePackets(size_t count)
{
    IPacket::List packets;
    for (size_t i = 0; i < count; i++) {
        auto packet = std::make_unique<Packet>(1500);
        std::array<std::byte, PacketPayload> payload {};
        payload.fill(std::byte(FileByte));
        packet->SetPayload(payload);
        packets.push_back(std::move(packet));
    }
    return packets;
}

// The server's reply to a block fetch at `offset` past its EOF: success, no data.
void ReplyEof(Context& context, off_t offset)
{
    MessageWriter writer(MakePackets(2));
    writer << static_cast<fuse_req_t>(nullptr);
    writer << LeafInode(*context.leaf);
    writer << static_cast<size_t>(Leaf::BlockSize);
    writer << offset;
    writer << static_cast<off_t>(0);
    writer << Handle;
    writer << 0;
    writer << IPacket::List {};

    ResponseReadFileInJob job;
    job.InitReader(MessageReader(writer.GetWritedPackets()));
    const std::stop_source stopSource;
    job.ExecuteResponse(context.scheduler, stopSource.get_token(), context.tree);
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
        attr.st_size = ClientFileSize;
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
    context.scheduler.ScheduleCacheTreeJob(std::make_unique<FuseReadFileJob>(request, LeafInode(*context.leaf), size, offset, Handle));
    context.scheduler.RunCacheTreeJobs(context.tree);

    // Answer the block fetches the read issued, as the server would.
    for (auto block = static_cast<size_t>(ServerFileSize / Leaf::BlockSize); block * Leaf::BlockSize < static_cast<size_t>(ClientFileSize); block++) {
        if (context.leaf->Blocks().GetStatus(block) == PieceStatus::InFlight) {
            ReplyEof(context, static_cast<off_t>(block * Leaf::BlockSize));
        }
    }
    context.scheduler.RunCacheTreeJobs(context.tree);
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

TEST(FuseReadShrunkFileTest, ReadAcrossServerEofReturnsBytesBeforeIt)
{
    Unmount(MountPoint); // leftover from a crashed run
    std::filesystem::create_directories(MountPoint);

    Context context;
    context.leaf = &context.tree.GetRoot().AddChild(FileName, std::filesystem::file_type::regular, ClientFileSize);
    // Block 0 is cached in full.
    context.leaf->Blocks().AddData(0, static_cast<size_t>(Leaf::BlockSize), MakePackets((static_cast<size_t>(Leaf::BlockSize) + PacketPayload - 1) / PacketPayload));
    ASSERT_EQ(context.leaf->Blocks().GetStatus(0), PieceStatus::InCache);

    fuse_lowlevel_ops operations {};
    operations.lookup = Lookup;
    operations.getattr = GetAttr;
    operations.open = Open;
    operations.read = Read;

    std::string program = "FuseReadShrunkFileTest";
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
        constexpr off_t BeforeEof = 100;
        std::array<char, 4096> buffer {};
        errno = 0;
        const ssize_t got = pread(fileDescriptor, buffer.data(), buffer.size(), ServerFileSize - BeforeEof);
        EXPECT_EQ(got, BeforeEof) << std::strerror(errno); // NOLINT(concurrency-mt-unsafe)
        if (got == BeforeEof) {
            EXPECT_EQ(std::string(buffer.data(), BeforeEof), std::string(BeforeEof, FileByte));
        }
        close(fileDescriptor);
    }

    Unmount(MountPoint);
    loop.join();
    fuse_session_unmount(session); // frees the name of the mount point
    fuse_session_destroy(session);
}

#endif
