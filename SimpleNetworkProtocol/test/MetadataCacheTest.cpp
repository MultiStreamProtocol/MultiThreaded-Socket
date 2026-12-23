#include <gtest/gtest.h>

#ifdef __linux__

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <initializer_list>
#include <linux/fuse.h>
#include <map>
#include <memory>
#include <span>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>
#include <utility>
#include <vector>

#include "CacheTreeJob.hpp"
#include "FileCache/FuseReadFileJob.hpp"
#include "FileHandle.hpp"
#include "FileSystem/FlushTimesJob.hpp"
#include "FileSystem/NotifyInvalAllJob.hpp"
#include "FileSystem/RequestCreateJob.hpp"
#include "FileSystem/RequestFlushJob.hpp"
#include "FileSystem/RequestForgetMultiJob.hpp"
#include "FileSystem/RequestFsyncJob.hpp"
#include "FileSystem/RequestGetAttrJob.hpp"
#include "FileSystem/RequestLookupJob.hpp"
#include "FileSystem/RequestReadDirPlusJob.hpp"
#include "FileSystem/RequestSetAttrJob.hpp"
#include "FileSystem/RequestWriteJob.hpp"
#include "FileSystem/ResponseFsyncInJob.hpp"
#include "FileSystem/ResponseGetAttrInJob.hpp"
#include "FileSystem/ResponseLookupInJob.hpp"
#include "FileSystem/ResponseReadDirPlusInJob.hpp"
#include "FileSystem/ResponseReadFileInJob.hpp"
#include "FileSystem/ResponseWriteInJob.hpp"
#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "HeaderTypes.hpp"
#include "IClientTaskScheduler.hpp"
#include "IPendingJob.hpp"
#include "Leaf.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "PieceStatus.hpp"
#include "RemoteFileHandle.hpp"
#include "UDPQueue.hpp"

// The client's metadata cache, driven through the real request and response
// jobs: the test plays the server and decides when each reply arrives.

namespace {

using namespace std::chrono_literals;
using FastTransport::FileCache::FuseReadFileJob;
using FastTransport::FileSystem::FileHandle;
using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::Leaf;
using FastTransport::FileSystem::PieceStatus;
using FastTransport::FileSystem::RemoteFileId;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::Protocol::UDPQueue;
using FastTransport::TaskQueue::CacheTreeJob;
using FastTransport::TaskQueue::FlushTimesJob;
using FastTransport::TaskQueue::FuseNetworkJob;
using FastTransport::TaskQueue::NotifyInvalAllJob;
using FastTransport::TaskQueue::RequestCreateJob;
using FastTransport::TaskQueue::RequestFlushJob;
using FastTransport::TaskQueue::RequestForgetMultiJob;
using FastTransport::TaskQueue::RequestFsyncJob;
using FastTransport::TaskQueue::RequestGetAttrJob;
using FastTransport::TaskQueue::RequestLookupJob;
using FastTransport::TaskQueue::RequestReadDirPlusJob;
using FastTransport::TaskQueue::RequestSetAttrJob;
using FastTransport::TaskQueue::RequestWriteJob;
using FastTransport::TaskQueue::ResponseFsyncInJob;
using FastTransport::TaskQueue::ResponseGetAttrInJob;
using FastTransport::TaskQueue::ResponseInFuseNetworkJob;
using FastTransport::TaskQueue::ResponseLookupInJob;
using FastTransport::TaskQueue::ResponseReadDirPlusInJob;
using FastTransport::TaskQueue::ResponseReadFileInJob;
using FastTransport::TaskQueue::ResponseWriteInJob;

constexpr mode_t FileMode = S_IFREG | 0644; // NOLINT(hicpp-signed-bitwise)
constexpr mode_t DirectoryMode = S_IFDIR | 0755; // NOLINT(hicpp-signed-bitwise)
constexpr std::uint64_t ServerInode = 7;

// A libfuse session without a mount: it hands out real requests, and what
// they are replied with goes to a socket the test reads instead of the kernel.
class FakeSession {
public:
    FakeSession()
    {
        fuse_args args = FUSE_ARGS_INIT(0, nullptr);
        fuse_opt_add_arg(&args, "metadata_cache_test");
        fuse_lowlevel_ops operations {};
        operations.getattr = [](fuse_req_t request, fuse_ino_t /*inode*/, fuse_file_info* /*fileInfo*/) {
            static_cast<FakeSession*>(fuse_req_userdata(request))->_request = request;
        };
        _session = fuse_session_new(&args, &operations, sizeof(operations), this);
        fuse_opt_free_args(&args);
        if (_session == nullptr) {
            throw std::runtime_error("fuse_session_new failed");
        }
        // "/dev/fd/N" makes libfuse use an open descriptor instead of mounting.
        // The session closes its end.
        std::array<int, 2> sockets {};
        if (socketpair(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0, sockets.data()) != 0) { // NOLINT(hicpp-signed-bitwise)
            throw std::runtime_error("socketpair failed");
        }
        _kernel = sockets[0];
        if (fuse_session_mount(_session, ("/dev/fd/" + std::to_string(sockets[1])).c_str()) != 0) {
            throw std::runtime_error("fuse_session_mount failed");
        }
        fuse_init_in init {};
        init.major = FUSE_KERNEL_VERSION;
        init.minor = FUSE_KERNEL_MINOR_VERSION;
        Process(FUSE_INIT, init);
        Replies();
        _replies = 0;
    }
    FakeSession(const FakeSession&) = delete;
    FakeSession(FakeSession&&) = delete;
    FakeSession& operator=(const FakeSession&) = delete;
    FakeSession& operator=(FakeSession&&) = delete;
    ~FakeSession()
    {
        fuse_session_destroy(_session);
        close(_kernel);
    }

    fuse_req_t NewRequest()
    {
        Process(FUSE_GETATTR, fuse_getattr_in {});
        return std::exchange(_request, nullptr);
    }
    // Replies sent so far.
    int Replies()
    {
        std::array<std::byte, 4096> reply {};
        ssize_t size = 0;
        // MSG_TRUNC: the whole length, also of a reply longer than the buffer.
        while ((size = recv(_kernel, reply.data(), reply.size(), MSG_DONTWAIT | MSG_TRUNC)) > 0) { // NOLINT(hicpp-signed-bitwise)
            _replies++;
            _lastReply = reply;
            _lastReplySize = static_cast<std::size_t>(size) - sizeof(fuse_out_header);
        }
        return _replies;
    }
    // Bytes in the last reply Replies() saw, without the header.
    [[nodiscard]] std::size_t LastReplySize() const { return _lastReplySize; }
    // 0 or a negative errno.
    [[nodiscard]] int LastError() const
    {
        fuse_out_header header {};
        std::memcpy(&header, _lastReply.data(), sizeof(header));
        return header.error;
    }
    // The last reply, to a getattr.
    [[nodiscard]] fuse_attr_out LastAttributes() const
    {
        fuse_attr_out attributes {};
        std::memcpy(&attributes, std::span(_lastReply).subspan(sizeof(fuse_out_header)).data(), sizeof(attributes));
        return attributes;
    }
    // The last reply, to a lookup.
    [[nodiscard]] fuse_entry_out LastEntry() const
    {
        fuse_entry_out entry {};
        std::memcpy(&entry, std::span(_lastReply).subspan(sizeof(fuse_out_header)).data(), sizeof(entry));
        return entry;
    }

private:
    template <class Body>
    void Process(std::uint32_t opcode, const Body& body)
    {
        struct { // NOLINT(altera-struct-pack-align): the kernel's layout
            fuse_in_header header;
            Body body;
        } message {};
        message.header.len = sizeof(message);
        message.header.opcode = opcode;
        message.header.unique = ++_unique;
        message.header.nodeid = FUSE_ROOT_ID;
        message.body = body;
        fuse_buf buffer {}; // NOLINT(bugprone-invalid-enum-default-initialization)
        buffer.size = sizeof(message);
        buffer.mem = &message;
        fuse_session_process_buf(_session, &buffer);
    }

    fuse_session* _session = nullptr;
    fuse_req_t _request = nullptr;
    std::uint64_t _unique = 0;
    int _kernel = -1;
    int _replies = 0;
    std::size_t _lastReplySize = 0;
    std::array<std::byte, 4096> _lastReply {};
};

// NOLINTBEGIN(cppcoreguidelines-rvalue-reference-param-not-moved)
class ClientScheduler : public FastTransport::TaskQueue::IClientTaskScheduler {
public:
    void Schedule(std::unique_ptr<FastTransport::TaskQueue::Job>&& job) override { job->Accept(*this, std::move(job)); }
    void Wait(std::stop_token /*stop*/) override { }
    void ScheduleMainJob(std::unique_ptr<FastTransport::TaskQueue::MainJob>&& /*job*/) override { }
    void ScheduleMainReadJob(std::unique_ptr<FastTransport::TaskQueue::MainReadJob>&& /*job*/) override { }
    void ScheduleWriteNetworkJob(std::unique_ptr<FastTransport::TaskQueue::WriteNetworkJob>&& /*job*/) override { }
    void ScheduleReadNetworkJob(std::unique_ptr<FastTransport::TaskQueue::ReadNetworkJob>&& /*job*/) override { }
    void ScheduleDiskJob(std::unique_ptr<FastTransport::TaskQueue::DiskJob>&& /*job*/) override { }
    void ScheduleCacheTreeJob(std::unique_ptr<CacheTreeJob>&& job) override { _cacheTreeJobs.push_back(std::move(job)); }
    void ReturnFreeDiskPackets(IPacket::List&& /*packets*/) override { }
    void ScheduleFuseNetworkJob(std::unique_ptr<FuseNetworkJob>&& /*job*/) override { }
    void ScheduleResponseInFuseNetworkJob(std::unique_ptr<ResponseInFuseNetworkJob>&& /*job*/) override { }
    void ScheduleFlushTimes() override { }

    void RunCacheTreeJobs(FileTree& tree)
    {
        // A few steps are enough: more is a job that schedules itself forever.
        constexpr int MaxJobs = 1000;
        int jobs = 0;
        while (!_cacheTreeJobs.empty()) {
            if (++jobs > MaxJobs) {
                ADD_FAILURE() << "the cache tree jobs do not end";
                _cacheTreeJobs.clear();
                return;
            }
            auto job = std::move(_cacheTreeJobs.front());
            _cacheTreeJobs.erase(_cacheTreeJobs.begin());
            job->ExecuteCachedTree(*this, {}, tree);
        }
    }

private:
    std::vector<std::unique_ptr<CacheTreeJob>> _cacheTreeJobs;
};
// NOLINTEND(cppcoreguidelines-rvalue-reference-param-not-moved)

fuse_ino_t InodeOf(const Leaf& leaf)
{
    return static_cast<fuse_ino_t>(reinterpret_cast<std::uintptr_t>(&leaf)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
}

struct stat Attributes(mode_t mode, off_t size, time_t mtime)
{
    struct stat attr {};
    attr.st_mode = mode;
    attr.st_nlink = 1;
    attr.st_size = size;
    attr.st_mtim.tv_sec = mtime;
    return attr;
}

class MetadataCacheTest : public testing::Test {
protected:
    // Runs a request job as the main queue does. Returns whether it sent a
    // message to the server.
    bool Send(FuseNetworkJob&& job) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
    {
        job.AttachTree(tree);
        MessageWriter writer(UDPQueue::CreateBuffers(job.GetWriterPacketsNeeded() + 1));
        job.ExecuteMain({}, writer);
        sent = writer.GetWritedPackets();
        return !sent.empty();
    }

    void Receive(ResponseInFuseNetworkJob&& job, MessageWriter& message) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
    {
        job.InitReader(MessageReader(message.GetWritedPackets()));
        job.ExecuteResponse(scheduler, {}, tree);
        scheduler.RunCacheTreeJobs(tree);
    }

    // The attribute part common to the server's replies.
    static void WriteAttributes(MessageWriter& message, const struct stat& attr)
    {
        message << attr.st_mode << attr.st_nlink << attr.st_size << attr.st_uid << attr.st_gid << attr.st_mtim << attr.st_atim << attr.st_ctim;
    }

    void ReceiveGetAttr(fuse_req_t request, const Leaf& leaf, const struct stat& attr)
    {
        MessageWriter message(UDPQueue::CreateBuffers(2));
        message << request << 0 << InodeOf(leaf);
        WriteAttributes(message, attr);
        Receive(ResponseGetAttrInJob {}, message);
    }

    void ReceiveWritten(std::uint64_t writeId, int error, off_t size, time_t mtime)
    {
        MessageWriter message(UDPQueue::CreateBuffers(2));
        message << writeId << error;
        if (error == 0) {
            message << size << timespec { .tv_sec = mtime, .tv_nsec = 0 };
        }
        Receive(ResponseWriteInJob {}, message);
    }
    void ReceiveGetAttrError(fuse_req_t request, int error)
    {
        MessageWriter message(UDPQueue::CreateBuffers(2));
        message << request << error;
        Receive(ResponseGetAttrInJob {}, message);
    }

    void ReceiveLookup(fuse_req_t request, const std::string& name, std::uint64_t serverInode, const struct stat& attr)
    {
        MessageWriter message(UDPQueue::CreateBuffers(2));
        message << request << static_cast<fuse_ino_t>(FUSE_ROOT_ID) << name << 0 << static_cast<fuse_ino_t>(serverInode);
        WriteAttributes(message, attr);
        Receive(ResponseLookupInJob(ResponseLookupInJob::NotFound::CacheNegative), message);
    }

    void ReceiveReadDirPlus(const std::string& name, const struct stat& attr)
    {
        fuse_direntplus entry {};
        entry.entry_out.nodeid = ServerInode;
        entry.entry_out.attr.mode = attr.st_mode;
        entry.entry_out.attr.size = static_cast<std::uint64_t>(attr.st_size);
        entry.entry_out.attr.mtime = static_cast<std::uint64_t>(attr.st_mtim.tv_sec);
        entry.entry_out.attr.mtimensec = static_cast<std::uint32_t>(attr.st_mtim.tv_nsec);
        entry.dirent.namelen = static_cast<std::uint32_t>(name.size());
        std::vector<std::byte> payload(FUSE_DIRENTPLUS_SIZE(&entry));
        std::memcpy(payload.data(), &entry, sizeof(entry));
        std::memcpy(payload.data() + FUSE_NAME_OFFSET_DIRENTPLUS, name.data(), name.size()); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)

        auto* const request = session.NewRequest();
        ASSERT_TRUE(Send(RequestReadDirPlusJob(request, FUSE_ROOT_ID, 4096, 0, RemoteFileId::Invalid)));
        IPacket::List data = UDPQueue::CreateBuffers(1);
        data.front()->SetPayload(payload);
        MessageWriter message(UDPQueue::CreateBuffers(2));
        message << request << static_cast<fuse_ino_t>(FUSE_ROOT_ID) << std::move(data);
        Receive(ResponseReadDirPlusInJob {}, message);
    }

    // getattr answered by the server with `attr`.
    void AskAttributes(Leaf& leaf, const struct stat& attr)
    {
        leaf.InvalidateAttributes();
        auto* const request = session.NewRequest();
        ASSERT_TRUE(Send(RequestGetAttrJob(request, InodeOf(leaf), RemoteFileId::Invalid)));
        ReceiveGetAttr(request, leaf, attr);
    }

    // The block fetched from the server; empty: the server is at EOF there.
    void ReceiveBlock(const Leaf& leaf, std::size_t index, bool empty)
    {
        ReceivePackets(leaf, index, empty ? 0 : static_cast<std::size_t>(Leaf::BlockSize) / FastTransport::Protocol::MaxPayloadSize);
    }

    // The block fetched from the server, whose file ends `packets` packets in.
    void ReceivePackets(const Leaf& leaf, std::size_t index, std::size_t packets)
    {
        MessageWriter message(UDPQueue::CreateBuffers(2));
        message << static_cast<fuse_req_t>(nullptr) << InodeOf(leaf) << static_cast<std::size_t>(Leaf::BlockSize)
                << static_cast<off_t>(index * static_cast<std::size_t>(Leaf::BlockSize)) << static_cast<off_t>(0) << RemoteFileId::Invalid << 0;
        IPacket::List data;
        if (packets > 0) {
            data = UDPQueue::CreateBuffers(packets);
            for (auto& packet : data) {
                packet->SetPayloadSize(FastTransport::Protocol::MaxPayloadSize);
            }
        }
        message << std::move(data);
        Receive(ResponseReadFileInJob {}, message);
    }

    bool HasBlock(const Leaf& leaf, std::size_t index)
    {
        return tree.GetData(InodeOf(leaf), static_cast<off_t>(index * static_cast<std::size_t>(Leaf::BlockSize)), 1).HasData();
    }

    // One lookup of each. Returns whether the server was told.
    bool KernelForgets(std::initializer_list<const Leaf*> leaves)
    {
        std::vector<fuse_forget_data> forgets;
        for (const auto* leaf : leaves) {
            forgets.push_back({ .ino = InodeOf(*leaf), .nlookup = 1 });
        }
        return Send(RequestForgetMultiJob(session.NewRequest(), forgets));
    }

    // An entry the client got from the server before the test begins.
    Leaf& AddKnown(const std::string& name, std::filesystem::file_type type, const struct stat& attr)
    {
        auto& leaf = tree.GetRoot().AddOrReplaceChild(std::filesystem::path(name), type, static_cast<std::uintmax_t>(attr.st_size), ServerInode);
        struct stat known = attr;
        leaf.UpdateAttributes(known);
        leaf.AddServerLookup();
        return leaf;
    }

    // NOLINTBEGIN(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    FakeSession session;
    FileTree tree { "/tmp/test_metadata_cache", "/tmp/test_metadata_cache/cache" };
    ClientScheduler scheduler;
    IPacket::List sent; // the last message Send sent
    // NOLINTEND(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
};

} // namespace

// Cached attributes were trusted until a notification dropped them. One lost
// notification left them stale for good.
TEST_F(MetadataCacheTest, ExpiredAttributesAreAskedFromTheServer)
{
    const auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));

    EXPECT_FALSE(Send(RequestGetAttrJob(session.NewRequest(), InodeOf(file), RemoteFileId::Invalid)));
    EXPECT_GE(session.Replies(), 1);

    tree.SetMetadataLifetime(0ms);
    EXPECT_TRUE(Send(RequestGetAttrJob(session.NewRequest(), InodeOf(file), RemoteFileId::Invalid)));
}

// The kernel's times are answered from the cached attributes too: with
// expired ones they go to the server.
TEST_F(MetadataCacheTest, TimesOfAFileWithExpiredAttributesGoToTheServer)
{
    const auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    const auto times = Attributes(FileMode, 100, 2);
    constexpr int KernelTimes = FUSE_SET_ATTR_MTIME | FUSE_SET_ATTR_CTIME; // NOLINT(hicpp-signed-bitwise)

    EXPECT_FALSE(Send(RequestSetAttrJob(session.NewRequest(), InodeOf(file), times, KernelTimes, RemoteFileId::Invalid)));
    tree.SetMetadataLifetime(0ms);
    EXPECT_TRUE(Send(RequestSetAttrJob(session.NewRequest(), InodeOf(file), times, KernelTimes, RemoteFileId::Invalid)));
}

// The same for a name missing from a directory the client made: a file
// someone else created there stayed missing if its notification was lost.
TEST_F(MetadataCacheTest, NamesOfADirectoryExpire)
{
    auto& directory = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 1));
    directory.SetChildrenKnown(true);

    EXPECT_FALSE(Send(RequestLookupJob(session.NewRequest(), InodeOf(directory), "missing")));
    tree.SetMetadataLifetime(0ms);
    EXPECT_TRUE(Send(RequestLookupJob(session.NewRequest(), InodeOf(directory), "missing")));
}

// A file grew on the server while the client kept its Leaf. The lookup reply
// refreshed the attributes but not the Leaf's size, so the next getattr and
// every read went by the old size.
TEST_F(MetadataCacheTest, LookupReplyTakesTheNewSize)
{
    const auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));

    auto* const request = session.NewRequest();
    tree.SetMetadataLifetime(0ms);
    ASSERT_TRUE(Send(RequestLookupJob(request, FUSE_ROOT_ID, "file")));
    tree.SetMetadataLifetime(1h);
    ReceiveLookup(request, "file", ServerInode, Attributes(FileMode, 5000, 2));

    EXPECT_EQ(session.Replies(), 1);
    EXPECT_EQ(file.GetSize(), 5000U);
    const auto cached = file.GetCachedStat(InodeOf(file));
    EXPECT_EQ(cached.value_or(Attributes(FileMode, 0, 0)).st_size, 5000);
}

// A write on its way to the server will bring the size: a lookup reply from
// before it must not cut the file back meanwhile.
TEST_F(MetadataCacheTest, LookupReplyDoesNotUndoAWriteInFlight)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 5000, 1));
    file.InvalidateAttributes();

    auto* const lookup = session.NewRequest();
    ASSERT_TRUE(Send(RequestLookupJob(lookup, FUSE_ROOT_ID, "file")));
    auto* const write = session.NewRequest();
    ASSERT_TRUE(Send(RequestWriteJob(scheduler, write, InodeOf(file), RemoteFileId::Invalid, 0, std::make_shared<const std::vector<std::byte>>(5000))));
    ReceiveLookup(lookup, "file", ServerInode, Attributes(FileMode, 100, 1));
    EXPECT_EQ(file.GetSize(), 5000U);
}

// Regression guard: the application was told of the write, so a getattr reply
// from before it must show the new size, and an answer to an earlier write must
// not cut the file back.
TEST_F(MetadataCacheTest, OlderRepliesShowConfirmedWrites)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    file.InvalidateAttributes();
    const auto write = [&](off_t offset) {
        ASSERT_TRUE(Send(RequestWriteJob(scheduler, session.NewRequest(), InodeOf(file), RemoteFileId::Invalid, offset, std::make_shared<const std::vector<std::byte>>(100))));
        scheduler.RunCacheTreeJobs(tree);
    };
    write(100);
    EXPECT_EQ(session.Replies(), 1) << "confirmed without the server";
    EXPECT_EQ(file.GetSize(), 200U);
    auto* const getattr = session.NewRequest();
    ASSERT_TRUE(Send(RequestGetAttrJob(getattr, InodeOf(file), RemoteFileId::Invalid)));
    write(200);

    ReceiveWritten(1, 0, 200, 2);
    EXPECT_EQ(file.GetSize(), 300U) << "answer to the first write";
    ReceiveGetAttr(getattr, file, Attributes(FileMode, 200, 2));
    session.Replies();
    EXPECT_EQ(session.LastAttributes().attr.size, 300U);
    EXPECT_EQ(file.GetSize(), 300U);

    ReceiveWritten(2, 0, 300, 3);
    EXPECT_FALSE(file.HasWritesInFlight());
    AskAttributes(file, Attributes(FileMode, 300, 3));
    EXPECT_TRUE(file.GetCachedStat(InodeOf(file))) << "asked after the last write: kept";
}

// Every handle that was open reports a lost write once, on close or fsync.
TEST_F(MetadataCacheTest, EveryHandleReportsAFailedWriteOnce)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    FileHandle writer;
    FileHandle other;
    const auto flush = [&](FileHandle& handle) {
        Send(RequestFlushJob(session.NewRequest(), InodeOf(file), &handle));
        session.Replies();
        return session.LastError();
    };
    const auto fsync = [&](FileHandle& handle) {
        auto* const request = session.NewRequest();
        EXPECT_TRUE(Send(RequestFsyncJob(request, InodeOf(file), &handle, false)));
        MessageWriter message(UDPQueue::CreateBuffers(2));
        message << request << InodeOf(file) << &handle << 0;
        Receive(ResponseFsyncInJob {}, message);
        session.Replies();
        return session.LastError();
    };
    ASSERT_TRUE(Send(RequestWriteJob(scheduler, session.NewRequest(), InodeOf(file), RemoteFileId::Invalid, 0, std::make_shared<const std::vector<std::byte>>(10))));
    EXPECT_EQ(flush(writer), 0) << "close does not wait";
    ReceiveWritten(1, ENOSPC, 0, 0);

    EXPECT_EQ(flush(writer), -ENOSPC);
    EXPECT_EQ(flush(writer), 0);
    EXPECT_EQ(fsync(other), -ENOSPC);
    EXPECT_EQ(fsync(other), 0);
    FileHandle later;
    later.failedWritesSeen = file.GetFailedWrites();
    EXPECT_EQ(fsync(later), 0);
}

// With no unsynced bytes allowed the write itself gets the server's error.
TEST_F(MetadataCacheTest, SynchronousWriteGetsTheError)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    tree.GetUnsyncedChanges().SetLimit(0);
    ASSERT_TRUE(Send(RequestWriteJob(scheduler, session.NewRequest(), InodeOf(file), RemoteFileId::Invalid, 0, std::make_shared<const std::vector<std::byte>>(10))));
    scheduler.RunCacheTreeJobs(tree);
    EXPECT_EQ(session.Replies(), 0);
    ReceiveWritten(1, ENOSPC, 0, 0);
    EXPECT_EQ(session.Replies(), 1);
    EXPECT_EQ(session.LastError(), -ENOSPC);
    EXPECT_EQ(file.GetFailedWrites(), 0U) << "it was reported";
}

// The kernel may forget the file while a confirmed write is on its way.
TEST_F(MetadataCacheTest, FileForgottenBeforeItsWriteIsAnswered)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    const std::weak_ptr<Leaf> alive = file.shared_from_this();
    ASSERT_TRUE(Send(RequestWriteJob(scheduler, session.NewRequest(), InodeOf(file), RemoteFileId::Invalid, 0, std::make_shared<const std::vector<std::byte>>(10))));
    scheduler.RunCacheTreeJobs(tree);
    file.ReleaseRef(file.GetNlookup());
    tree.GetRoot().RemoveChild("file");
    ASSERT_FALSE(alive.expired());
    ReceiveWritten(1, 0, 10, 2);
    EXPECT_TRUE(alive.expired());
}

// The same through a directory listing.
TEST_F(MetadataCacheTest, ReadDirPlusTakesTheNewSize)
{
    const auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    ReceiveReadDirPlus("file", Attributes(FileMode, 5000, 1));

    EXPECT_EQ(session.Replies(), 1);
    EXPECT_EQ(file.GetSize(), 5000U);
}

// Times were sent for 25 files at a time, once a second: writing many small
// files queued them faster than that, and a file the kernel forgot meanwhile
// lost its times.
TEST_F(MetadataCacheTest, OneFlushSendsTheTimesOfEveryFile)
{
    constexpr int Files = 1000;
    const timespec mtime { .tv_sec = 100, .tv_nsec = 0 };
    std::vector<const Leaf*> files;
    for (int i = 0; i < Files; ++i) {
        auto& leaf = tree.GetRoot().AddOrReplaceChild("file" + std::to_string(i), std::filesystem::file_type::regular, 0, 1000U + static_cast<std::uint64_t>(i));
        leaf.AddServerLookup();
        leaf.SetTimesLocally(nullptr, &mtime, mtime);
        files.push_back(&leaf);
    }

    ASSERT_TRUE(Send(FlushTimesJob(tree)));

    MessageReader reader(std::move(sent));
    MessageType type {};
    std::size_t count = 0;
    reader >> type >> count;
    EXPECT_EQ(type, MessageType::RequestSetTimes);
    EXPECT_EQ(count, static_cast<std::size_t>(Files));
    EXPECT_EQ(std::ranges::count_if(files, [](const Leaf* leaf) { return leaf->HasPendingTimes(); }), 0);
    EXPECT_FALSE(tree.HasPendingTimes());
    for (const auto* leaf : files) {
        leaf->ReleaseRef();
    }
}

// stat of a directory is on its way when a file is created in it. The reply
// predates the create: caching it brought the old mtime back, and no
// notification follows a change of the client's own.
TEST_F(MetadataCacheTest, GetAttrReplyFromBeforeAnOwnChangeIsNotCached)
{
    auto& directory = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 1));
    directory.InvalidateAttributes();

    auto* const before = session.NewRequest();
    ASSERT_TRUE(Send(RequestGetAttrJob(before, InodeOf(directory), RemoteFileId::Invalid)));
    auto* const create = session.NewRequest();
    ASSERT_TRUE(Send(RequestCreateJob(create, InodeOf(directory), "new", fuse_file_info {}, RequestCreateJob::Params { .mode = FileMode, .uid = 0, .gid = 0 })));
    ReceiveGetAttr(before, directory, Attributes(DirectoryMode, 0, 1));
    EXPECT_FALSE(directory.GetAttributes().has_value());

    // A getattr sent after the change is cached.
    auto* const after = session.NewRequest();
    ASSERT_TRUE(Send(RequestGetAttrJob(after, InodeOf(directory), RemoteFileId::Invalid)));
    ReceiveGetAttr(after, directory, Attributes(DirectoryMode, 0, 2));
    EXPECT_EQ(directory.GetCachedStat(InodeOf(directory)).value_or(Attributes(DirectoryMode, 0, 0)).st_mtim.tv_sec, 2);

    fuse_reply_err(FUSE_UNTRACK(create), EIO);
}

TEST_F(MetadataCacheTest, LookupReplyFromBeforeAnOwnChangeIsNotCached)
{
    auto& directory = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 1));
    directory.InvalidateAttributes();

    auto* const lookup = session.NewRequest();
    ASSERT_TRUE(Send(RequestLookupJob(lookup, FUSE_ROOT_ID, "dir")));
    auto* const create = session.NewRequest();
    ASSERT_TRUE(Send(RequestCreateJob(create, InodeOf(directory), "new", fuse_file_info {}, RequestCreateJob::Params { .mode = FileMode, .uid = 0, .gid = 0 })));
    ReceiveLookup(lookup, "dir", ServerInode, Attributes(DirectoryMode, 0, 1));
    EXPECT_FALSE(directory.GetAttributes().has_value());

    fuse_reply_err(FUSE_UNTRACK(create), EIO);
}

// A truncate the server refused was still expected: when someone else's
// writes later gave the file that very size, the client took it for its own
// truncate and showed zeros instead of their data.
TEST_F(MetadataCacheTest, RefusedTruncateDoesNotTurnLaterDataIntoZeros)
{
    constexpr off_t Size = 4 * Leaf::BlockSize;
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 0, 1));

    auto* const truncate = session.NewRequest();
    ASSERT_TRUE(Send(RequestSetAttrJob(truncate, InodeOf(file), Attributes(FileMode, Size, 1), FUSE_SET_ATTR_SIZE, RemoteFileId::Invalid)));
    ReceiveGetAttrError(truncate, ENOSPC);

    file.InvalidateAttributes();
    auto* const getattr = session.NewRequest();
    ASSERT_TRUE(Send(RequestGetAttrJob(getattr, InodeOf(file), RemoteFileId::Invalid)));
    ReceiveGetAttr(getattr, file, Attributes(FileMode, Size, 2));

    ASSERT_EQ(file.GetSize(), static_cast<std::uintmax_t>(Size));
    EXPECT_NE(file.GetPiecesStatus()->GetStatus(1), PieceStatus::Zero);
}

// The truncate that did succeed is still recognised.
TEST_F(MetadataCacheTest, OwnTruncateIsReadAsZeros)
{
    constexpr off_t Size = 4 * Leaf::BlockSize;
    const auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 0, 1));

    auto* const truncate = session.NewRequest();
    ASSERT_TRUE(Send(RequestSetAttrJob(truncate, InodeOf(file), Attributes(FileMode, Size, 1), FUSE_SET_ATTR_SIZE, RemoteFileId::Invalid)));
    ReceiveGetAttr(truncate, file, Attributes(FileMode, Size, 2));

    ASSERT_EQ(file.GetSize(), static_cast<std::uintmax_t>(Size));
    EXPECT_EQ(const_cast<Leaf&>(file).GetPiecesStatus()->GetStatus(1), PieceStatus::Zero); // NOLINT(cppcoreguidelines-pro-type-const-cast)
}

namespace {

constexpr off_t DataSize = 4 * Leaf::BlockSize;

struct Waiter {
    int reads = 0; // read again from the cache or the server
    int servedNow = 0; // had to take the block at once
    bool hadBlock = false;
    int eofs = 0;
} __attribute__((aligned(16)));

class WaitingRead : public FastTransport::FileSystem::IPendingJob {
public:
    WaitingRead(Waiter& waiter, const Leaf& leaf, std::size_t block)
        : _waiter(waiter)
        , _leaf(leaf)
        , _block(block)
    {
    }

    void Execute() override { _waiter.reads++; }
    void ExecuteNow(FileTree& tree) override
    {
        _waiter.servedNow++;
        _waiter.hadBlock = tree.GetData(InodeOf(_leaf), static_cast<off_t>(_block * static_cast<std::size_t>(Leaf::BlockSize)), 1).HasData();
    }
    void Eof(off_t /*eofOffset*/) override { _waiter.eofs++; }

private:
    Waiter& _waiter; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    const Leaf& _leaf; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    std::size_t _block;
};

} // namespace

// Someone changed the file while a block was on its way. The server read the
// block before the change, and no second notification follows: caching it
// left the old data in the cache for good.
TEST_F(MetadataCacheTest, BlockFetchedBeforeAChangeIsNotKept)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, DataSize, 1));
    ASSERT_TRUE(file.SetInFlight(1));
    EXPECT_TRUE(tree.InvalidateData(InodeOf(file)).empty());
    ReceiveBlock(file, 1, false);
    EXPECT_FALSE(HasBlock(file, 1));
    EXPECT_EQ(file.GetPiecesStatus()->GetStatus(1), PieceStatus::NotFound);

    // The next fetch is kept.
    ASSERT_TRUE(file.SetInFlight(1));
    ReceiveBlock(file, 1, false);
    EXPECT_TRUE(HasBlock(file, 1));
}

// Reads that waited before the change may have the old data, and must: a file
// that changes all the time would keep them waiting forever. Later ones may
// not.
TEST_F(MetadataCacheTest, OnlyReadsFromBeforeTheChangeGetTheOldBlock)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, DataSize, 1));
    Waiter before;
    Waiter after;
    ASSERT_TRUE(file.SetInFlight(1));
    file.AddPendingJob(1, std::make_unique<WaitingRead>(before, file, 1));
    EXPECT_TRUE(tree.InvalidateData(InodeOf(file)).empty());
    // One fetch of a block at a time: a second reply could not be told apart.
    EXPECT_FALSE(file.SetInFlight(1));
    file.AddPendingJob(1, std::make_unique<WaitingRead>(after, file, 1));
    ReceiveBlock(file, 1, false);

    EXPECT_EQ(before.servedNow, 1);
    EXPECT_TRUE(before.hadBlock);
    EXPECT_EQ(after.servedNow, 0);
    EXPECT_EQ(after.reads, 1);
    EXPECT_FALSE(HasBlock(file, 1));
}

// The same for a block that was past the end of the file before the change.
TEST_F(MetadataCacheTest, EofFromBeforeTheChangeIsAskedAgain)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, DataSize, 1));
    Waiter before;
    Waiter after;
    ASSERT_TRUE(file.SetInFlight(1));
    file.AddPendingJob(1, std::make_unique<WaitingRead>(before, file, 1));
    EXPECT_TRUE(tree.InvalidateData(InodeOf(file)).empty());
    file.AddPendingJob(1, std::make_unique<WaitingRead>(after, file, 1));
    ReceiveBlock(file, 1, true);

    EXPECT_EQ(before.eofs, 1);
    EXPECT_EQ(after.eofs, 0);
    EXPECT_EQ(after.reads, 1);
}

// The client's own truncate drops a block on its way too: its old bytes must
// not come back.
TEST_F(MetadataCacheTest, BlockFetchedBeforeAnOwnTruncateIsNotKept)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, DataSize, 1));
    ASSERT_TRUE(file.SetInFlight(2));
    EXPECT_TRUE(tree.TruncateData(InodeOf(file), Leaf::BlockSize).empty());
    EXPECT_TRUE(tree.TruncateData(InodeOf(file), DataSize).empty());
    ReceiveBlock(file, 2, false);
    EXPECT_FALSE(HasBlock(file, 2));
}

// A change of the same size whose notification was lost: the attributes
// showed the new mtime, but the old data stayed.
TEST_F(MetadataCacheTest, NewMtimeDropsTheData)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, DataSize, 1));
    const auto fetch = [&] {
        ASSERT_TRUE(file.SetInFlight(0));
        ReceiveBlock(file, 0, false);
        ASSERT_TRUE(HasBlock(file, 0));
    };
    AskAttributes(file, Attributes(FileMode, DataSize, 1));
    fetch();
    AskAttributes(file, Attributes(FileMode, DataSize, 1));
    EXPECT_TRUE(HasBlock(file, 0)) << "nothing changed";

    AskAttributes(file, Attributes(FileMode, DataSize, 2));
    EXPECT_FALSE(HasBlock(file, 0)) << "getattr";

    fetch();
    file.InvalidateAttributes();
    auto* const lookup = session.NewRequest();
    ASSERT_TRUE(Send(RequestLookupJob(lookup, FUSE_ROOT_ID, "file")));
    ReceiveLookup(lookup, "file", ServerInode, Attributes(FileMode, DataSize, 3));
    EXPECT_FALSE(HasBlock(file, 0)) << "lookup";

    fetch();
    ReceiveReadDirPlus("file", Attributes(FileMode, DataSize, 4));
    EXPECT_FALSE(HasBlock(file, 0)) << "readdirplus";
}

// The client's own changes move the mtime as well: they keep the data.
TEST_F(MetadataCacheTest, OwnChangesOfTheMtimeKeepTheData)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, DataSize, 1));
    AskAttributes(file, Attributes(FileMode, DataSize, 1));
    ASSERT_TRUE(file.SetInFlight(0));
    ReceiveBlock(file, 0, false);

    // write
    constexpr std::size_t Length = 100;
    auto* const write = session.NewRequest();
    ASSERT_TRUE(Send(RequestWriteJob(scheduler, write, InodeOf(file), RemoteFileId::Invalid, 2 * Leaf::BlockSize, std::make_shared<const std::vector<std::byte>>(Length))));
    MessageWriter message(UDPQueue::CreateBuffers(2));
    message << std::uint64_t { 1 } << 0 << DataSize << timespec { .tv_sec = 5, .tv_nsec = 7 };
    Receive(ResponseWriteInJob {}, message);
    auto written = Attributes(FileMode, DataSize, 5);
    written.st_mtim.tv_nsec = 7;
    AskAttributes(file, written);
    EXPECT_TRUE(HasBlock(file, 0)) << "write";

    // touch
    auto* const touch = session.NewRequest();
    ASSERT_TRUE(Send(RequestSetAttrJob(touch, InodeOf(file), Attributes(FileMode, DataSize, 3), FUSE_SET_ATTR_MTIME, RemoteFileId::Invalid)));
    ReceiveGetAttr(touch, file, Attributes(FileMode, DataSize, 3));
    AskAttributes(file, Attributes(FileMode, DataSize, 3));
    EXPECT_TRUE(HasBlock(file, 0)) << "touch";

    // the times of the writeback cache
    const timespec mtime { .tv_sec = 9, .tv_nsec = 1 };
    file.SetTimesLocally(nullptr, &mtime, mtime);
    ASSERT_TRUE(Send(FlushTimesJob(tree)));
    auto flushed = Attributes(FileMode, DataSize, 9);
    flushed.st_mtim.tv_nsec = 1;
    AskAttributes(file, flushed);
    EXPECT_TRUE(HasBlock(file, 0)) << "flushed times";
}

// A getattr reply that was on its way when a write ended has the mtime of
// before the write: it says nothing about someone else's change.
TEST_F(MetadataCacheTest, OldMtimeAfterAnOwnWriteKeepsTheData)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, DataSize, 1));
    AskAttributes(file, Attributes(FileMode, DataSize, 1));
    ASSERT_TRUE(file.SetInFlight(0));
    ReceiveBlock(file, 0, false);

    file.InvalidateAttributes();
    auto* const getattr = session.NewRequest();
    ASSERT_TRUE(Send(RequestGetAttrJob(getattr, InodeOf(file), RemoteFileId::Invalid)));
    constexpr std::size_t Length = 100;
    auto* const write = session.NewRequest();
    ASSERT_TRUE(Send(RequestWriteJob(scheduler, write, InodeOf(file), RemoteFileId::Invalid, DataSize, std::make_shared<const std::vector<std::byte>>(Length))));
    MessageWriter message(UDPQueue::CreateBuffers(2));
    message << std::uint64_t { 1 } << 0 << static_cast<off_t>(DataSize + Length) << timespec { .tv_sec = 5, .tv_nsec = 0 };
    Receive(ResponseWriteInJob {}, message);
    ReceiveGetAttr(getattr, file, Attributes(FileMode, DataSize, 1));

    EXPECT_TRUE(HasBlock(file, 0));
    EXPECT_EQ(file.GetSize(), static_cast<std::uintmax_t>(DataSize + Length));
}

// The kernel keeps names and attributes on its own: no longer than the client
// may.
TEST_F(MetadataCacheTest, KernelKeepsNamesNoLongerThanTheClient)
{
    tree.SetMetadataLifetime(60s);
    for (const std::uint64_t inode : { ServerInode, std::uint64_t { 0 } }) {
        auto* const request = session.NewRequest();
        ASSERT_TRUE(Send(RequestLookupJob(request, FUSE_ROOT_ID, inode != 0 ? "file" : "missing")));
        if (inode != 0) {
            ReceiveLookup(request, "file", inode, Attributes(FileMode, 1, 1));
        } else {
            MessageWriter message(UDPQueue::CreateBuffers(2));
            message << request << static_cast<fuse_ino_t>(FUSE_ROOT_ID) << std::string("missing") << ENOENT;
            Receive(ResponseLookupInJob(ResponseLookupInJob::NotFound::CacheNegative), message);
        }
        session.Replies();
        EXPECT_EQ(session.LastEntry().entry_valid, 60U);
    }
}

// The file shrank on the server and the client does not know yet: the block it
// fetches ends before the read does. The read ran again and again, for ever.
TEST_F(MetadataCacheTest, ReadOfAShrunkFileEnds)
{
    constexpr std::size_t Packet = FastTransport::Protocol::MaxPayloadSize;
    const auto& leaf = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 10 * Packet, 1));
    const int before = session.Replies();
    // One read runs past the new end, the other starts there.
    FuseReadFileJob(session.NewRequest(), InodeOf(leaf), 10 * Packet, 0, RemoteFileId::Invalid).ExecuteCachedTree(scheduler, {}, tree);
    ReceivePackets(leaf, 0, 4);
    EXPECT_EQ(session.Replies(), before + 1);
    EXPECT_EQ(session.LastReplySize(), 4 * Packet);

    FuseReadFileJob(session.NewRequest(), InodeOf(leaf), 2 * Packet, 6 * Packet, RemoteFileId::Invalid).ExecuteCachedTree(scheduler, {}, tree);
    scheduler.RunCacheTreeJobs(tree);
    ReceivePackets(leaf, 0, 4);
    EXPECT_EQ(session.Replies(), before + 2);
    EXPECT_EQ(session.LastReplySize(), 0U);
}

// The cached block is shorter than the file is now: the rest is fetched, and
// not taken for the end of the file.
TEST_F(MetadataCacheTest, ShortCachedBlockIsFetchedAgain)
{
    constexpr std::size_t Packet = FastTransport::Protocol::MaxPayloadSize;
    const auto& leaf = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 10 * Packet, 1));
    ReceivePackets(leaf, 0, 4);
    const int before = session.Replies();
    FuseReadFileJob(session.NewRequest(), InodeOf(leaf), 10 * Packet, 0, RemoteFileId::Invalid).ExecuteCachedTree(scheduler, {}, tree);
    scheduler.RunCacheTreeJobs(tree);
    EXPECT_EQ(session.Replies(), before);
    ReceivePackets(leaf, 0, 10);
    EXPECT_EQ(session.Replies(), before + 1);
    EXPECT_EQ(session.LastReplySize(), 10 * Packet);
}

// The kernel forgets when it needs memory. The server is not told, so it still
// watches the directory: the client keeps what it knows, and answers from it.
TEST_F(MetadataCacheTest, KernelForgetsAndTheClientKeeps)
{
    auto& directory = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 1));
    directory.SetChildrenKnown(true);
    auto& file = directory.AddOrReplaceChild("file", std::filesystem::file_type::regular, DataSize, ServerInode + 1);
    file.AddServerLookup();
    AskAttributes(file, Attributes(FileMode, DataSize, 1));
    ASSERT_TRUE(file.SetInFlight(0));
    ReceiveBlock(file, 0, false);

    EXPECT_FALSE(KernelForgets({ &file, &directory }));
    EXPECT_TRUE(directory.ChildrenKnown());
    EXPECT_TRUE(HasBlock(file, 0));

    EXPECT_FALSE(Send(RequestLookupJob(session.NewRequest(), InodeOf(directory), "file")));
    EXPECT_EQ(file.GetNlookup(), 1U);
    EXPECT_FALSE(Send(RequestLookupJob(session.NewRequest(), InodeOf(directory), "missing")));
}

// Both trees only grew: a Leaf stayed until its name was removed.
TEST_F(MetadataCacheTest, UnusedEntriesAreDropped)
{
    const auto start = std::chrono::steady_clock::now();
    tree.SetMetadataLifetime(30min);
    auto& directory = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 1));
    auto& file = directory.AddOrReplaceChild("file", std::filesystem::file_type::regular, 0, ServerInode + 1);
    file.AddServerLookup();
    auto& used = tree.GetRoot().AddOrReplaceChild("used", std::filesystem::file_type::regular, 0, ServerInode + 2);
    used.AddServerLookup();
    EXPECT_EQ(tree.GetTrackedLeaves(), 3U);
    tree.NoteUsed(used, start + 10min);
    EXPECT_TRUE(tree.DropUnusedLeaves(start + 29min).empty());

    // The kernel holds them: it is asked first, the entries of a directory
    // before the directory itself.
    EXPECT_EQ(tree.DropUnusedLeaves(start + 31min), (std::vector<std::uint64_t> { InodeOf(file), InodeOf(directory) }));
    EXPECT_NE(tree.GetRoot().FindChild("dir"), nullptr);
    EXPECT_FALSE(KernelForgets({ &file, &directory }));

    EXPECT_TRUE(tree.DropUnusedLeaves(start + 31min).empty());
    EXPECT_EQ(tree.GetRoot().FindChild("dir"), nullptr);
    EXPECT_NE(tree.GetRoot().FindChild("used"), nullptr);
    EXPECT_EQ(tree.GetTrackedLeaves(), 1U);
    std::map<std::uint64_t, std::uint64_t> forgets;
    for (const auto& forget : tree.TakeServerForgets(10)) {
        forgets[forget.serverInode] += forget.nlookup;
    }
    EXPECT_EQ(forgets, (std::map<std::uint64_t, std::uint64_t> { { ServerInode, 1 }, { ServerInode + 1, 1 } }));
}

TEST_F(MetadataCacheTest, UseKeepsAnEntry)
{
    tree.SetMetadataLifetime(1h);
    const auto later = std::chrono::steady_clock::now() + 1h;
    auto& directory = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 1));
    auto& asked = directory.AddOrReplaceChild("asked", std::filesystem::file_type::regular, 0, ServerInode + 1);
    auto& read = directory.AddOrReplaceChild("read", std::filesystem::file_type::regular, 0, ServerInode + 2);
    auto& unused = directory.AddOrReplaceChild("unused", std::filesystem::file_type::regular, 0, ServerInode + 3);
    for (auto* leaf : { &asked, &read, &unused }) {
        leaf->AddServerLookup();
        tree.NoteUsed(*leaf, later - 2h);
    }
    tree.NoteUsed(directory, later - 2h);
    KernelForgets({ &asked, &read, &unused, &directory });

    (void)Send(RequestGetAttrJob(session.NewRequest(), InodeOf(asked), RemoteFileId::Invalid));
    tree.NoteDataUsed(InodeOf(read), later - 30min);
    (void)tree.DropUnusedLeaves(later - 1min);
    EXPECT_NE(directory.FindChild("asked"), nullptr);
    EXPECT_NE(directory.FindChild("read"), nullptr);
    EXPECT_EQ(directory.FindChild("unused"), nullptr);
    // A directory stays as long as what is in it.
    EXPECT_NE(tree.GetRoot().FindChild("dir"), nullptr);

    (void)tree.DropUnusedLeaves(later + 2h);
    EXPECT_EQ(tree.GetRoot().FindChild("dir"), nullptr);
}

// The directory's list of names was complete. Without the dropped one it is
// not: the file would be missing.
TEST_F(MetadataCacheTest, DroppedNameIsAskedFromTheServer)
{
    tree.SetMetadataLifetime(1h);
    // Later, not "2 hours ago": the clock starts at 0 when the machine boots.
    const auto now = std::chrono::steady_clock::now() + 2h;
    auto& directory = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 1));
    directory.SetChildrenKnown(true);
    auto& file = directory.AddOrReplaceChild("file", std::filesystem::file_type::regular, 0, ServerInode + 1);
    file.AddServerLookup();
    KernelForgets({ &file });
    tree.NoteUsed(file, now - 2h);
    (void)tree.DropUnusedLeaves(now);
    ASSERT_EQ(directory.FindChild("file"), nullptr);
    EXPECT_TRUE(Send(RequestLookupJob(session.NewRequest(), InodeOf(directory), "file")));
}

// The server frees its Leaf only when the client forgets it.
TEST_F(MetadataCacheTest, DeletedFileIsForgottenOnTheServer)
{
    auto& held = AddKnown("held", std::filesystem::file_type::regular, Attributes(FileMode, 0, 1));
    tree.GetRoot().RemoveChild("held");
    EXPECT_TRUE(tree.TakeServerForgets(10).empty()) << "the kernel holds it";
    EXPECT_TRUE(KernelForgets({ &held }));

    auto& forgotten = AddKnown("forgotten", std::filesystem::file_type::regular, Attributes(FileMode, 0, 1));
    KernelForgets({ &forgotten });
    tree.GetRoot().RemoveChild("forgotten");
    EXPECT_EQ(tree.TakeServerForgets(10).size(), 1U);
}

// The answer names the file by its address. It was freed when it was deleted
// and forgotten while a block read ahead was on its way.
TEST_F(MetadataCacheTest, DeletedFileLivesUntilItsBlocksArrive)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, DataSize, 1));
    const std::weak_ptr<Leaf> alive = file.weak_from_this();
    ASSERT_TRUE(file.SetInFlight(0));
    ASSERT_TRUE(file.SetInFlight(1));
    tree.GetRoot().RemoveChild("file");
    KernelForgets({ &file });
    ASSERT_FALSE(alive.expired());
    ReceiveBlock(file, 0, false);
    ASSERT_FALSE(alive.expired());
    ReceiveBlock(file, 1, true);
    EXPECT_TRUE(alive.expired());
}

// The server lost notifications: whatever the client knows may be stale. It
// asks again, and drops the data of the files that did change only.
TEST_F(MetadataCacheTest, LostNotificationsMakeTheClientAskAgain)
{
    auto& directory = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 1));
    directory.SetChildrenKnown(true);
    auto& file = tree.GetRoot().AddOrReplaceChild("file", std::filesystem::file_type::regular, DataSize, ServerInode + 1);
    file.AddServerLookup();
    AskAttributes(file, Attributes(FileMode, DataSize, 1));
    ASSERT_TRUE(file.SetInFlight(0));
    ReceiveBlock(file, 0, false);
    // On its way when the notification comes: may be older than the change.
    auto* const late = session.NewRequest();
    directory.InvalidateAttributes();
    ASSERT_TRUE(Send(RequestGetAttrJob(late, InodeOf(directory), RemoteFileId::Invalid)));

    MessageWriter message(UDPQueue::CreateBuffers(1));
    message << MessageType::NotifyInvalAll;
    Receive(NotifyInvalAllJob {}, message);

    ReceiveGetAttr(late, directory, Attributes(DirectoryMode, 0, 1));
    EXPECT_FALSE(directory.GetCachedStat(InodeOf(directory)).has_value());
    EXPECT_FALSE(directory.ChildrenKnown());
    auto* const getattr = session.NewRequest();
    ASSERT_TRUE(Send(RequestGetAttrJob(getattr, InodeOf(file), RemoteFileId::Invalid)));
    EXPECT_TRUE(HasBlock(file, 0));
    ReceiveGetAttr(getattr, file, Attributes(FileMode, DataSize, 1));
    EXPECT_TRUE(HasBlock(file, 0)) << "the file did not change";
    AskAttributes(file, Attributes(FileMode, DataSize, 2));
    EXPECT_FALSE(HasBlock(file, 0)) << "the file changed";
}

#endif // __linux__
