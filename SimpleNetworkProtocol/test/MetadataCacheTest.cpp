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
#include <fcntl.h>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <initializer_list>
#include <linux/fuse.h>
#include <map>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>
#include <utility>
#include <vector>

#ifdef __has_feature
#if __has_feature(address_sanitizer)
#define SNP_LEAK_CHECK
#endif
#endif
#if defined(__SANITIZE_ADDRESS__) && !defined(SNP_LEAK_CHECK)
#define SNP_LEAK_CHECK
#endif
#ifdef SNP_LEAK_CHECK
#include <sanitizer/lsan_interface.h>
#endif

#include "CacheTreeJob.hpp"
#include "FileCache/FuseReadFileJob.hpp"
#include "FileHandle.hpp"
#include "FileSystem/FlushTimesJob.hpp"
#include "FileSystem/NotifyInvalAllJob.hpp"
#include "FileSystem/NotifyInvalEntryJob.hpp"
#include "FileSystem/NotifyInvalInodeJob.hpp"
#include "FileSystem/NotifySessionJob.hpp"
#include "FileSystem/RequestCreateJob.hpp"
#include "FileSystem/RequestFlushJob.hpp"
#include "FileSystem/RequestForgetMultiJob.hpp"
#include "FileSystem/RequestFsyncJob.hpp"
#include "FileSystem/RequestGetAttrJob.hpp"
#include "FileSystem/RequestGetXattrJob.hpp"
#include "FileSystem/RequestLookupJob.hpp"
#include "FileSystem/RequestMknodJob.hpp"
#include "FileSystem/RequestOpenJob.hpp"
#include "FileSystem/RequestReadDirPlusJob.hpp"
#include "FileSystem/RequestReadFileJob.hpp"
#include "FileSystem/RequestReadlinkJob.hpp"
#include "FileSystem/RequestReleaseDirJob.hpp"
#include "FileSystem/RequestReleaseJob.hpp"
#include "FileSystem/RequestRenameJob.hpp"
#include "FileSystem/RequestSetAttrJob.hpp"
#include "FileSystem/RequestSetXattrJob.hpp"
#include "FileSystem/RequestUnlinkJob.hpp"
#include "FileSystem/RequestWriteJob.hpp"
#include "FileSystem/ResponseFsyncInJob.hpp"
#include "FileSystem/ResponseGetAttrInJob.hpp"
#include "FileSystem/ResponseLookupInJob.hpp"
#include "FileSystem/ResponseOpenInJob.hpp"
#include "FileSystem/ResponseReadDirPlusInJob.hpp"
#include "FileSystem/ResponseReadFileInJob.hpp"
#include "FileSystem/ResponseReadlinkInJob.hpp"
#include "FileSystem/ResponseReleaseInJob.hpp"
#include "FileSystem/ResponseRenameInJob.hpp"
#include "FileSystem/ResponseWriteInJob.hpp"
#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "HeaderTypes.hpp"
#include "IClientTaskScheduler.hpp"
#include "IPendingJob.hpp"
#include "Leaf.hpp"
#include "LocalChange.hpp"
#include "LocalChanges.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "PieceStatus.hpp"
#include "RemoteFileHandle.hpp"
#include "RequestLog.hpp"
#include "SharedData.hpp"
#include "UDPQueue.hpp"
#include "WatchEventType.hpp"
#include "Xattr.hpp"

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
using FastTransport::TaskQueue::LocalChange;
using FastTransport::TaskQueue::NotifyInvalAllJob;
using FastTransport::TaskQueue::RequestCreateJob;
using FastTransport::TaskQueue::RequestFlushJob;
using FastTransport::TaskQueue::RequestForgetMultiJob;
using FastTransport::TaskQueue::RequestFsyncJob;
using FastTransport::TaskQueue::RequestGetAttrJob;
using FastTransport::TaskQueue::RequestLog;
using FastTransport::TaskQueue::RequestLookupJob;
using FastTransport::TaskQueue::RequestMknodJob;
using FastTransport::TaskQueue::RequestReadDirPlusJob;
using FastTransport::TaskQueue::RequestRenameJob;
using FastTransport::TaskQueue::RequestSetAttrJob;
using FastTransport::TaskQueue::RequestUnlinkJob;
using FastTransport::TaskQueue::RequestWriteJob;
using FastTransport::TaskQueue::ResponseFsyncInJob;
using FastTransport::TaskQueue::ResponseGetAttrInJob;
using FastTransport::TaskQueue::ResponseInFuseNetworkJob;
using FastTransport::TaskQueue::ResponseLookupInJob;
using FastTransport::TaskQueue::ResponseReadDirPlusInJob;
using FastTransport::TaskQueue::ResponseReadFileInJob;
using FastTransport::TaskQueue::ResponseRenameInJob;
using FastTransport::TaskQueue::ResponseWriteInJob;

constexpr mode_t FileMode = S_IFREG | 0644; // NOLINT(bugprone-signed-bitwise)
constexpr mode_t DirectoryMode = S_IFDIR | 0755; // NOLINT(bugprone-signed-bitwise)
constexpr std::uint64_t ServerInode = 7;
constexpr uid_t Caller = 1000;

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
        if (socketpair(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0, sockets.data()) != 0) { // NOLINT(bugprone-signed-bitwise)
            throw std::runtime_error("socketpair failed");
        }
        _kernel = sockets[0];
        if (MountDescriptor(_session, sockets[1]) != 0) {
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
        // libfuse does not free the requests nobody replied to.
        Replies();
        for (const auto& [unique, request] : _waiting) {
            fuse_reply_none(request);
        }
        fuse_session_destroy(_session);
        close(_kernel);
    }

    fuse_req_t NewRequest()
    {
        auto* const request = NewRequestWithoutReply();
        _waiting.emplace(_unique, request);
        return request;
    }
    // For a job that frees it with fuse_reply_none.
    fuse_req_t NewRequestWithoutReply()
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
        while ((size = recv(_kernel, reply.data(), reply.size(), MSG_DONTWAIT | MSG_TRUNC)) > 0) { // NOLINT(bugprone-signed-bitwise)
            _replies++;
            _lastReply = reply;
            fuse_out_header header {};
            std::memcpy(&header, reply.data(), sizeof(header));
            _waiting.erase(header.unique);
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
    // The last reply, to an open.
    [[nodiscard]] fuse_open_out LastOpen() const
    {
        fuse_open_out opened {};
        std::memcpy(&opened, std::span(_lastReply).subspan(sizeof(fuse_out_header)).data(), sizeof(opened));
        return opened;
    }
    // The last reply, to a create.
    [[nodiscard]] fuse_open_out LastCreated() const
    {
        fuse_open_out opened {};
        std::memcpy(&opened, std::span(_lastReply).subspan(sizeof(fuse_out_header) + sizeof(fuse_entry_out)).data(), sizeof(opened));
        return opened;
    }
    // The last reply, to a lookup.
    [[nodiscard]] fuse_entry_out LastEntry() const
    {
        fuse_entry_out entry {};
        std::memcpy(&entry, std::span(_lastReply).subspan(sizeof(fuse_out_header)).data(), sizeof(entry));
        return entry;
    }

private:
    static int MountDescriptor(fuse_session* session, int descriptor)
    {
#ifdef SNP_LEAK_CHECK
        // libfuse 3.18 copies the name of the mount point and forgets the copy
        // if it is a descriptor.
        const __lsan::ScopedDisabler disabler;
#endif
        return fuse_session_mount(session, ("/dev/fd/" + std::to_string(descriptor)).c_str());
    }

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
    std::map<std::uint64_t, fuse_req_t> _waiting; // without a reply yet
    int _kernel = -1;
    int _replies = 0;
    std::size_t _lastReplySize = 0;
    std::array<std::byte, 4096> _lastReply {};
};

// NOLINTBEGIN(cppcoreguidelines-rvalue-reference-param-not-moved)
class ClientScheduler : public FastTransport::TaskQueue::IClientTaskScheduler { // NOLINT(fuchsia-multiple-inheritance,misc-multiple-inheritance)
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

IPacket::List PacketsOf(FuseNetworkJob& job)
{
    auto packets = job.TakePackets();
    return packets.empty() ? UDPQueue::CreateBuffers(job.GetWriterPacketsNeeded() + 1) : std::move(packets);
}

class MetadataCacheTest : public testing::Test {
protected:
    // Whether an fsync of the file goes ahead of the other requests, and with which.
    std::optional<std::vector<std::uint64_t>> Sync(RequestLog& log, const Leaf& leaf)
    {
        FileHandle handle;
        auto& pending = scheduler.GetPendingSyncs();
        RequestFsyncJob job(pending, pending.Add(session.NewRequest()), InodeOf(leaf), &handle, false);
        const auto requestId = SendLogged(log, job);
        // It would wait like any other request.
        log.Answered(requestId);
        for (auto* const request : pending.TakeAll()) {
            fuse_reply_err(request, EIO);
        }
        return job.Overtakes() ? std::optional(job.TakeNeededRequests()) : std::nullopt;
    }
    std::uint64_t SendLogged(RequestLog& log, FuseNetworkJob& job)
    {
        job.AttachTree(tree);
        job.AttachRequests(log);
        const auto requestId = log.NextId();
        job.SetRequestId(requestId);
        job.SetLog([&](MessageWriter& message) { log.Add(message, job.TakeChange(), {}, nullptr, job.Overtakes()); });
        MessageWriter writer(PacketsOf(job));
        job.ExecuteMain({}, writer);
        job.LogRequest(writer);
        return requestId;
    }

    // Runs a request job as the main queue does. Returns whether it sent a
    // message to the server.
    bool Send(FuseNetworkJob&& job) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
    {
        job.AttachTree(tree);
        MessageWriter writer(PacketsOf(job));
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
        message << attr.st_mode << attr.st_nlink << attr.st_size << attr.st_uid << attr.st_gid << attr.st_mtim << attr.st_atim << attr.st_ctim << attr.st_rdev;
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
        ReceiveReadDirPlus(name, attr, 0);
    }
    void ReceiveReadDirPlus(const std::string& name, const struct stat& attr, std::uint32_t flags)
    {
        fuse_direntplus entry {};
        entry.entry_out.nodeid = ServerInode;
        entry.entry_out.attr.flags = flags;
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

    // The server answers the client's hello: from now on names may be changed
    // without waiting for it.
    void ReceiveSession(uid_t uid, mode_t rootMode)
    {
        MessageWriter message(UDPQueue::CreateBuffers(2));
        message << std::string("boot") << std::uint64_t { 0 } << std::uint64_t { 0 } << uid << gid_t { 0 } << rootMode << std::uint64_t { 2 } << std::uint64_t { 1 };
        Receive(FastTransport::TaskQueue::NotifySessionJob {}, message);
    }

    // Runs a request that changes the tree. Returns what the client did itself.
    LocalChange Change(FuseNetworkJob&& job) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
    {
        EXPECT_TRUE(Send(std::move(job))) << "the server gets every change";
        return job.TakeChange(); // NOLINT(bugprone-use-after-move,hicpp-invalid-access-moved): Send leaves it
    }
    LocalChange MakeDirectory(fuse_ino_t parent, const std::string& name)
    {
        return Change(RequestMknodJob(session.NewRequest(), parent, std::string(name), { .mode = DirectoryMode, .rdev = 0, .uid = Caller, .gid = Caller }, std::string()));
    }
    LocalChange CreateFile(fuse_ino_t parent, const std::string& name)
    {
        fuse_file_info fileInfo {};
        fileInfo.flags = O_RDWR | O_CREAT; // NOLINT(bugprone-signed-bitwise)
        auto change = Change(RequestCreateJob(session.NewRequest(), parent, std::string(name), fileInfo, { .mode = FileMode, .uid = Caller, .gid = Caller }));
        session.Replies();
        if (!change.Empty()) {
            const auto* const handle = reinterpret_cast<const FileHandle*>(session.LastCreated().fh); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
            EXPECT_TRUE(tree.GetOpenFiles().contains(handle->remoteFile));
        }
        return change;
    }
    LocalChange Rename(fuse_ino_t parent, const std::string& name, fuse_ino_t newParent, const std::string& newName, std::uint32_t flags)
    {
        return Change(RequestRenameJob(session.NewRequest(), { .parent = parent, .name = name, .newParent = newParent, .newName = newName }, flags));
    }
    LocalChange Remove(fuse_ino_t parent, const std::string& name, bool directory)
    {
        return Change(RequestUnlinkJob(session.NewRequest(), parent, std::string(name), directory));
    }

    void ReceiveAnswer(ResponseInFuseNetworkJob&& job, LocalChange&& change, MessageWriter& message) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
    {
        job.SetChange(std::move(change));
        Receive(std::move(job), message);
    }
    // The answer to a mkdir or a create the client did not wait for.
    void ReceiveMade(LocalChange&& change, int error, std::uint64_t serverInode, const struct stat& attr)
    {
        MessageWriter message(UDPQueue::CreateBuffers(2));
        message << static_cast<fuse_req_t>(nullptr) << static_cast<fuse_ino_t>(FUSE_ROOT_ID) << change.name << error;
        if (error == 0) {
            message << static_cast<fuse_ino_t>(serverInode);
            WriteAttributes(message, attr);
        }
        ReceiveAnswer(ResponseLookupInJob(ResponseLookupInJob::NotFound::Error), std::move(change), message);
    }
    void ReceiveRenamed(LocalChange&& change, int error)
    {
        MessageWriter message(UDPQueue::CreateBuffers(2));
        message << static_cast<fuse_req_t>(nullptr) << static_cast<fuse_ino_t>(FUSE_ROOT_ID) << change.name << static_cast<fuse_ino_t>(FUSE_ROOT_ID) << change.newName << std::uint32_t { 0 } << error;
        ReceiveAnswer(ResponseRenameInJob {}, std::move(change), message);
    }
    // Whether a lookup is answered without the server, with an error.
    bool IsMissing(fuse_ino_t parent, const std::string& name)
    {
        const int before = session.Replies();
        const bool asked = Send(RequestLookupJob(session.NewRequest(), parent, std::string(name)));
        return !asked && session.Replies() == before + 1 && session.LastEntry().nodeid == 0;
    }

    // One lookup of each. Returns whether the server was told.
    bool KernelForgets(std::initializer_list<const Leaf*> leaves)
    {
        std::vector<fuse_forget_data> forgets;
        for (const auto* leaf : leaves) {
            forgets.push_back({ .ino = InodeOf(*leaf), .nlookup = 1 });
        }
        return Send(RequestForgetMultiJob(session.NewRequestWithoutReply(), forgets));
    }

    struct Opened {
        bool answered; // before the server
        std::uint32_t flags; // FOPEN_*
        fuse_req_t request; // sent to the server
        RemoteFileId remoteFile;
    } __attribute__((aligned(32)));

    Opened Open(const Leaf& leaf, int flags)
    {
        const int before = session.Replies();
        fuse_file_info fileInfo {};
        fileInfo.flags = flags;
        EXPECT_TRUE(Send(FastTransport::TaskQueue::RequestOpenJob(session.NewRequest(), InodeOf(leaf), &fileInfo)));
        Opened opened { .answered = session.Replies() > before, .flags = 0, .request = nullptr, .remoteFile = RemoteFileId::Invalid };
        MessageReader reader(std::move(sent));
        MessageType type {};
        std::uint64_t inode = 0;
        reader >> type >> opened.request >> inode >> fileInfo >> opened.remoteFile;
        EXPECT_EQ(type, MessageType::RequestOpen);
        EXPECT_EQ(inode, leaf.GetServerInode());
        if (opened.answered) {
            EXPECT_EQ(session.LastError(), 0);
            opened.flags = session.LastOpen().open_flags;
            const auto* const handle = reinterpret_cast<const FileHandle*>(session.LastOpen().fh); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
            EXPECT_EQ(handle->remoteFile, opened.remoteFile);
            EXPECT_EQ(handle->failedWritesSeen, leaf.GetFailedWrites());
        }
        return opened;
    }

    // An entry the client got from the server before the test begins.
    Leaf& AddKnown(const std::string& name, std::filesystem::file_type type, const struct stat& attr)
    {
        // The first file has ServerInode; the same for another would make it a link.
        const auto there = tree.GetRoot().FindChild(name);
        auto inode = ServerInode;
        if (there != nullptr) {
            inode = there->GetServerInode();
        } else if (tree.FindLeafByServerInode(ServerInode) != nullptr) {
            inode = ++_lastInode;
        }
        auto& leaf = tree.GetRoot().AddOrReplaceChild(std::filesystem::path(name), type, static_cast<std::uintmax_t>(attr.st_size), inode);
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

private:
    std::uint64_t _lastInode = ServerInode + 1000;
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

// `ls -l` asks for the extended attributes of each file it lists: that was a
// round trip per file.
TEST_F(MetadataCacheTest, ListedFileWithoutXattrsIsNotAskedAbout)
{
    using FastTransport::TaskQueue::NoXattrsFlag;
    using FastTransport::TaskQueue::RequestGetXattrJob;
    using FastTransport::TaskQueue::RequestSetXattrJob;
    const auto attributes = Attributes(FileMode, 100, 1);
    auto& file = AddKnown("file", std::filesystem::file_type::regular, attributes);
    const auto asks = [&](const char* name) { return Send(RequestGetXattrJob(session.NewRequest(), InodeOf(file), name, 100, true)); };
    EXPECT_TRUE(asks("")) << "nothing is known";
    ReceiveReadDirPlus("file", attributes);
    EXPECT_TRUE(asks("")) << "it has some";

    ReceiveReadDirPlus("file", attributes, NoXattrsFlag);
    EXPECT_FALSE(asks(""));
    EXPECT_FALSE(asks("user.a"));
    EXPECT_GE(session.Replies(), 2);

    // As a notification of someone else's change does.
    file.InvalidateAttributes();
    EXPECT_TRUE(asks(""));

    ReceiveReadDirPlus("file", attributes, NoXattrsFlag);
    EXPECT_TRUE(Send(RequestSetXattrJob(session.NewRequest(), InodeOf(file), "user.a", "value", 0)));
    EXPECT_TRUE(asks("user.a")) << "the client's own change";

    ReceiveReadDirPlus("file", attributes, NoXattrsFlag);
    EXPECT_FALSE(asks("user.a"));
    tree.SetMetadataLifetime(0ms);
    EXPECT_TRUE(asks("user.a"));
}

// Regression: the client's time was finer than that of file systems. The mtime
// it gave a new file was later than the ctime the server's file system set.
TEST_F(MetadataCacheTest, TimesAreNotAheadOfTheFileSystem)
{
    constexpr int Times = 1000;
    int ahead = 0;
    for (int i = 0; i < Times; ++i) {
        const timespec now = FastTransport::TaskQueue::LocalChanges::Now();
        timespec later {};
        clock_gettime(CLOCK_REALTIME_COARSE, &later);
        if (std::pair(later.tv_sec, later.tv_nsec) < std::pair(now.tv_sec, now.tv_nsec)) {
            ++ahead;
        }
    }
    EXPECT_EQ(ahead, 0);
}

TEST_F(MetadataCacheTest, TargetOfALinkIsKept)
{
    using FastTransport::TaskQueue::RequestReadlinkJob;
    using FastTransport::TaskQueue::ResponseReadlinkInJob;
    auto attributes = Attributes(S_IFLNK | 0777, 6, 1); // NOLINT(bugprone-signed-bitwise)
    auto& link = AddKnown("link", std::filesystem::file_type::symlink, attributes);
    const auto asks = [&] { return Send(RequestReadlinkJob(session.NewRequest(), InodeOf(link))); };
    const auto learn = [&] {
        auto* const request = session.NewRequest();
        EXPECT_TRUE(Send(RequestReadlinkJob(request, InodeOf(link))));
        MessageWriter message(UDPQueue::CreateBuffers(2));
        message << request << InodeOf(link) << 0 << std::string("target");
        Receive(ResponseReadlinkInJob {}, message);
        EXPECT_GE(session.Replies(), 1);
    };
    learn();
    EXPECT_FALSE(asks());

    link.UpdateAttributes(attributes);
    EXPECT_FALSE(asks()) << "the same link";
    attributes.st_mtim.tv_sec = 2;
    link.UpdateAttributes(attributes);
    EXPECT_TRUE(asks()) << "another link has the name";

    learn();
    link.InvalidateAttributes();
    EXPECT_TRUE(asks());

    link.UpdateAttributes(attributes);
    learn();
    tree.SetMetadataLifetime(0ms);
    EXPECT_TRUE(asks());
}

// Regression: the root's were always asked from the server. With default_permissions
// the kernel needs them for any path, so without the server nothing worked.
TEST_F(MetadataCacheTest, AttributesOfTheRootAreKept)
{
    const auto asks = [this] { return Send(RequestGetAttrJob(session.NewRequest(), FUSE_ROOT_ID, RemoteFileId::Invalid)); };
    auto known = Attributes(DirectoryMode, 0, 1);
    EXPECT_TRUE(asks());
    tree.GetRoot().UpdateAttributes(known);
    EXPECT_FALSE(asks());
    EXPECT_GE(session.Replies(), 1);

    // The client changes the directory, and does not know how it will look.
    EXPECT_TRUE(Send(RequestMknodJob(session.NewRequest(), FUSE_ROOT_ID, "fifo", { .mode = S_IFIFO | 0600, .rdev = 0, .uid = Caller, .gid = Caller }, std::string()))); // NOLINT(bugprone-signed-bitwise)
    EXPECT_TRUE(asks());
    tree.GetRoot().UpdateAttributes(known);
    EXPECT_TRUE(Send(RequestUnlinkJob(session.NewRequest(), FUSE_ROOT_ID, "fifo", false)));
    EXPECT_TRUE(asks());
}

// The kernel's times are answered from the cached attributes too: with
// expired ones they go to the server.
TEST_F(MetadataCacheTest, TimesOfAFileWithExpiredAttributesGoToTheServer)
{
    const auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    const auto times = Attributes(FileMode, 100, 2);
    constexpr int KernelTimes = FUSE_SET_ATTR_MTIME | FUSE_SET_ATTR_CTIME; // NOLINT(bugprone-signed-bitwise)

    EXPECT_FALSE(Send(RequestSetAttrJob(session.NewRequest(), InodeOf(file), times, KernelTimes, RemoteFileId::Invalid, nullptr)));
    tree.SetMetadataLifetime(0ms);
    EXPECT_TRUE(Send(RequestSetAttrJob(session.NewRequest(), InodeOf(file), times, KernelTimes, RemoteFileId::Invalid, nullptr)));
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
    ASSERT_TRUE(Send(RequestWriteJob(scheduler, write, InodeOf(file), RemoteFileId::Invalid, 0, FastTransport::Test::MakeWriteData(5000))));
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
        ASSERT_TRUE(Send(RequestWriteJob(scheduler, session.NewRequest(), InodeOf(file), RemoteFileId::Invalid, offset, FastTransport::Test::MakeWriteData(100))));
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
        const auto syncId = scheduler.GetPendingSyncs().Add(request);
        EXPECT_TRUE(Send(RequestFsyncJob(scheduler.GetPendingSyncs(), syncId, InodeOf(file), &handle, false)));
        MessageWriter message(UDPQueue::CreateBuffers(2));
        message << syncId << InodeOf(file) << &handle << 0;
        Receive(ResponseFsyncInJob {}, message);
        session.Replies();
        return session.LastError();
    };
    ASSERT_TRUE(Send(RequestWriteJob(scheduler, session.NewRequest(), InodeOf(file), RemoteFileId::Invalid, 0, FastTransport::Test::MakeWriteData(10))));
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

// Only changes of the file itself are done ahead of other requests.
TEST_F(MetadataCacheTest, FsyncTakesItsOwnChangesAlong)
{
    RequestLog log;
    const auto attributes = Attributes(FileMode, 100, 1);
    auto& other = AddKnown("other", std::filesystem::file_type::regular, attributes);
    auto& file = AddKnown("file", std::filesystem::file_type::regular, attributes);
    const auto write = [&](Leaf& leaf) {
        RequestWriteJob job(scheduler, session.NewRequest(), InodeOf(leaf), RemoteFileId::Invalid, 0, FastTransport::Test::MakeWriteData(10));
        const auto request = SendLogged(log, job);
        scheduler.RunCacheTreeJobs(tree);
        return request;
    };
    using Needed = std::vector<std::uint64_t>;
    EXPECT_EQ(Sync(log, file), std::nullopt) << "the server knows nothing of the client yet";
    tree.GetRequestOrder().NoteDone(log.GetLastId());

    const auto own = write(file);
    EXPECT_EQ(Sync(log, file), std::nullopt) << "there is nothing to overtake";
    const auto first = write(other);
    EXPECT_EQ(Sync(log, file), std::nullopt) << "nothing before the write";
    const auto second = write(file);
    EXPECT_EQ(Sync(log, file), (Needed { own, second }));
    log.Answered(own);
    EXPECT_EQ(Sync(log, file), Needed { second });
    log.Answered(second);
    EXPECT_EQ(Sync(log, file), Needed {});
    EXPECT_EQ(Sync(log, other), std::nullopt);
    log.Answered(first);

    // Another name of the file may have changes too.
    auto twoNames = attributes;
    twoNames.st_nlink = 2;
    auto& linked = AddKnown("linked", std::filesystem::file_type::regular, twoNames);
    write(other);
    write(linked);
    EXPECT_EQ(Sync(log, linked), std::nullopt);

    // After a change of its name everything keeps its order.
    write(file);
    EXPECT_NE(Sync(log, file), std::nullopt);
    RequestRenameJob rename(session.NewRequest(), { .parent = FUSE_ROOT_ID, .name = "file", .newParent = FUSE_ROOT_ID, .newName = "new" }, 0);
    SendLogged(log, rename);
    EXPECT_EQ(Sync(log, file), std::nullopt);
}

// The client gave up waiting for the server (ClientTaskScheduler). An answer
// that comes later finds the handle closed and another request in its place.
TEST_F(MetadataCacheTest, FsyncIsAnsweredOnce)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    FileHandle handle;
    auto& pending = scheduler.GetPendingSyncs();
    const auto sent = pending.Add(session.NewRequest());
    const auto queued = pending.Add(session.NewRequest());
    EXPECT_TRUE(Send(RequestFsyncJob(pending, sent, InodeOf(file), &handle, false)));

    for (auto* const request : pending.TakeAll()) {
        fuse_reply_err(request, EIO);
    }
    EXPECT_EQ(session.Replies(), 2);

    EXPECT_FALSE(Send(RequestFsyncJob(pending, queued, InodeOf(file), nullptr, false))) << "nobody waits for it any more";
    MessageWriter message(UDPQueue::CreateBuffers(2));
    message << sent << InodeOf(file) << static_cast<FileHandle*>(nullptr) << 0;
    Receive(ResponseFsyncInJob {}, message);
    EXPECT_EQ(session.Replies(), 2);
}

// The server's system went down with writes it had answered but not written to
// its disk. A server that was only started anew has lost nothing.
TEST_F(MetadataCacheTest, UnsyncedWritesAreLostWithTheServersSystem)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    auto& synced = AddKnown("synced", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    FileHandle handle;
    auto& pending = scheduler.GetPendingSyncs();
    const auto boot = [&](const std::string& bootId) {
        MessageWriter message(UDPQueue::CreateBuffers(2));
        message << bootId << std::uint64_t { 0 } << std::uint64_t { 0 } << uid_t { 0 } << gid_t { 0 } << DirectoryMode << std::uint64_t { 2 } << std::uint64_t { 1 };
        Receive(FastTransport::TaskQueue::NotifySessionJob {}, message);
    };
    const auto write = [&](Leaf& leaf, std::uint64_t writeId) {
        EXPECT_TRUE(Send(RequestWriteJob(scheduler, session.NewRequest(), InodeOf(leaf), RemoteFileId::Invalid, 0, FastTransport::Test::MakeWriteData(10))));
        ReceiveWritten(writeId, 0, 100, 2);
    };
    const auto answerSync = [&](Leaf& leaf, std::uint64_t syncId) {
        MessageWriter message(UDPQueue::CreateBuffers(2));
        message << syncId << InodeOf(leaf) << &handle << 0;
        Receive(ResponseFsyncInJob {}, message);
    };
    boot("first");
    write(file, 1);
    write(synced, 2);
    auto syncId = pending.Add(session.NewRequest());
    EXPECT_TRUE(Send(RequestFsyncJob(pending, syncId, InodeOf(synced), &handle, false)));
    answerSync(synced, syncId);
    syncId = pending.Add(session.NewRequest());
    EXPECT_TRUE(Send(RequestFsyncJob(pending, syncId, InodeOf(file), &handle, false)));
    write(file, 3); // after the fsync was sent: not covered
    answerSync(file, syncId);

    boot("first");
    EXPECT_EQ(file.GetFailedWrites(), 0U);
    boot("second");
    EXPECT_EQ(file.GetFailedWrites(), 1U);
    EXPECT_EQ(synced.GetFailedWrites(), 0U);
    boot("third");
    EXPECT_EQ(file.GetFailedWrites(), 1U) << "reported once";
}

// With no unsynced bytes allowed the write itself gets the server's error.
TEST_F(MetadataCacheTest, SynchronousWriteGetsTheError)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    tree.GetUnsyncedChanges().SetLimit(0);
    ASSERT_TRUE(Send(RequestWriteJob(scheduler, session.NewRequest(), InodeOf(file), RemoteFileId::Invalid, 0, FastTransport::Test::MakeWriteData(10))));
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
    ASSERT_TRUE(Send(RequestWriteJob(scheduler, session.NewRequest(), InodeOf(file), RemoteFileId::Invalid, 0, FastTransport::Test::MakeWriteData(10))));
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
    ASSERT_TRUE(Send(RequestSetAttrJob(truncate, InodeOf(file), Attributes(FileMode, Size, 1), FUSE_SET_ATTR_SIZE, RemoteFileId::Invalid, nullptr)));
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
    ASSERT_TRUE(Send(RequestSetAttrJob(truncate, InodeOf(file), Attributes(FileMode, Size, 1), FUSE_SET_ATTR_SIZE, RemoteFileId::Invalid, nullptr)));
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
    ASSERT_TRUE(Send(RequestWriteJob(scheduler, write, InodeOf(file), RemoteFileId::Invalid, 2 * Leaf::BlockSize, FastTransport::Test::MakeWriteData(Length))));
    MessageWriter message(UDPQueue::CreateBuffers(2));
    message << std::uint64_t { 1 } << 0 << DataSize << timespec { .tv_sec = 5, .tv_nsec = 7 };
    Receive(ResponseWriteInJob {}, message);
    auto written = Attributes(FileMode, DataSize, 5);
    written.st_mtim.tv_nsec = 7;
    AskAttributes(file, written);
    EXPECT_TRUE(HasBlock(file, 0)) << "write";

    // touch
    auto* const touch = session.NewRequest();
    ASSERT_TRUE(Send(RequestSetAttrJob(touch, InodeOf(file), Attributes(FileMode, DataSize, 3), FUSE_SET_ATTR_MTIME, RemoteFileId::Invalid, nullptr)));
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
    ASSERT_TRUE(Send(RequestWriteJob(scheduler, write, InodeOf(file), RemoteFileId::Invalid, DataSize, FastTransport::Test::MakeWriteData(Length))));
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

// Every open waited for the server, one round trip even for a cached file.
TEST_F(MetadataCacheTest, KnownFileIsOpenedWithoutWaiting)
{
    const auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));

    const auto reader = Open(file, O_RDONLY);
    EXPECT_TRUE(reader.answered);
    EXPECT_EQ(reader.request, nullptr) << "the server must not answer a request that has its reply";
    EXPECT_NE(reader.flags & FOPEN_KEEP_CACHE, 0U);
    EXPECT_NE(reader.flags & FOPEN_NOFLUSH, 0U);

    const auto writer = Open(file, O_RDWR);
    EXPECT_TRUE(writer.answered);
    EXPECT_EQ(writer.flags & FOPEN_NOFLUSH, 0U) << "close reports failed writes";
    EXPECT_NE(writer.remoteFile, reader.remoteFile);
    EXPECT_NE(static_cast<std::uint64_t>(writer.remoteFile) & FastTransport::FileSystem::ClientFileIdBit, 0U);
}

// The server may have freed its Leaf, or the name is another file's now.
TEST_F(MetadataCacheTest, UnknownOrDeletedFileIsOpenedByTheServer)
{
    const auto& unknown = tree.GetRoot().AddOrReplaceChild("unknown", std::filesystem::file_type::regular, 1, ServerInode + 1);
    const auto opened = Open(unknown, O_RDONLY);
    EXPECT_FALSE(opened.answered);
    EXPECT_NE(opened.request, nullptr);
    EXPECT_EQ(opened.remoteFile, RemoteFileId::Invalid);

    const auto deleted = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1)).shared_from_this();
    tree.GetRoot().RemoveChild("file");
    EXPECT_FALSE(Open(*deleted, O_RDONLY).answered);
}

// The kernel keeps its pages over an open unless the data is someone else's.
TEST_F(MetadataCacheTest, OpenAfterAForeignChangeDropsTheKernelsPages)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    const auto keeps = [&] { return (Open(file, O_RDONLY).flags & FOPEN_KEEP_CACHE) != 0; };
    AskAttributes(file, Attributes(FileMode, 100, 1));
    EXPECT_TRUE(keeps());

    AskAttributes(file, Attributes(FileMode, 100, 2));
    EXPECT_FALSE(keeps()) << "another mtime";
    EXPECT_TRUE(keeps()) << "that open has dropped them";

    MessageWriter message(UDPQueue::CreateBuffers(2));
    message << ServerInode;
    Receive(FastTransport::TaskQueue::NotifyInvalInodeJob {}, message);
    EXPECT_FALSE(keeps()) << "a notification";

    ASSERT_TRUE(Send(RequestWriteJob(scheduler, session.NewRequest(), InodeOf(file), RemoteFileId::Invalid, 0, FastTransport::Test::MakeWriteData(10))));
    ReceiveWritten(1, 0, 100, 3);
    AskAttributes(file, Attributes(FileMode, 100, 3));
    EXPECT_TRUE(keeps()) << "an own write";
    ASSERT_TRUE(Send(RequestWriteJob(scheduler, session.NewRequest(), InodeOf(file), RemoteFileId::Invalid, 0, FastTransport::Test::MakeWriteData(10))));
    ReceiveWritten(2, ENOSPC, 0, 0);
    EXPECT_FALSE(keeps()) << "the kernel has bytes the server refused";
}

// After one refused open the next ones fail in open itself.
TEST_F(MetadataCacheTest, RefusedOpenMakesLaterOnesWait)
{
    const auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    ASSERT_TRUE(Open(file, O_RDONLY).answered);
    const int replies = session.Replies();
    MessageWriter refused(UDPQueue::CreateBuffers(2));
    refused << static_cast<fuse_req_t>(nullptr) << EACCES << ServerInode;
    Receive(FastTransport::TaskQueue::ResponseOpenInJob {}, refused);
    EXPECT_EQ(session.Replies(), replies) << "nobody waits for this answer";

    const auto opened = Open(file, O_RDONLY);
    ASSERT_FALSE(opened.answered);
    MessageWriter answer(UDPQueue::CreateBuffers(2));
    answer << opened.request << EACCES;
    Receive(FastTransport::TaskQueue::ResponseOpenInJob {}, answer);
    EXPECT_EQ(session.Replies(), replies + 1);
    EXPECT_EQ(session.LastError(), -EACCES);
}

// The fetches of all readers together must leave packets for other replies.
TEST_F(MetadataCacheTest, ReadAheadStopsAtTheLimitOfFetches)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 1000 * Leaf::BlockSize, 1));
    const auto read = [&](std::size_t block) {
        FuseReadFileJob(session.NewRequest(), InodeOf(file), 4096, static_cast<off_t>(block) * Leaf::BlockSize, RemoteFileId::Invalid).ExecuteCachedTree(scheduler, {}, tree);
    };
    read(0);
    EXPECT_EQ(tree.GetFetches(), 1 + static_cast<int>(Leaf::MinReadAhead));
    for (std::size_t block = 1; block < 150; ++block) {
        read(block);
    }
    EXPECT_EQ(file.GetReadAhead(), 4 * Leaf::MinReadAhead);
    EXPECT_EQ(tree.GetFetches(), FileTree::MaxFetches);

    ReceiveBlock(file, 0, false);
    EXPECT_EQ(tree.GetFetches(), FileTree::MaxFetches - 1) << "an answered fetch makes room";
    file.CancelAllPendingJobs();
}

// A new directory and a file in it, before the server knows of either.
TEST_F(MetadataCacheTest, FilesAreCreatedWithoutTheServer)
{
    ReceiveSession(0, DirectoryMode);
    tree.GetRoot().SetChildrenKnown(true);
    auto directory = MakeDirectory(FUSE_ROOT_ID, "dir");
    ASSERT_FALSE(directory.Empty());
    EXPECT_EQ(session.Replies(), 1);
    EXPECT_EQ(session.LastEntry().attr.mode, DirectoryMode);
    EXPECT_EQ(session.LastEntry().attr.uid, Caller);
    EXPECT_EQ(session.LastEntry().attr.nlink, 2U);
    const auto& dir = *directory.leaf;
    EXPECT_EQ(session.LastEntry().nodeid, InodeOf(dir));

    auto created = CreateFile(InodeOf(dir), "file");
    ASSERT_FALSE(created.Empty());
    const auto& file = *created.leaf;
    EXPECT_NE(file.GetServerInode(), dir.GetServerInode());
    EXPECT_TRUE(IsMissing(InodeOf(dir), "other")) << "a new directory holds only what the client made";
    EXPECT_TRUE(file.GetCachedStat(InodeOf(file)));
    EXPECT_TRUE(CreateFile(InodeOf(dir), "file").Empty()) << "the name is taken";
    EXPECT_FALSE(tree.GetUnsyncedChanges().CanAddOther() && !tree.IsNameChanging(dir, "file"));

    const auto fileInode = file.GetServerInode();
    ReceiveMade(std::move(directory), 0, dir.GetServerInode(), Attributes(DirectoryMode, 0, 1));
    ReceiveMade(std::move(created), 0, fileInode, Attributes(FileMode, 0, 5));
    EXPECT_FALSE(tree.IsNameChanging(dir, "file"));
    EXPECT_EQ(file.GetServerInode(), fileInode);
    const auto known = file.GetCachedStat(InodeOf(file));
    ASSERT_TRUE(known);
    EXPECT_EQ(known->st_mtim.tv_sec, 5) << "as the server has it"; // NOLINT(bugprone-unchecked-optional-access)
}

// Without all the client has to know, the server decides.
TEST_F(MetadataCacheTest, UnsureCreatesWaitForTheServer)
{
    tree.GetRoot().SetChildrenKnown(true);
    EXPECT_TRUE(MakeDirectory(FUSE_ROOT_ID, "a").Empty()) << "whose files the server makes is not known";
    ReceiveSession(0, DirectoryMode | S_ISGID); // NOLINT(bugprone-signed-bitwise)
    EXPECT_TRUE(MakeDirectory(FUSE_ROOT_ID, "a").Empty()) << "the group of the directory";
    ReceiveSession(0, DirectoryMode);
    tree.GetRoot().SetChildrenKnown(false);
    EXPECT_TRUE(MakeDirectory(FUSE_ROOT_ID, "a").Empty()) << "the name may be taken";
    EXPECT_EQ(session.Replies(), 0);
    tree.GetRoot().NoteMissing("a");
    EXPECT_TRUE(MakeDirectory(FUSE_ROOT_ID, std::string(300, 'x')).Empty());
    tree.GetUnsyncedChanges().SetLimit(0);
    EXPECT_TRUE(MakeDirectory(FUSE_ROOT_ID, "a").Empty()) << "synchronous";
    tree.GetUnsyncedChanges().SetLimit(1000);
    EXPECT_FALSE(MakeDirectory(FUSE_ROOT_ID, "a").Empty());
}

TEST_F(MetadataCacheTest, NewFilesBelongToTheServersUser)
{
    constexpr uid_t ServerUser = 33;
    ReceiveSession(ServerUser, DirectoryMode);
    tree.GetRoot().SetChildrenKnown(true);
    ASSERT_FALSE(MakeDirectory(FUSE_ROOT_ID, "dir").Empty());
    session.Replies();
    EXPECT_EQ(session.LastEntry().attr.uid, ServerUser);
}

// The application was told that the file is there. It hears of the error from
// fsync or close, of the file or the directory.
TEST_F(MetadataCacheTest, RefusedCreateIsReportedLater)
{
    ReceiveSession(0, DirectoryMode);
    tree.GetRoot().SetChildrenKnown(true);
    auto created = CreateFile(FUSE_ROOT_ID, "file");
    ASSERT_FALSE(created.Empty());
    const auto file = created.leaf;
    ReceiveMade(std::move(created), ENOSPC, 0, {});
    EXPECT_EQ(file->GetFailedWrites(), 1U);
    EXPECT_EQ(tree.GetRoot().GetFailedWrites(), 1U);
    EXPECT_EQ(tree.GetRoot().FindChild("file"), nullptr);
    EXPECT_FALSE(IsMissing(FUSE_ROOT_ID, "file")) << "the server knows";
}

// Someone else made the file first: both have the one file, and the server's
// data is read where the client wrote none.
TEST_F(MetadataCacheTest, FileCreatedTwiceIsOneFile)
{
    ReceiveSession(0, DirectoryMode);
    tree.GetRoot().SetChildrenKnown(true);
    auto created = CreateFile(FUSE_ROOT_ID, "file");
    ASSERT_FALSE(created.Empty());
    const auto file = created.leaf;
    ReceiveMade(std::move(created), 0, ServerInode, Attributes(FileMode, 100, 5));
    EXPECT_EQ(file->GetServerInode(), ServerInode);
    EXPECT_EQ(tree.FindLeafByServerInode(ServerInode), file);
    ASSERT_EQ(tree.GetOpenFiles().size(), 1U);
    EXPECT_EQ(tree.GetOpenFiles().begin()->second.serverInode, ServerInode);
    EXPECT_EQ(file->GetSize(), 100U);
    EXPECT_FALSE(file->GetCachedStat(InodeOf(*file))) << "asked again";
    EXPECT_EQ(file->GetFailedWrites(), 0U);
}

TEST_F(MetadataCacheTest, RenameWithoutTheServer)
{
    ReceiveSession(0, DirectoryMode);
    auto& root = tree.GetRoot();
    AddKnown("old", std::filesystem::file_type::regular, Attributes(FileMode, 10, 1));
    EXPECT_TRUE(Rename(FUSE_ROOT_ID, "old", FUSE_ROOT_ID, "new", 0).Empty()) << "what is replaced is not known";
    EXPECT_EQ(session.Replies(), 0);

    AddKnown("old", std::filesystem::file_type::regular, Attributes(FileMode, 10, 1));
    root.SetChildrenKnown(true);
    const auto file = root.FindChild("old");
    auto change = Rename(FUSE_ROOT_ID, "old", FUSE_ROOT_ID, "new", 0);
    ASSERT_FALSE(change.Empty());
    EXPECT_EQ(session.Replies(), 1);
    EXPECT_EQ(root.FindChild("new"), file);
    EXPECT_TRUE(IsMissing(FUSE_ROOT_ID, "old"));
    ReceiveRenamed(std::move(change), 0);
    EXPECT_EQ(root.FindChild("new"), file);
    EXPECT_FALSE(tree.IsNameChanging(root, "new"));

    AddKnown("other", std::filesystem::file_type::regular, Attributes(FileMode, 20, 1));
    EXPECT_TRUE(Rename(FUSE_ROOT_ID, "new", FUSE_ROOT_ID, "other", RENAME_NOREPLACE).Empty()) << "the server refuses it";
    root.SetChildrenKnown(true);
    auto over = Rename(FUSE_ROOT_ID, "new", FUSE_ROOT_ID, "other", 0);
    ASSERT_FALSE(over.Empty());
    EXPECT_EQ(over.replaced->GetSize(), 20U);
    ReceiveRenamed(std::move(over), EACCES);
    EXPECT_EQ(root.FindChild("new"), file) << "back where the server has it";
    EXPECT_EQ(file->GetFailedWrites(), 1U);
}

TEST_F(MetadataCacheTest, OnlyADirectoryKnownToBeEmptyIsRemovedAtOnce)
{
    ReceiveSession(0, DirectoryMode);
    auto& root = tree.GetRoot();
    auto& dir = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 1));
    EXPECT_TRUE(Remove(FUSE_ROOT_ID, "dir", true).Empty()) << "it may have entries";
    dir.SetChildrenKnown(true);
    root.SetChildrenKnown(true);
    auto change = Remove(FUSE_ROOT_ID, "dir", true);
    ASSERT_FALSE(change.Empty());
    EXPECT_TRUE(IsMissing(FUSE_ROOT_ID, "dir"));
}

// chmod, chown, times and truncate, then a stat: none waits.
TEST_F(MetadataCacheTest, AttributesAreSetWithoutTheServer)
{
    ReceiveSession(0, DirectoryMode);
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    const auto set = [&](const struct stat& attr, int toSet) {
        auto change = Change(RequestSetAttrJob(session.NewRequest(), InodeOf(file), attr, toSet, RemoteFileId::Invalid, &scheduler));
        scheduler.RunCacheTreeJobs(tree);
        session.Replies();
        return change;
    };
    struct stat attr {};
    attr.st_mode = 0600;
    attr.st_uid = Caller;
    attr.st_size = 10;
    auto change = set(attr, FUSE_SET_ATTR_MODE | FUSE_SET_ATTR_UID | FUSE_SET_ATTR_SIZE | FUSE_SET_ATTR_MTIME_NOW); // NOLINT(bugprone-signed-bitwise)
    ASSERT_FALSE(change.Empty());
    EXPECT_TRUE(change.truncates);
    EXPECT_EQ(session.Replies(), 1);
    const auto reply = session.LastAttributes().attr;
    EXPECT_EQ(reply.mode, S_IFREG | 0600U); // NOLINT(bugprone-signed-bitwise)
    EXPECT_EQ(reply.uid, Caller);
    EXPECT_EQ(reply.size, 10U);
    EXPECT_GT(reply.mtime, 1U);
    EXPECT_EQ(file.GetSize(), 10U);
    EXPECT_FALSE(Send(RequestGetAttrJob(session.NewRequest(), InodeOf(file), RemoteFileId::Invalid)));
    session.Replies();
    EXPECT_EQ(session.LastAttributes().attr.size, 10U);

    MessageWriter refused(UDPQueue::CreateBuffers(2));
    refused << static_cast<fuse_req_t>(nullptr) << EPERM;
    ReceiveAnswer(ResponseGetAttrInJob {}, std::move(change), refused);
    EXPECT_FALSE(file.GetCachedStat(InodeOf(file))) << "asked again";
    EXPECT_EQ(file.GetFailedWrites(), 1U);

    auto& special = AddKnown("special", std::filesystem::file_type::regular, Attributes(FileMode | S_ISUID, 100, 1)); // NOLINT(bugprone-signed-bitwise)
    EXPECT_TRUE(Change(RequestSetAttrJob(session.NewRequest(), InodeOf(special), attr, FUSE_SET_ATTR_UID, RemoteFileId::Invalid, &scheduler)).Empty()) << "the kernel of the server clears the bit"; // NOLINT(bugprone-signed-bitwise)
    ReceiveSession(Caller, DirectoryMode);
    auto& foreign = AddKnown("foreign", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    EXPECT_TRUE(Change(RequestSetAttrJob(session.NewRequest(), InodeOf(foreign), attr, FUSE_SET_ATTR_MODE, RemoteFileId::Invalid, &scheduler)).Empty()) << "not the server's file"; // NOLINT(bugprone-signed-bitwise)
}

// A write, a truncate and a write on their way: answers to the earlier ones
// must not change the size, up or down.
TEST_F(MetadataCacheTest, SizeFollowsTheLastOwnChange)
{
    ReceiveSession(0, DirectoryMode);
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    const auto write = [&](off_t offset) {
        ASSERT_TRUE(Send(RequestWriteJob(scheduler, session.NewRequest(), InodeOf(file), RemoteFileId::Invalid, offset, FastTransport::Test::MakeWriteData(100))));
        scheduler.RunCacheTreeJobs(tree);
    };
    const auto size = [&] {
        EXPECT_FALSE(Send(RequestGetAttrJob(session.NewRequest(), InodeOf(file), RemoteFileId::Invalid))) << "a stat after a write does not wait";
        session.Replies();
        return session.LastAttributes().attr.size;
    };
    write(900);
    EXPECT_EQ(size(), 1000U);
    EXPECT_GT(session.LastAttributes().attr.mtime, 1U);
    const struct stat attr {};
    auto truncated = Change(RequestSetAttrJob(session.NewRequest(), InodeOf(file), attr, FUSE_SET_ATTR_SIZE, RemoteFileId::Invalid, &scheduler)); // NOLINT(bugprone-signed-bitwise)
    ASSERT_FALSE(truncated.Empty());
    scheduler.RunCacheTreeJobs(tree);
    write(0);
    EXPECT_EQ(size(), 100U);
    ReceiveWritten(1, 0, 1000, 2);
    EXPECT_EQ(size(), 100U) << "answer to the first write";
    EXPECT_EQ(file.GetSize(), 100U);
    MessageWriter answer(UDPQueue::CreateBuffers(2));
    answer << static_cast<fuse_req_t>(nullptr) << 0 << InodeOf(file);
    WriteAttributes(answer, Attributes(FileMode, 0, 3));
    ReceiveAnswer(ResponseGetAttrInJob {}, std::move(truncated), answer);
    EXPECT_EQ(size(), 100U) << "answer to the truncate";
    ReceiveWritten(2, 0, 100, 4);
    EXPECT_EQ(size(), 100U);
    EXPECT_FALSE(file.GetLocalSize());
}

// The server tells of a name the client has changed since: older news.
TEST_F(MetadataCacheTest, NotificationsDoNotUndoOwnChanges)
{
    ReceiveSession(0, DirectoryMode);
    auto& root = tree.GetRoot();
    root.SetChildrenKnown(true);
    const auto notify = [&](const std::string& name) {
        MessageWriter message(UDPQueue::CreateBuffers(2));
        message << static_cast<std::uint32_t>(FastTransport::FileSystem::WatchEventType::Deleted) << static_cast<std::uint64_t>(FUSE_ROOT_ID) << name << std::uint64_t { 0 } << std::uint64_t { 0 } << std::uint8_t { 1 };
        Receive(FastTransport::TaskQueue::NotifyInvalEntryJob {}, message);
    };
    auto made = MakeDirectory(FUSE_ROOT_ID, "dir");
    ASSERT_FALSE(made.Empty());
    const auto directory = made.leaf;
    notify("dir");
    EXPECT_EQ(root.FindChild("dir"), directory);
    ReceiveMade(std::move(made), 0, directory->GetServerInode(), Attributes(DirectoryMode, 0, 1));
    notify("dir");
    EXPECT_EQ(root.FindChild("dir"), nullptr) << "someone else's change";
}

TEST_F(MetadataCacheTest, MissingNamesAreRemembered)
{
    auto* const lookup = session.NewRequest();
    ASSERT_TRUE(Send(RequestLookupJob(lookup, FUSE_ROOT_ID, "none")));
    MessageWriter message(UDPQueue::CreateBuffers(2));
    message << lookup << static_cast<fuse_ino_t>(FUSE_ROOT_ID) << std::string("none") << ENOENT;
    Receive(ResponseLookupInJob(ResponseLookupInJob::NotFound::CacheNegative), message);
    EXPECT_TRUE(IsMissing(FUSE_ROOT_ID, "none"));
    EXPECT_FALSE(IsMissing(FUSE_ROOT_ID, "unknown"));
    AddKnown("none", std::filesystem::file_type::regular, Attributes(FileMode, 1, 1));
    tree.GetRoot().RemoveChild("none");
    EXPECT_FALSE(IsMissing(FUSE_ROOT_ID, "none")) << "something had the name since";
}

// A file nobody used was dropped between two pages of a listing it was in: at
// the end the client took it for one that does not exist.
TEST_F(MetadataCacheTest, FileDroppedDuringAListingIsNotMissing)
{
    tree.SetMetadataLifetime(1h);
    const auto now = std::chrono::steady_clock::now() + 2h;
    auto& directory = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 1));
    directory.NoteListed(0, 5, tree.NextChange());
    auto& file = directory.AddOrReplaceChild("file", std::filesystem::file_type::regular, 0, ServerInode + 1);
    file.AddServerLookup();
    KernelForgets({ &file });
    tree.NoteUsed(file, now - 2h);
    (void)tree.DropUnusedLeaves(now);
    ASSERT_EQ(directory.FindChild("file"), nullptr);
    directory.NoteListed(5, 5, tree.NextChange());
    EXPECT_FALSE(directory.IsKnownMissing("file"));
}

// A listing read from beginning to end without a change tells all names.
TEST_F(MetadataCacheTest, WholeListingMakesTheNamesKnown)
{
    auto& root = tree.GetRoot();
    const auto now = [&] { return tree.NextChange(); };
    root.NoteListed(0, 5, now());
    root.NoteListed(5, 9, now());
    EXPECT_FALSE(root.ChildrenKnown());
    root.NoteListed(9, 9, now());
    EXPECT_TRUE(root.ChildrenKnown());

    root.SetChildrenKnown(false);
    root.NoteListed(5, 9, now());
    root.NoteListed(9, 9, now());
    EXPECT_FALSE(root.ChildrenKnown()) << "not from the beginning";

    root.NoteListed(0, 5, now());
    root.NoteOwnChange({}, true, 0);
    root.NoteListed(5, 5, now());
    EXPECT_FALSE(root.ChildrenKnown()) << "changed meanwhile";
}

// The kernel sends few releases at once. When they waited for the server,
// creates overtook them, and a server with 1024 descriptors ran out of them
// (xfstests generic/471).
TEST_F(MetadataCacheTest, CloseDoesNotWaitForTheServer)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    FileHandle handle;
    ASSERT_TRUE(Send(FastTransport::TaskQueue::RequestReleaseJob(session.NewRequest(), InodeOf(file), &handle)));
    EXPECT_EQ(session.Replies(), 1);
    ASSERT_TRUE(Send(FastTransport::TaskQueue::RequestReleaseDirJob(session.NewRequest(), FUSE_ROOT_ID, &handle)));
    EXPECT_EQ(session.Replies(), 2);

    MessageWriter message(UDPQueue::CreateBuffers(2));
    message << static_cast<fuse_req_t>(nullptr) << 0 << tree.NewFileHandle(RemoteFileId::Invalid, 0);
    Receive(FastTransport::TaskQueue::ResponseReleaseInJob {}, message);
    EXPECT_EQ(session.Replies(), 2);
}

namespace {

class RequestOrderJobsTest : public MetadataCacheTest {
protected:
    // Runs a request. Returns whether it may go ahead of others.
    bool Overtakes(FuseNetworkJob&& job) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
    {
        job.SetRequestId(++last);
        EXPECT_TRUE(Send(std::move(job)));
        return job.Overtakes(); // NOLINT(bugprone-use-after-move,hicpp-invalid-access-moved): Send leaves it
    }
    void AnswerAll() { tree.GetRequestOrder().NoteDone(last); }
    bool LookupOvertakes(fuse_ino_t parent, const std::string& name) { return Overtakes(RequestLookupJob(session.NewRequest(), parent, std::string(name))); }
    bool GetAttrOvertakes(Leaf& leaf)
    {
        leaf.InvalidateAttributes();
        return Overtakes(RequestGetAttrJob(session.NewRequest(), InodeOf(leaf), RemoteFileId::Invalid));
    }
    bool ReadOvertakes(Leaf& leaf)
    {
        return Overtakes(FastTransport::TaskQueue::RequestReadFileJob(nullptr, leaf.shared_from_this(), InodeOf(leaf), 4096, 0, 0, RemoteFileId::Invalid));
    }
    bool ReleaseOvertakes(const Leaf& leaf)
    {
        FileHandle handle;
        return Overtakes(FastTransport::TaskQueue::RequestReleaseJob(session.NewRequest(), InodeOf(leaf), &handle));
    }

    std::uint64_t last = 0; // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
};

} // namespace

TEST_F(RequestOrderJobsTest, OnlyRequestsAboutOtherFilesOvertakeAWrite)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    auto& other = tree.GetRoot().AddOrReplaceChild("other", std::filesystem::file_type::regular, 100, ServerInode + 1);
    EXPECT_FALSE(ReadOvertakes(other)) << "nothing was answered yet";
    AnswerAll();
    EXPECT_TRUE(ReadOvertakes(other));

    EXPECT_FALSE(Overtakes(FastTransport::TaskQueue::RequestWriteJob(scheduler, session.NewRequest(), InodeOf(file), RemoteFileId::Invalid, 0, FastTransport::Test::MakeWriteData(10))));
    EXPECT_TRUE(ReadOvertakes(other));
    EXPECT_TRUE(GetAttrOvertakes(other));
    EXPECT_TRUE(ReleaseOvertakes(other));
    EXPECT_TRUE(LookupOvertakes(FUSE_ROOT_ID, "unknown"));
    EXPECT_FALSE(ReadOvertakes(file));
    EXPECT_FALSE(GetAttrOvertakes(file));
    EXPECT_FALSE(ReleaseOvertakes(file));
    EXPECT_FALSE(LookupOvertakes(FUSE_ROOT_ID, "file"));
    AnswerAll();
    EXPECT_TRUE(ReadOvertakes(file));
    EXPECT_TRUE(ReleaseOvertakes(file));
}

// A request that did not overtake others is not overtaken by the close of its file.
TEST_F(RequestOrderJobsTest, CloseDoesNotOvertakeARead)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    AnswerAll();
    EXPECT_FALSE(ReadOvertakes(file));
    EXPECT_FALSE(ReleaseOvertakes(file));
}

TEST_F(RequestOrderJobsTest, LookupsWaitForChangesOfTheName)
{
    ReceiveSession(0, DirectoryMode);
    tree.GetRoot().SetChildrenKnown(true);
    EXPECT_FALSE(ReadOvertakes(AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1))));
    AnswerAll();

    RequestMknodJob make(session.NewRequest(), FUSE_ROOT_ID, "dir", { .mode = DirectoryMode, .rdev = 0, .uid = Caller, .gid = Caller }, std::string());
    EXPECT_FALSE(Overtakes(std::move(make)));
    const auto directory = tree.GetRoot().FindChild("dir");
    ASSERT_NE(directory, nullptr);
    directory->SetChildrenKnown(false);
    EXPECT_FALSE(LookupOvertakes(InodeOf(*directory), "name")) << "the server does not have the directory";
    tree.GetRoot().SetChildrenKnown(false);
    EXPECT_TRUE(LookupOvertakes(FUSE_ROOT_ID, "unknown"));
    EXPECT_FALSE(Overtakes(RequestReadDirPlusJob(session.NewRequest(), FUSE_ROOT_ID, 4096, 0, RemoteFileId::Invalid))) << "it would not have the new name";
}

// Whether the server can open a file depends on the directories above it.
TEST_F(RequestOrderJobsTest, NothingOvertakesAChangeOfAccess)
{
    auto& directory = AddKnown("dir", std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 1));
    auto& other = tree.GetRoot().AddOrReplaceChild("other", std::filesystem::file_type::regular, 100, ServerInode + 1);
    EXPECT_FALSE(ReadOvertakes(other));
    AnswerAll();
    struct stat attributes {};
    attributes.st_mode = 0700;
    EXPECT_FALSE(Overtakes(FastTransport::TaskQueue::RequestSetAttrJob(session.NewRequest(), InodeOf(directory), attributes, FUSE_SET_ATTR_MODE, RemoteFileId::Invalid, &scheduler)));
    EXPECT_FALSE(ReadOvertakes(other));
    AnswerAll();
    EXPECT_TRUE(ReadOvertakes(other));
}

// The listing overtook a write to a file in it: the kernel must not take the
// old size from it.
TEST_F(RequestOrderJobsTest, ListingDoesNotTellOldAttributes)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    EXPECT_FALSE(ReadOvertakes(file));
    AnswerAll();
    EXPECT_FALSE(Overtakes(FastTransport::TaskQueue::RequestWriteJob(scheduler, session.NewRequest(), InodeOf(file), RemoteFileId::Invalid, 0, FastTransport::Test::MakeWriteData(500))));
    const auto lookups = file.GetNlookup();
    const auto serverLookups = file.GetServerLookups();

    ReceiveReadDirPlus("file", Attributes(FileMode, 100, 1));
    EXPECT_EQ(file.GetNlookup(), lookups) << "the kernel got the name only";
    EXPECT_EQ(file.GetServerLookups(), serverLookups);
    const auto forgets = tree.TakeServerForgets(10);
    ASSERT_EQ(forgets.size(), 1U) << "the server counted a lookup";
    EXPECT_EQ(forgets.front().serverInode, ServerInode);

    AnswerAll();
    ReceiveReadDirPlus("file", Attributes(FileMode, 500, 2));
    EXPECT_EQ(file.GetNlookup(), lookups + 1);
}

#endif // __linux__
