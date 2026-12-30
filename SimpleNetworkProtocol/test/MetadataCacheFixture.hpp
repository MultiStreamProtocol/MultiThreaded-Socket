#pragma once

#ifdef __linux__

#include <algorithm>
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
#include <set>
#include <stop_token>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include "CacheTreeJob.hpp"
#include "DiskJob.hpp"
#include "FakeSession.hpp"
#include "FileCache/ReadReplyJob.hpp"
#include "FileHandle.hpp"
#include "FileSystem/NotifySessionJob.hpp"
#include "FileSystem/RequestCreateJob.hpp"
#include "FileSystem/RequestForgetMultiJob.hpp"
#include "FileSystem/RequestFsyncJob.hpp"
#include "FileSystem/RequestGetAttrJob.hpp"
#include "FileSystem/RequestLookupJob.hpp"
#include "FileSystem/RequestMknodJob.hpp"
#include "FileSystem/RequestOpenJob.hpp"
#include "FileSystem/RequestReadDirPlusJob.hpp"
#include "FileSystem/RequestRenameJob.hpp"
#include "FileSystem/RequestUnlinkJob.hpp"
#include "FileSystem/ResponseDirectoryInJob.hpp"
#include "FileSystem/ResponseGetAttrInJob.hpp"
#include "FileSystem/ResponseLookupInJob.hpp"
#include "FileSystem/ResponseReadDirPlusInJob.hpp"
#include "FileSystem/ResponseReadFileInJob.hpp"
#include "FileSystem/ResponseRenameInJob.hpp"
#include "FileSystem/ResponseWriteInJob.hpp"
#include "FileTree.hpp"
#include "HeaderTypes.hpp"
#include "IClientTaskScheduler.hpp"
#include "Inode.hpp"
#include "InodeOf.hpp"
#include "Leaf.hpp"
#include "LocalChange.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "RemoteFileHandle.hpp"
#include "RequestLog.hpp"
#include "TestPacketSize.hpp"
#include "UDPQueue.hpp"

namespace FastTransport::Test {

// The client's metadata cache, driven through the real request and response
// jobs: the test plays the server and decides when each reply arrives.

inline constexpr mode_t FileMode = S_IFREG | 0644; // NOLINT(bugprone-signed-bitwise)
inline constexpr mode_t DirectoryMode = S_IFDIR | 0755; // NOLINT(bugprone-signed-bitwise)
inline constexpr std::uint64_t ServerInode = 7;
inline constexpr uid_t Caller = 1000;

// NOLINTBEGIN(cppcoreguidelines-rvalue-reference-param-not-moved)
class ClientScheduler : public FastTransport::TaskQueue::IClientTaskScheduler { // NOLINT(fuchsia-multiple-inheritance,misc-multiple-inheritance)
public:
    void Schedule(std::unique_ptr<FastTransport::TaskQueue::Job>&& job) override { job->Accept(*this, std::move(job)); }
    void Wait(std::stop_token /*stop*/) override { }
    void ScheduleMainJob(std::unique_ptr<FastTransport::TaskQueue::MainJob>&& /*job*/) override { }
    void ScheduleMainReadJob(std::unique_ptr<FastTransport::TaskQueue::MainReadJob>&& /*job*/) override { }
    void ScheduleWriteNetworkJob(std::unique_ptr<FastTransport::TaskQueue::WriteNetworkJob>&& /*job*/) override { }
    void ScheduleReadNetworkJob(std::unique_ptr<FastTransport::TaskQueue::ReadNetworkJob>&& /*job*/) override { }
    void ScheduleDiskJob(std::unique_ptr<FastTransport::TaskQueue::DiskJob>&& job) override { _diskJobs.push_back(std::move(job)); }
    void ScheduleCacheTreeJob(std::unique_ptr<TaskQueue::CacheTreeJob>&& job) override { _cacheTreeJobs.push_back(std::move(job)); }
    void ReturnFreeRecvPackets(Protocol::IPacket::List&& /*packets*/) override { }
    void ScheduleFuseNetworkJob(std::unique_ptr<TaskQueue::FuseNetworkJob>&& job) override { _requests.push_back(std::move(job)); }
    void ScheduleResponseInFuseNetworkJob(std::unique_ptr<TaskQueue::ResponseInFuseNetworkJob>&& /*job*/) override { }
    void ScheduleFlushTimes() override { }
    void ScheduleReadReply(std::unique_ptr<FastTransport::FileCache::ReadReplyJob>&& job) override
    {
        if (_holdsReadReplies) {
            _readReplies.push_back(std::move(job));
        } else {
            job->Reply();
        }
    }
    // Replies to reads do not run from now on: the test takes them.
    void HoldReadReplies() { _holdsReadReplies = true; }
    std::vector<std::unique_ptr<FastTransport::FileCache::ReadReplyJob>> TakeReadReplies() { return std::exchange(_readReplies, {}); }
    [[nodiscard]] std::set<std::shared_ptr<FileSystem::Leaf>> GetUnansweredWrites(std::uint64_t done) const override
    {
        return _requestLog != nullptr ? _requestLog->GetWritten(done) : std::set<std::shared_ptr<FileSystem::Leaf>> {};
    }
    // The unanswered requests, for a test that has them.
    void SetRequestLog(const TaskQueue::RequestLog* log) { _requestLog = log; }

    void RunCacheTreeJobs(FileSystem::FileTree& tree)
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

    // Returns how many there were.
    std::size_t RunDiskJobs()
    {
        const auto jobs = std::exchange(_diskJobs, {});
        for (const auto& job : jobs) {
            (void)job->ExecuteDisk(*this, {});
        }
        return jobs.size();
    }

    // The requests to the server scheduled since the last call.
    std::vector<std::unique_ptr<TaskQueue::FuseNetworkJob>> TakeRequests() { return std::exchange(_requests, {}); }

private:
    std::vector<std::unique_ptr<TaskQueue::FuseNetworkJob>> _requests;
    std::vector<std::unique_ptr<TaskQueue::CacheTreeJob>> _cacheTreeJobs;
    std::vector<std::unique_ptr<TaskQueue::DiskJob>> _diskJobs;
    std::vector<std::unique_ptr<FastTransport::FileCache::ReadReplyJob>> _readReplies;
    bool _holdsReadReplies = false;
    const TaskQueue::RequestLog* _requestLog = nullptr;
};
// NOLINTEND(cppcoreguidelines-rvalue-reference-param-not-moved)

inline struct stat Attributes(mode_t mode, off_t size, time_t mtime)
{
    struct stat attr {};
    attr.st_mode = mode;
    attr.st_nlink = 1;
    attr.st_size = size;
    attr.st_mtim.tv_sec = mtime;
    return attr;
}

inline Protocol::IPacket::List PacketsOf(TaskQueue::FuseNetworkJob& job)
{
    auto packets = job.TakePackets();
    return packets.empty() ? FastTransport::Test::CreateBuffers(job.GetWriterPacketsNeeded() + 1) : std::move(packets);
}

class MetadataCacheTest : public testing::Test {
protected:
    // Whether an fsync of the file goes ahead of the other requests, and with which.
    std::optional<std::vector<std::uint64_t>> Sync(TaskQueue::RequestLog& log, const FileSystem::Leaf& leaf)
    {
        FileSystem::FileHandle handle;
        auto& pending = scheduler.GetPendingSyncs();
        TaskQueue::RequestFsyncJob job(pending, pending.Add(session.NewRequest()), InodeOf(leaf), &handle, false);
        const auto requestId = SendLogged(log, job);
        // It would wait like any other request.
        log.Answered(requestId);
        for (auto* const request : pending.TakeAll()) {
            fuse_reply_err(request, EIO);
        }
        return job.Overtakes() ? std::optional(job.TakeNeededRequests()) : std::nullopt;
    }
    std::uint64_t SendLogged(TaskQueue::RequestLog& log, TaskQueue::FuseNetworkJob& job)
    {
        job.AttachTree(tree);
        job.AttachRequests(log);
        job.AttachPendingRequests(scheduler.GetPendingRequests());
        const auto requestId = log.NextId();
        job.SetRequestId(requestId);
        lastRequest = requestId;
        job.SetLog([&](Protocol::MessageWriter& message) { log.Add(message, job.TakeChange(), {}, nullptr, job.Overtakes()); });
        Protocol::MessageWriter writer(PacketsOf(job));
        job.ExecuteMain({}, writer);
        job.LogRequest(writer);
        return requestId;
    }

    // Runs a request job as the main queue does. Returns whether it sent a
    // message to the server.
    bool Send(TaskQueue::FuseNetworkJob&& job) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
    {
        return SendAs(++_lastId, job);
    }
    bool SendAs(std::uint64_t requestId, TaskQueue::FuseNetworkJob& job)
    {
        job.AttachTree(tree);
        job.AttachPendingRequests(scheduler.GetPendingRequests());
        job.SetRequestId(requestId);
        lastRequest = requestId;
        Protocol::MessageWriter writer(PacketsOf(job));
        job.ExecuteMain({}, writer);
        next = job.TakeNext();
        NoteSent(writer.GetWritedPackets());
        return !sent.empty();
    }

    void Receive(TaskQueue::ResponseInFuseNetworkJob&& job, Protocol::MessageWriter& message) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
    {
        job.InitReader(Protocol::MessageReader(message.GetWritedPackets()));
        job.ExecuteResponse(scheduler, {}, tree);
        scheduler.RunCacheTreeJobs(tree);
    }

    // The attribute part common to the server's replies.
    static void WriteAttributes(Protocol::MessageWriter& message, const struct stat& attr)
    {
        message << attr.st_mode << static_cast<std::uint64_t>(attr.st_nlink) << attr.st_size << attr.st_uid << attr.st_gid << attr.st_mtim << attr.st_atim << attr.st_ctim << attr.st_rdev;
    }

    void ReceiveGetAttr(std::uint64_t requestId, const FileSystem::Leaf& leaf, const struct stat& attr)
    {
        Protocol::MessageWriter message(FastTransport::Test::CreateBuffers(2));
        message << requestId << 0 << InodeOf(leaf);
        WriteAttributes(message, attr);
        Receive(TaskQueue::ResponseGetAttrInJob {}, message);
    }

    void ReceiveWritten(std::uint64_t writeId, int error, off_t size, time_t mtime)
    {
        Protocol::MessageWriter message(FastTransport::Test::CreateBuffers(2));
        message << writeId << error;
        if (error == 0) {
            message << size << timespec { .tv_sec = mtime, .tv_nsec = 0 };
        }
        Receive(TaskQueue::ResponseWriteInJob {}, message);
    }
    void ReceiveGetAttrError(std::uint64_t requestId, int error)
    {
        Protocol::MessageWriter message(FastTransport::Test::CreateBuffers(2));
        message << requestId << error;
        Receive(TaskQueue::ResponseGetAttrInJob {}, message);
    }

    void ReceiveLookup(std::uint64_t requestId, const std::string& name, std::uint64_t serverInode, const struct stat& attr)
    {
        Protocol::MessageWriter message(FastTransport::Test::CreateBuffers(2));
        message << requestId << static_cast<fuse_ino_t>(FUSE_ROOT_ID) << name << 0 << static_cast<fuse_ino_t>(serverInode);
        WriteAttributes(message, attr);
        Receive(TaskQueue::ResponseLookupInJob(TaskQueue::ResponseLookupInJob::NotFound::CacheNegative), message);
    }

    void ReceiveMissing(std::uint64_t requestId, const std::string& name)
    {
        Protocol::MessageWriter message(FastTransport::Test::CreateBuffers(2));
        message << requestId << static_cast<fuse_ino_t>(FUSE_ROOT_ID) << name << ENOENT;
        Receive(TaskQueue::ResponseLookupInJob(TaskQueue::ResponseLookupInJob::NotFound::CacheNegative), message);
    }

    void ReceiveReadDirPlus(const std::string& name, const struct stat& attr)
    {
        ReceiveReadDirPlus(name, attr, 0);
    }
    void ReceiveReadDirPlus(const std::string& name, const struct stat& attr, std::uint32_t flags)
    {
        ASSERT_TRUE(Send(TaskQueue::RequestReadDirPlusJob(session.NewRequest(), FUSE_ROOT_ID, 4096, 0, nullptr)));
        ReceiveListed(name, attr, flags, "");
    }
    // The answer to the listing sent last. `target` is that of a link, if it is there.
    void ReceiveListed(const std::string& name, const struct stat& attr, std::uint32_t flags, const std::string& target)
    {
        fuse_direntplus entry {};
        entry.entry_out.nodeid = ServerInode;
        entry.entry_out.attr.flags = flags;
        entry.entry_out.attr.mode = attr.st_mode;
        entry.entry_out.attr.rdev = static_cast<std::uint32_t>(attr.st_rdev);
        entry.entry_out.attr.size = static_cast<std::uint64_t>(attr.st_size);
        entry.entry_out.attr.mtime = static_cast<std::uint64_t>(attr.st_mtim.tv_sec);
        entry.entry_out.attr.mtimensec = static_cast<std::uint32_t>(attr.st_mtim.tv_nsec);
        entry.dirent.namelen = static_cast<std::uint32_t>(name.size());
        std::vector<std::byte> payload(FUSE_DIRENTPLUS_SIZE(&entry));
        std::memcpy(payload.data(), &entry, sizeof(entry));
        std::memcpy(payload.data() + FUSE_NAME_OFFSET_DIRENTPLUS, name.data(), name.size()); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)

        Protocol::IPacket::List data = FastTransport::Test::CreateBuffers(1);
        data.front()->SetPayload(payload);
        Protocol::MessageWriter message(FastTransport::Test::CreateBuffers(2));
        message << lastRequest << static_cast<fuse_ino_t>(FUSE_ROOT_ID) << std::uint32_t { target.empty() ? 0U : 1U };
        if (!target.empty()) {
            message << std::uint64_t { ServerInode } << target;
        }
        message << std::move(data);
        Receive(TaskQueue::ResponseReadDirPlusInJob {}, message);
    }

    // The answer to the request for the whole root directory sent last: what is in it.
    void ReceiveDirectory(const std::map<std::string, struct stat>& entries, bool complete)
    {
        ReceivePart(entries, { .after = "", .next = "", .more = false, .all = complete });
    }

    void ReceivePart(const std::map<std::string, struct stat>& entries, const FileSystem::ClientDirectory::Part& part)
    {
        Protocol::MessageWriter message(FastTransport::Test::CreateBuffers(4));
        message << lastRequest << std::uint64_t { FileSystem::RootInode } << part.after << false;
        for (const auto& [name, attr] : entries) {
            message << true << name << 0 << static_cast<fuse_ino_t>(attr.st_ino);
            WriteAttributes(message, attr);
            message << true << std::string(S_ISLNK(attr.st_mode) ? "target" : ""); // NOLINT(bugprone-signed-bitwise)
        }
        message << false << part.all << part.more << part.next;
        Receive(TaskQueue::ResponseDirectoryInJob {}, message);
    }

    // getattr answered by the server with `attr`.
    void AskAttributes(FileSystem::Leaf& leaf, const struct stat& attr)
    {
        leaf.Client().InvalidateAttributes();
        ASSERT_TRUE(Send(TaskQueue::RequestGetAttrJob(session.NewRequest(), InodeOf(leaf), FileSystem::RemoteFileId::Invalid)));
        ReceiveGetAttr(lastRequest, leaf, attr);
    }

    // Of a whole block. The server fills the last one too, with bytes of the next block.
    static std::size_t BlockPackets() { return Protocol::CountPackets(static_cast<std::size_t>(FileSystem::Leaf::BlockSize), FastTransport::Test::PayloadSize()); }

    // The block fetched from the server; empty: the server is at EOF there.
    void ReceiveBlock(const FileSystem::Leaf& leaf, std::size_t index, bool empty)
    {
        ReceivePackets(leaf, index, empty ? 0 : BlockPackets());
    }

    static constexpr std::byte FetchedByte { 'f' };
    // The block fetched from the server, whose file ends `packets` packets in.
    void ReceivePackets(const FileSystem::Leaf& leaf, std::size_t index, std::size_t packets)
    {
        Protocol::MessageWriter message(FastTransport::Test::CreateBuffers(2));
        message << static_cast<fuse_req_t>(nullptr) << InodeOf(leaf) << static_cast<std::size_t>(FileSystem::Leaf::BlockSize)
                << static_cast<off_t>(index * static_cast<std::size_t>(FileSystem::Leaf::BlockSize)) << static_cast<off_t>(0) << FileSystem::RemoteFileId::Invalid << 0;
        Protocol::IPacket::List data;
        if (packets > 0) {
            data = FastTransport::Test::CreateBuffers(packets);
            for (auto& packet : data) {
                packet->SetPayloadSize(FastTransport::Test::PayloadSize());
                std::ranges::fill(packet->GetPayload(), FetchedByte);
            }
        }
        message << std::move(data);
        Receive(TaskQueue::ResponseReadFileInJob {}, message);
    }

    bool HasBlock(const FileSystem::Leaf& leaf, std::size_t index)
    {
        return tree.GetData(InodeOf(leaf), static_cast<off_t>(index * static_cast<std::size_t>(FileSystem::Leaf::BlockSize)), 1).HasData();
    }

    // The server answers the client's hello: from now on names may be changed
    // without waiting for it.
    void ReceiveSession(uid_t uid, mode_t rootMode)
    {
        Protocol::MessageWriter message(FastTransport::Test::CreateBuffers(2));
        message << std::string("boot") << std::uint64_t { 0 } << std::uint64_t { 0 } << uid << gid_t { 0 } << rootMode << std::uint64_t { 2 } << std::uint64_t { 1 };
        Receive(FastTransport::TaskQueue::NotifySessionJob {}, message);
    }

    // Runs a request that changes the tree. Returns what the client did itself.
    TaskQueue::LocalChange Change(TaskQueue::FuseNetworkJob&& job) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
    {
        EXPECT_TRUE(Send(std::move(job))) << "the server gets every change";
        return job.TakeChange(); // NOLINT(bugprone-use-after-move,hicpp-invalid-access-moved): Send leaves it
    }
    TaskQueue::LocalChange MakeDirectory(fuse_ino_t parent, const std::string& name)
    {
        return Change(TaskQueue::RequestMknodJob(session.NewRequest(), parent, std::string(name), { .mode = DirectoryMode, .rdev = 0, .uid = Caller, .gid = Caller }, std::string()));
    }
    TaskQueue::LocalChange CreateFile(fuse_ino_t parent, const std::string& name)
    {
        fuse_file_info fileInfo {};
        fileInfo.flags = O_RDWR | O_CREAT; // NOLINT(bugprone-signed-bitwise)
        auto change = Change(TaskQueue::RequestCreateJob(session.NewRequest(), parent, std::string(name), fileInfo, { .mode = FileMode, .uid = Caller, .gid = Caller }));
        session.Replies();
        if (!change.Empty()) {
            const auto* const handle = reinterpret_cast<const FileSystem::FileHandle*>(session.LastCreated().fh); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
            EXPECT_TRUE(tree.GetClientSession().GetOpenFiles().contains(handle->remoteFile));
        }
        return change;
    }
    TaskQueue::LocalChange Rename(fuse_ino_t parent, const std::string& name, fuse_ino_t newParent, const std::string& newName, std::uint32_t flags)
    {
        return Change(TaskQueue::RequestRenameJob(session.NewRequest(), { .parent = parent, .name = name, .newParent = newParent, .newName = newName }, flags));
    }
    TaskQueue::LocalChange Remove(fuse_ino_t parent, const std::string& name, bool directory)
    {
        return Change(TaskQueue::RequestUnlinkJob(session.NewRequest(), parent, std::string(name), directory));
    }

    void ReceiveAnswer(TaskQueue::ResponseInFuseNetworkJob&& job, TaskQueue::LocalChange&& change, Protocol::MessageWriter& message) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
    {
        job.SetChange(std::move(change));
        Receive(std::move(job), message);
    }
    // The answer to a mkdir or a create the client did not wait for.
    void ReceiveMade(TaskQueue::LocalChange&& change, int error, std::uint64_t serverInode, const struct stat& attr)
    {
        Protocol::MessageWriter message(FastTransport::Test::CreateBuffers(2));
        message << static_cast<fuse_req_t>(nullptr) << static_cast<fuse_ino_t>(FUSE_ROOT_ID) << change.name << error;
        if (error == 0) {
            message << static_cast<fuse_ino_t>(serverInode);
            WriteAttributes(message, attr);
        }
        ReceiveAnswer(TaskQueue::ResponseLookupInJob(TaskQueue::ResponseLookupInJob::NotFound::Error), std::move(change), message);
    }
    void ReceiveRenamed(TaskQueue::LocalChange&& change, int error)
    {
        Protocol::MessageWriter message(FastTransport::Test::CreateBuffers(2));
        message << static_cast<fuse_req_t>(nullptr) << static_cast<fuse_ino_t>(FUSE_ROOT_ID) << change.name << static_cast<fuse_ino_t>(FUSE_ROOT_ID) << change.newName << std::uint32_t { 0 } << error;
        ReceiveAnswer(TaskQueue::ResponseRenameInJob {}, std::move(change), message);
    }
    // Whether a lookup is answered without the server, with an error.
    bool IsMissing(fuse_ino_t parent, const std::string& name)
    {
        const int before = session.Replies();
        const bool asked = Send(TaskQueue::RequestLookupJob(session.NewRequest(), parent, std::string(name)));
        return !asked && session.Replies() == before + 1 && session.LastEntry().nodeid == 0;
    }

    // One lookup of each. Returns whether the server was told.
    bool KernelForgets(std::initializer_list<const FileSystem::Leaf*> leaves)
    {
        std::vector<fuse_forget_data> forgets;
        for (const auto* leaf : leaves) {
            forgets.push_back({ .ino = InodeOf(*leaf), .nlookup = 1 });
        }
        return Send(TaskQueue::RequestForgetMultiJob(session.NewRequestWithoutReply(), forgets));
    }

    struct Opened {
        bool answered; // before the server
        std::uint32_t flags; // FOPEN_*
        std::uint64_t request; // the ID sent to the server
        FileSystem::RemoteFileId remoteFile;
    } __attribute__((aligned(32)));

    Opened Open(const FileSystem::Leaf& leaf, int flags)
    {
        const int before = session.Replies();
        fuse_file_info fileInfo {};
        fileInfo.flags = flags;
        EXPECT_TRUE(Send(FastTransport::TaskQueue::RequestOpenJob(session.NewRequest(), InodeOf(leaf), &fileInfo)));
        Opened opened { .answered = session.Replies() > before, .flags = 0, .request = NoWaitingRequest, .remoteFile = FileSystem::RemoteFileId::Invalid };
        Protocol::MessageReader reader(std::move(sent));
        MessageType type {};
        std::uint64_t inode = 0;
        std::int32_t sentFlags = 0;
        reader >> type >> opened.request >> inode >> sentFlags >> opened.remoteFile;
        EXPECT_EQ(type, MessageType::RequestOpen);
        EXPECT_EQ(sentFlags, flags);
        EXPECT_EQ(inode, leaf.GetServerInode());
        if (opened.answered) {
            EXPECT_EQ(session.LastError(), 0);
            opened.flags = session.LastOpen().open_flags;
            const auto* const handle = reinterpret_cast<const FileSystem::FileHandle*>(session.LastOpen().fh); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
            EXPECT_EQ(handle->remoteFile, opened.remoteFile);
            EXPECT_EQ(handle->failedWritesSeen, leaf.Client().GetFailedWrites());
        }
        return opened;
    }

    // An entry the client got from the server before the test begins.
    FileSystem::Leaf& AddKnown(const std::string& name, std::filesystem::file_type type, const struct stat& attr)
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
        leaf.Client().UpdateAttributes(known);
        leaf.AddServerLookup();
        return leaf;
    }

    // NOLINTBEGIN(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    FakeSession session;
    FileSystem::FileTree tree { "/tmp/test_metadata_cache", "/tmp/test_metadata_cache/cache" };
    ClientScheduler scheduler;
    Protocol::IPacket::List sent; // the last message Send sent
    std::uint64_t lastRequest = 0; // the ID of the last request sent
    std::unique_ptr<TaskQueue::FuseNetworkJob> next; // what the last one has sent after it
    // NOLINTEND(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)

private:
    // The cache may still need the data of a write that was sent: the connection
    // gives the packets back, it does not delete them.
    void NoteSent(Protocol::IPacket::List&& packets)
    {
        _sentBefore.splice(std::move(sent));
        sent = std::move(packets);
    }

    std::uint64_t _lastInode = ServerInode + 1000;
    // Apart from the IDs a RequestLog gives.
    std::uint64_t _lastId = 1'000'000;
    Protocol::IPacket::List _sentBefore;
};
inline constexpr off_t DataSize = 4 * FileSystem::Leaf::BlockSize;

} // namespace FastTransport::Test

#endif // __linux__
