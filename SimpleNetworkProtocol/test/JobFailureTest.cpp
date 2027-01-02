#ifdef __linux__

#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <fuse3/fuse_lowlevel.h>
#include <gtest/gtest.h>
#include <memory>
#include <mutex>
#include <semaphore>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "ClientTaskScheduler.hpp"
#include "FakeConnection.hpp"
#include "FakeSession.hpp"
#include "FileHandle.hpp"
#include "FileSystem/FileCache/FuseReadFileJob.hpp"
#include "FileSystem/FuseNetworkJob.hpp"
#include "FileSystem/RequestCopyRangeJob.hpp"
#include "FileSystem/RequestFsyncJob.hpp"
#include "FileSystem/RequestWriteJob.hpp"
#include "FileSystem/ResponseCopyRangeInJob.hpp"
#include "FileSystem/ResponseDiskJob.hpp"
#include "FileSystem/ResponseFsyncInJob.hpp"
#include "FileSystem/ResponseFuseNetworkJob.hpp"
#include "FileSystem/ResponseReadFileInJob.hpp"
#include "FileSystem/ResponseWriteInJob.hpp"
#include "FileTree.hpp"
#include "IPacket.hpp"
#include "ITaskScheduler.hpp"
#include "InodeOf.hpp"
#include "Job.hpp"
#include "Leaf.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "MetadataCacheFixture.hpp"
#include "RemoteFileHandle.hpp"
#include "ServerJobHelpers.hpp"
#include "ServerTaskScheduler.hpp"
#include "SharedData.hpp"
#include "TestPacketSize.hpp"
#include "TestTime.hpp"
#include "WaitingRequest.hpp"

// An application waited forever for a request whose job threw, on either side.

namespace {

using FastTransport::FileCache::FuseReadFileJob;
using FastTransport::FileSystem::FileHandle;
using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::Leaf;
using FastTransport::FileSystem::RemoteFileId;
using FastTransport::FileSystem::WaitingRequest;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::TaskQueue::ClientTaskScheduler;
using FastTransport::TaskQueue::FuseNetworkJob;
using FastTransport::TaskQueue::RequestCopyRangeJob;
using FastTransport::TaskQueue::RequestFsyncJob;
using FastTransport::TaskQueue::RequestWriteJob;
using FastTransport::TaskQueue::ResponseCopyRangeInJob;
using FastTransport::TaskQueue::ResponseDiskJob;
using FastTransport::TaskQueue::ResponseFsyncInJob;
using FastTransport::TaskQueue::ResponseFuseNetworkJob;
using FastTransport::TaskQueue::ResponseReadFileInJob;
using FastTransport::TaskQueue::ResponseWriteInJob;
using FastTransport::TaskQueue::ServerTaskScheduler;
using FastTransport::Test::Attributes;
using FastTransport::Test::CreateBuffers;
using FastTransport::Test::FakeSession;
using FastTransport::Test::FileMode;
using FastTransport::Test::InodeOf;
using FastTransport::Test::MetadataCacheTest;
using FastTransport::Test::TempDir;

constexpr auto Patience = std::chrono::seconds(5);
constexpr std::size_t SendPackets = 3000;

struct Answer {
    // NOLINTBEGIN(misc-non-private-member-variables-in-classes)
    std::uint64_t id = 0;
    MessageType type {};
    std::uint64_t requestId = 0;
    int error = -1;
    // NOLINTEND(misc-non-private-member-variables-in-classes)

    bool operator==(const Answer&) const = default; // NOLINT(fuchsia-overloaded-operator)
} __attribute__((aligned(32)));

// Notes what is sent, as an answer with nothing but an error.
class RecordingConnection : public FastTransport::Test::FakeConnection {
public:
    RecordingConnection() { AddFreeSendPackets(CreateBuffers(SendPackets)); }
    // All its packets are on their way.
    explicit RecordingConnection(std::nullptr_t) { }

    void Send(FastTransport::Protocol::IPacket::List&& data) override
    {
        // The scheduler only wants packets.
        if (data.empty()) {
            return;
        }
        MessageReader message(std::move(data));
        Answer answer { .id = message.GetId() };
        message >> answer.type >> answer.requestId >> answer.error;
        AddFreeSendPackets(message.GetPackets());
        const std::scoped_lock lock(_mutex);
        _sent.push_back(answer);
        _changed.notify_all();
    }
    void SetLinkPackets(std::size_t packets) { _linkPackets = packets; }
    [[nodiscard]] std::size_t GetLinkPackets() const override { return _linkPackets; }
    // Returns after a while with fewer if no more come.
    [[nodiscard]] std::vector<Answer> WaitForSent(std::size_t count)
    {
        std::unique_lock lock(_mutex);
        _changed.wait_for(lock, FastTransport::Test::TimeLimit(Patience), [&] { return _sent.size() >= count; });
        return _sent;
    }

private:
    std::mutex _mutex;
    std::condition_variable _changed;
    std::vector<Answer> _sent;
    std::atomic<std::size_t> _linkPackets { 0 };
};

enum class Failure : std::uint8_t {
    None,
    // After it has written a part of its answer.
    Once,
    // It cannot refuse either.
    Always,
};

// A request the way the real ones are, whose work throws.
template <class Base>
class FailingRequest : public Base {
public:
    FailingRequest(Failure failure, bool changes)
        : _failure(failure)
        , _changes(changes)
    {
    }
    [[nodiscard]] bool ChangesFiles() const override { return _changes; }
    IPacket::List ExecuteResponse(std::stop_token /*stop*/, MessageWriter& writer, FileTree& /*fileTree*/) override
    {
        std::uint64_t requestId = 0;
        this->GetReader() >> requestId;
        writer << MessageType::ResponseUnlink << requestId;
        if (this->GetReader().IsBad() && _failure != Failure::Always) {
            writer << this->SetResult(EIO);
            return {};
        }
        if (_failure != Failure::None) {
            writer << std::string(10000, 'x');
            throw std::runtime_error("no such luck");
        }
        writer << 0;
        return {};
    }

private:
    Failure _failure;
    bool _changes;
};

class FailingDiskRequest : public FailingRequest<ResponseDiskJob> {
public:
    using FailingRequest::FailingRequest;
    void ReadRequest() override { }
    [[nodiscard]] std::size_t GetWriterPacketsNeeded(std::size_t /*payloadSize*/) const override { return 20; }
};

class ServerJobFailureTest : public testing::Test {
protected:
    template <class Job>
    void Send(Failure failure, bool changes, std::uint64_t flags = 0) // NOLINT(fuchsia-default-arguments-declarations)
    {
        MessageWriter message(CreateBuffers(1));
        message.SetId(++last | flags);
        message << MessageType::RequestUnlink << IdOf(last);
        MessageReader reader(message.GetWritedPackets());
        MessageType type {};
        reader >> type;
        auto job = std::make_unique<Job>(failure, changes);
        job->InitReader(std::move(reader));
        scheduler->Schedule(std::move(job));
    }
    static std::uint64_t IdOf(std::uint64_t message) { return message + 100; }
    static Answer Expected(std::uint64_t message, int error) { return { .id = message, .type = MessageType::ResponseUnlink, .requestId = IdOf(message), .error = error }; }
    // All queues have ended.
    void ExpectNoPacketsLost()
    {
        const auto messages = last;
        scheduler.reset();
        EXPECT_EQ(connection.CountReturned(), messages);
    }

    // NOLINTBEGIN(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    TempDir dir;
    FileTree tree { std::filesystem::path(dir.Path()), dir.Path() / "cache" };
    RecordingConnection connection;
    std::unique_ptr<ServerTaskScheduler> scheduler = std::make_unique<ServerTaskScheduler>(connection, tree);
    std::uint64_t last = 0;
    // NOLINTEND(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
};

using MainRequest = FailingRequest<ResponseFuseNetworkJob>;

// Throws while it has the application's request, or after that waits for an answer.
class FailingClientJob : public FuseNetworkJob {
public:
    enum class When : std::uint8_t {
        BeforeItWaits,
        WhileItWaits,
        AfterItsReply,
    };
    FailingClientJob(WaitingRequest request, When when)
        : _request(std::move(request))
        , _when(when)
    {
    }
    Message ExecuteMain(std::stop_token /*stop*/, Writer& writer) override
    {
        writer << MessageType::RequestUnlink;
        if (_when == When::WhileItWaits) {
            writer << WaitForAnswer(std::move(_request));
        } else if (_when == When::AfterItsReply) {
            writer << std::uint64_t { 0 } << 0;
            LogRequest(writer);
            fuse_reply_err(_request.Take(), 0);
        }
        throw std::runtime_error("no such luck");
    }

private:
    WaitingRequest _request;
    When _when;
};

// The answer to a request the client did send.
template <class Base>
class ThrowsOnce : public Base {
public:
    IPacket::List ExecuteResponse(FastTransport::TaskQueue::ITaskScheduler& scheduler, std::stop_token stop, FileTree& fileTree) override
    {
        if (!std::exchange(_thrown, true)) {
            std::uint64_t field = 0;
            this->GetReader() >> field;
            throw std::runtime_error("no such luck");
        }
        return Base::ExecuteResponse(scheduler, stop, fileTree);
    }

private:
    bool _thrown = false;
};

bool WaitForReplies(FakeSession& session, int replies)
{
    const auto deadline = std::chrono::steady_clock::now() + FastTransport::Test::TimeLimit(Patience);
    while (session.Replies() < replies && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return session.Replies() == replies;
}

} // namespace

TEST(WaitingRequestTest, RepliesOnce)
{
    FakeSession session;
    {
        WaitingRequest request(session.NewRequest());
        WaitingRequest moved(std::move(request));
        EXPECT_EQ(session.Replies(), 0) << "the other one has it";
        moved = WaitingRequest(session.NewRequest());
        EXPECT_EQ(session.Replies(), 1) << "it had one already";
        EXPECT_EQ(session.LastError(), -EIO);
    }
    EXPECT_EQ(session.Replies(), 2);
    {
        WaitingRequest request(session.NewRequest());
        fuse_reply_err(request.Take(), 0);
        EXPECT_TRUE(request == nullptr);
    }
    EXPECT_EQ(session.Replies(), 3);
    EXPECT_EQ(session.LastError(), 0);
}

TEST_F(ServerJobFailureTest, RequestThatThrowsIsAnsweredWithAnError)
{
    Send<MainRequest>(Failure::Once, false);
    EXPECT_EQ(connection.WaitForSent(1), (std::vector { Expected(1, EIO) }));
    Send<MainRequest>(Failure::Once, true);
    EXPECT_EQ(connection.WaitForSent(2).back(), Expected(2, EIO));
    Send<FailingDiskRequest>(Failure::Once, false);
    EXPECT_EQ(connection.WaitForSent(3).back(), Expected(3, EIO));
    Send<FailingDiskRequest>(Failure::Once, false, MessageWriter::OvertakesBit);
    EXPECT_EQ(connection.WaitForSent(4).back(), Expected(4, EIO));
    ExpectNoPacketsLost();
}

// All requests after it that keep the order waited for it, and it never ended.
TEST_F(ServerJobFailureTest, WriteThatThrowsDoesNotHoldUpTheOthers)
{
    Send<FailingDiskRequest>(Failure::Once, true);
    Send<MainRequest>(Failure::None, true);
    EXPECT_EQ(connection.WaitForSent(2), (std::vector { Expected(1, EIO), Expected(2, 0) }));
    ExpectNoPacketsLost();
}

TEST_F(ServerJobFailureTest, RequestThatCannotBeRefusedDoesNotHoldUpTheOthers)
{
    Send<FailingDiskRequest>(Failure::Always, true);
    Send<MainRequest>(Failure::Always, true);
    Send<MainRequest>(Failure::None, true);
    EXPECT_EQ(connection.WaitForSent(1), (std::vector { Expected(3, 0) }));
    ExpectNoPacketsLost();
}

TEST(ClientJobFailureTest, RequestThatThrowsGetsOneReply)
{
    using When = FailingClientJob::When;
    FakeSession session;
    RecordingConnection connection;
    FileTree tree("/", std::filesystem::temp_directory_path());
    {
        ClientTaskScheduler scheduler(connection, tree);
        int replies = 0;
        for (const auto [when, error] : { std::pair { When::BeforeItWaits, -EIO }, std::pair { When::WhileItWaits, -EIO }, std::pair { When::AfterItsReply, 0 } }) {
            scheduler.Schedule(std::make_unique<FailingClientJob>(session.NewRequest(), when));
            EXPECT_TRUE(WaitForReplies(session, ++replies));
            EXPECT_EQ(session.LastError(), error);
        }
        // The application knows of the change: the server gets it.
        const auto sent = connection.WaitForSent(2);
        ASSERT_EQ(sent.size(), 2U);
        EXPECT_EQ(sent.front().type, MessageType::RequestHello);
        EXPECT_EQ(sent.back().type, MessageType::RequestUnlink);
    }
    EXPECT_EQ(session.Replies(), 3);
}

namespace {

// Keeps a disk thread and its packet for a while after the server was told to stop.
class SlowDiskRequest : public FailingRequest<ResponseDiskJob> {
public:
    explicit SlowDiskRequest(std::counting_semaphore<>& begun)
        : FailingRequest(Failure::None, false)
        , _begun(begun)
    {
    }
    void ReadRequest() override { }
    [[nodiscard]] std::size_t GetWriterPacketsNeeded(std::size_t /*payloadSize*/) const override { return 1; }
    IPacket::List ExecuteResponse(std::stop_token stop, MessageWriter& writer, FileTree& fileTree) override // NOLINT(performance-unnecessary-value-param)
    {
        _begun.get().release();
        while (!stop.stop_requested()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        return FailingRequest::ExecuteResponse(stop, writer, fileTree);
    }

private:
    std::reference_wrapper<std::counting_semaphore<>> _begun;
};

} // namespace

// Regression: the server stopped while a request waited for packets and the connection was still open. A disk thread
// that was busy took it all the same, wrote the answer into no packets, and the server crashed.
TEST(ServerJobWithoutPacketsTest, IsDroppedWhenTheServerStops)
{
    constexpr std::size_t DiskThreads = 4;
    const TempDir dir;
    FileTree tree { std::filesystem::path(dir.Path()), dir.Path() / "cache" };
    RecordingConnection connection(nullptr);
    connection.AddFreeSendPackets(CreateBuffers(DiskThreads));
    auto scheduler = std::make_unique<ServerTaskScheduler>(connection, tree);
    std::uint64_t last = 0;
    const auto send = [&](std::unique_ptr<ResponseDiskJob> job) {
        MessageWriter message(CreateBuffers(1));
        message.SetId(++last);
        message << last;
        job->InitReader(MessageReader(message.GetWritedPackets()));
        scheduler->Schedule(std::move(job));
    };
    std::counting_semaphore<> begun { 0 };
    for (std::size_t i = 0; i < DiskThreads; ++i) {
        send(std::make_unique<SlowDiskRequest>(begun));
    }
    for (std::size_t i = 0; i < DiskThreads; ++i) {
        ASSERT_TRUE(begun.try_acquire_for(FastTransport::Test::TimeLimit(Patience)));
    }
    send(std::make_unique<FailingDiskRequest>(Failure::None, false));
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    scheduler.reset();
    EXPECT_EQ(connection.CountReturned(), last);
}

// All packets were on their way when the client ended: the job ran without any, and the
// client crashed.
TEST(ClientJobFailureTest, RequestWithoutPacketsFailsWhenTheClientEnds)
{
    FakeSession session;
    RecordingConnection connection(nullptr);
    FileTree tree("/", std::filesystem::temp_directory_path());
    {
        ClientTaskScheduler scheduler(connection, tree);
        scheduler.Schedule(std::make_unique<FailingClientJob>(session.NewRequest(), FailingClientJob::When::BeforeItWaits));
    }
    EXPECT_EQ(session.Replies(), 1);
    EXPECT_EQ(session.LastError(), -EIO);
}

// The limit of unsynced writes follows what the connection has measured.
TEST(ClientJobFailureTest, UnsyncedWritesKnowTheLink)
{
    using FastTransport::FileSystem::UnsyncedChanges;
    FakeSession session;
    RecordingConnection connection;
    connection.SetLinkPackets(1000000);
    FileTree tree("/", std::filesystem::temp_directory_path());
    constexpr std::size_t Size = 4096;
    const auto& read = tree.GetRoot().AddChild("read", std::filesystem::file_type::regular, Size);
    const auto& unsynced = tree.GetClientSession().GetUnsyncedChanges();
    EXPECT_EQ(unsynced.GetLimit(), UnsyncedChanges::MaxNear);
    {
        ClientTaskScheduler scheduler(connection, tree);
        scheduler.Schedule(std::make_unique<FuseReadFileJob>(session.NewRequest(), InodeOf(read), Size, 0, RemoteFileId::Invalid));
        // With the RequestHello.
        EXPECT_EQ(connection.WaitForSent(2).size(), 2U);
    }
    EXPECT_EQ(unsynced.GetLimit(), UnsyncedChanges::DefaultLimit);
}

// These do not wait in PendingRequests.
TEST(ClientJobFailureTest, AnswerThatThrowsFailsWhatWaitsForIt)
{
    constexpr std::size_t Size = 4096;
    FakeSession session;
    RecordingConnection connection;
    FileTree tree("/", std::filesystem::temp_directory_path());
    tree.GetClientSession().GetUnsyncedChanges().SetLimit(0);
    const auto& read = tree.GetRoot().AddChild("read", std::filesystem::file_type::regular, Size);
    const auto& written = tree.GetRoot().AddChild("written", std::filesystem::file_type::regular, Size);
    FileHandle handle;
    ClientTaskScheduler scheduler(connection, tree);
    int replies = 0;
    std::size_t sent = 1;
    const auto fails = [&]<class Job>(std::unique_ptr<FastTransport::TaskQueue::Job>&& request, std::in_place_type_t<Job> /*job*/) {
        scheduler.Schedule(std::move(request));
        const auto requests = connection.WaitForSent(++sent);
        ASSERT_EQ(requests.size(), sent);
        MessageWriter message(CreateBuffers(2));
        message.SetId(requests.back().id);
        message << MessageType::None << requests.back().requestId;
        MessageReader reader(message.GetWritedPackets());
        MessageType type {};
        reader >> type;
        auto answer = std::make_unique<ThrowsOnce<Job>>();
        answer->InitReader(std::move(reader));
        scheduler.Schedule(std::move(answer));
        EXPECT_TRUE(WaitForReplies(session, ++replies));
        EXPECT_EQ(session.LastError(), -EIO);
        EXPECT_TRUE(connection.WaitForReturned(static_cast<std::size_t>(replies)));
    };
    fails(std::make_unique<FuseReadFileJob>(session.NewRequest(), InodeOf(read), Size, 0, RemoteFileId::Invalid), std::in_place_type<ResponseReadFileInJob>);
    fails(std::make_unique<RequestWriteJob>(scheduler, session.NewRequest(), InodeOf(written), RemoteFileId::Invalid, 0, FastTransport::Test::MakeWriteData(Size)), std::in_place_type<ResponseWriteInJob>);
    const RequestCopyRangeJob::Place from { .inode = InodeOf(read), .file = RemoteFileId::Invalid, .offset = 0 };
    const RequestCopyRangeJob::Place destination { .inode = InodeOf(written), .file = RemoteFileId::Invalid, .offset = 0 };
    fails(std::make_unique<RequestCopyRangeJob>(session.NewRequest(), from, destination, Size), std::in_place_type<ResponseCopyRangeInJob>);
    auto& pending = scheduler.GetPendingSyncs();
    fails(std::make_unique<RequestFsyncJob>(pending, pending.Add(session.NewRequest()), InodeOf(written), &handle, false), std::in_place_type<ResponseFsyncInJob>);
}

// What waits for the server is known to the tree, which lives longer than the FUSE session.
TEST(ClientJobFailureTest, EachRequestHasItsReplyWhenTheSchedulerIsGone)
{
    constexpr std::size_t Size = 4096;
    FakeSession session;
    RecordingConnection connection;
    FileTree tree("/", std::filesystem::temp_directory_path());
    // Each write waits for its answer.
    tree.GetClientSession().GetUnsyncedChanges().SetLimit(0);
    auto& root = tree.GetRoot();
    const auto& read = root.AddChild("read", std::filesystem::file_type::regular, Size);
    const auto& written = root.AddChild("written", std::filesystem::file_type::regular, Size);
    const auto unlinked = root.AddChild("unlinked", std::filesystem::file_type::regular, Size).shared_from_this();
    unlinked->AddRef();
    root.RemoveChild("unlinked");
    FileHandle handle;
    {
        ClientTaskScheduler scheduler(connection, tree);
        const RequestCopyRangeJob::Place from { .inode = InodeOf(read), .file = RemoteFileId::Invalid, .offset = 0 };
        const RequestCopyRangeJob::Place destination { .inode = InodeOf(written), .file = RemoteFileId::Invalid, .offset = 0 };
        scheduler.Schedule(std::make_unique<FuseReadFileJob>(session.NewRequest(), InodeOf(read), Size, 0, RemoteFileId::Invalid));
        scheduler.Schedule(std::make_unique<FuseReadFileJob>(session.NewRequest(), InodeOf(*unlinked), Size, 0, RemoteFileId::Invalid));
        scheduler.Schedule(std::make_unique<RequestCopyRangeJob>(session.NewRequest(), from, destination, Size));
        scheduler.Schedule(std::make_unique<RequestWriteJob>(scheduler, session.NewRequest(), InodeOf(written), RemoteFileId::Invalid, 0, FastTransport::Test::MakeWriteData(Size)));
        auto& pending = scheduler.GetPendingSyncs();
        scheduler.Schedule(std::make_unique<RequestFsyncJob>(pending, pending.Add(session.NewRequest()), InodeOf(written), &handle, false));
        // With the RequestHello.
        EXPECT_EQ(connection.WaitForSent(6).size(), 6U);
        EXPECT_EQ(session.Replies(), 0);
    }
    EXPECT_EQ(session.Replies(), 5);
    EXPECT_EQ(session.LastError(), -EIO);
}

// These wait for the answer in other places than the rest.
TEST_F(MetadataCacheTest, FailedRequestEndsWhatWaitsForIt)
{
    const auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, Leaf::BlockSize, 1));
    FuseReadFileJob(session.NewRequest(), InodeOf(file), 4096, 0, RemoteFileId::Invalid).ExecuteCachedTree(scheduler, {}, tree);
    auto requests = scheduler.TakeRequests();
    ASSERT_EQ(requests.size(), 1U);
    requests.front()->OnFailed();
    for (auto& job : requests.front()->TakeCacheJobs()) {
        scheduler.ScheduleCacheTreeJob(std::move(job));
    }
    scheduler.RunCacheTreeJobs(tree);
    EXPECT_EQ(session.Replies(), 1);
    EXPECT_EQ(session.LastError(), -EIO);

    auto& pending = scheduler.GetPendingSyncs();
    FileHandle handle;
    RequestFsyncJob sync(pending, pending.Add(session.NewRequest()), InodeOf(file), &handle, false);
    sync.OnFailed();
    EXPECT_EQ(session.Replies(), 2);
    EXPECT_EQ(session.LastError(), -EIO);
    sync.OnFailed();
    EXPECT_EQ(session.Replies(), 2);

    // Otherwise the unmount would wait for its answer.
    auto& unsynced = tree.GetClientSession().GetUnsyncedChanges();
    unsynced.SetLimit(0);
    RequestWriteJob write(scheduler, session.NewRequest(), InodeOf(file), RemoteFileId::Invalid, 0, FastTransport::Test::MakeWriteData(10));
    ASSERT_TRUE(SendAs(1, write));
    EXPECT_FALSE(unsynced.WaitUntilSynced({}));
    write.OnFailed();
    EXPECT_EQ(session.Replies(), 3);
    EXPECT_EQ(session.LastError(), -EIO);
    EXPECT_TRUE(unsynced.WaitUntilSynced({}));
}

#endif // __linux__
