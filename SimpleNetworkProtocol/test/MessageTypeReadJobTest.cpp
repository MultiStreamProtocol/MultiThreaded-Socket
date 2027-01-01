#include <gtest/gtest.h>

#ifdef __linux__

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <functional>
#include <limits>
#include <memory>
#include <stop_token>
#include <string>
#include <utility>
#include <vector>

#include "FakeConnection.hpp"
#include "FileTree.hpp"
#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "ITaskScheduler.hpp"
#include "Job.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageTypeReadJob.hpp"
#include "MessageWriter.hpp"
#include "ReadNetworkJob.hpp"
#include "TestPacketSize.hpp"

namespace {

using FastTransport::FileSystem::FileTree;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::TaskQueue::ITaskScheduler;
using FastTransport::TaskQueue::Job;
using FastTransport::TaskQueue::MessageTypeReadJob;
using FastTransport::TaskQueue::ReadNetworkJob;
using FastTransport::Test::FakeConnection;

constexpr auto KnownType = MessageType::RequestLookup;

// NOLINTBEGIN(cppcoreguidelines-rvalue-reference-param-not-moved)
class RecordingScheduler : public ITaskScheduler {
public:
    void Schedule(std::unique_ptr<Job>&& job) override { jobs.push_back(std::move(job)); }
    void Wait(std::stop_token /*stop*/) override { }
    void ScheduleMainJob(std::unique_ptr<FastTransport::TaskQueue::MainJob>&& /*job*/) override { }
    void ScheduleMainReadJob(std::unique_ptr<FastTransport::TaskQueue::MainReadJob>&& /*job*/) override { }
    void ScheduleWriteNetworkJob(std::unique_ptr<FastTransport::TaskQueue::WriteNetworkJob>&& /*job*/) override { }
    void ScheduleReadNetworkJob(std::unique_ptr<ReadNetworkJob>&& /*job*/) override { }
    void ScheduleDiskJob(std::unique_ptr<FastTransport::TaskQueue::DiskJob>&& /*job*/) override { }
    void ScheduleCacheTreeJob(std::unique_ptr<FastTransport::TaskQueue::CacheTreeJob>&& /*job*/) override { }
    void ReturnFreeRecvPackets(IPacket::List&& /*packets*/) override { }

    std::vector<std::unique_ptr<Job>> jobs; // NOLINT(misc-non-private-member-variables-in-classes)
};

// Knows one type, and notes the packets of the messages it gets.
class TestReadJob final : public MessageTypeReadJob {
public:
    TestReadJob(FileTree& fileTree, IPacket::List&& messages, std::vector<std::size_t>& dispatched)
        : MessageTypeReadJob(fileTree, std::move(messages))
        , _dispatched(dispatched)
    {
    }

protected:
    [[nodiscard]] std::unique_ptr<ReadNetworkJob> CreateNext(IPacket::List&& messages) override
    {
        return std::make_unique<TestReadJob>(GetFileTree(), std::move(messages), _dispatched.get());
    }
    bool DispatchSideSpecific(MessageType type, MessageReader&& reader, ITaskScheduler& /*scheduler*/) override
    {
        if (type != KnownType) {
            return false;
        }
        _dispatched.get().push_back(reader.GetPackets().size());
        return true;
    }

private:
    std::reference_wrapper<std::vector<std::size_t>> _dispatched;
};
// NOLINTEND(cppcoreguidelines-rvalue-reference-param-not-moved)

// `size` packets that say they are a message of `count`.
IPacket::List MakeMessage(std::uint32_t count, MessageType type, std::size_t size)
{
    auto packets = FastTransport::Test::CreateBuffers(size);
    for (auto& packet : packets) {
        packet->SetPayloadSize(FastTransport::Test::PayloadSize());
    }
    const auto payload = packets.front()->GetPayload();
    std::memcpy(payload.data(), &count, sizeof(count));
    std::memcpy(payload.subspan(MessageWriter::HeaderSize).data(), &type, sizeof(type));
    return packets;
}

// The program on the other side may be started anew.
class LosableConnection : public FakeConnection {
public:
    void ExpectRestart() override { _expectsRestart = true; }
    void Abandon() override
    {
        if (_expectsRestart) {
            isLost = true;
        } else {
            Close();
        }
    }
    [[nodiscard]] bool IsLost() const override { return isLost; }
    [[nodiscard]] bool Restart(std::stop_token /*stop*/) override
    {
        ++restarts;
        return true;
    }

    // NOLINTBEGIN(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    bool isLost = false;
    int restarts = 0;
    // NOLINTEND(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)

private:
    bool _expectsRestart = false;
};

class MessageTypeReadJobTest : public testing::Test {
protected:
    void Run(IPacket::List&& packets)
    {
        TestReadJob job(tree, std::move(packets), dispatched);
        job.ExecuteReadNetwork(connection.GetStop(), scheduler, connection);
    }

    // The connection is closed, all packets are back, and nothing goes on.
    void ExpectRefused(IPacket::List&& packets)
    {
        const std::size_t count = packets.size();
        Run(std::move(packets));
        EXPECT_TRUE(connection.IsClosed());
        EXPECT_EQ(connection.CountReturned(), count);
        EXPECT_TRUE(scheduler.jobs.empty());
        EXPECT_TRUE(dispatched.empty());
    }

    // It came before its turn (IConnection::Recv).
    static IPacket::List Ahead(IPacket::List&& message)
    {
        std::uint32_t place = 0;
        for (auto& packet : message) {
            packet->SetMessagePlace(++place);
        }
        return std::move(message);
    }

    // NOLINTBEGIN(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    FileTree tree { "/", std::filesystem::temp_directory_path() };
    LosableConnection connection;
    RecordingScheduler scheduler;
    std::vector<std::size_t> dispatched;
    // NOLINTEND(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
};

// A test for each: a connection is closed only once.
class WrongPacketCountTest : public MessageTypeReadJobTest, public testing::WithParamInterface<std::uint32_t> { }; // NOLINT(fuchsia-multiple-inheritance,misc-multiple-inheritance)
class UnknownTypeTest : public MessageTypeReadJobTest, public testing::WithParamInterface<int> { }; // NOLINT(fuchsia-multiple-inheritance,misc-multiple-inheritance)

} // namespace

// With 0 an empty list was read. With a large number the job waited for packets
// that never come.
TEST_P(WrongPacketCountTest, ClosesTheConnection)
{
    ExpectRefused(MakeMessage(GetParam(), KnownType, 3));
    EXPECT_EQ(connection.CountReceives(), 0) << "nothing to wait for";
}

INSTANTIATE_TEST_SUITE_P(MessageTypeReadJobTest, WrongPacketCountTest, testing::Values(0U, MessageTypeReadJob::MaxMessagePackets + 1, std::numeric_limits<std::uint32_t>::max()));

// It threw an exception: nobody read the connection any more. 1 and 2
// were the messages with the whole tree.
TEST_P(UnknownTypeTest, IsSkipped)
{
    // More packets have come than those of the message.
    Run(MakeMessage(2, static_cast<MessageType>(GetParam()), 5)); // NOLINT(clang-analyzer-optin.core.EnumCastOutOfRange)
    EXPECT_FALSE(connection.IsClosed());
    EXPECT_EQ(connection.CountReturned(), 2U) << "only those of the message";
    EXPECT_TRUE(dispatched.empty());
    EXPECT_EQ(scheduler.jobs.size(), 1U) << "the next one is read";
}

INSTANTIATE_TEST_SUITE_P(MessageTypeReadJobTest, UnknownTypeTest, testing::Values(0, 1, 2, 1000));

TEST_F(MessageTypeReadJobTest, FirstPacketTooShort)
{
    auto packets = MakeMessage(1, KnownType, 2);
    packets.front()->SetPayloadSize(MessageWriter::HeaderSize - 1);
    ExpectRefused(std::move(packets));
}

TEST_F(MessageTypeReadJobTest, MessageWithoutType)
{
    auto packets = MakeMessage(1, KnownType, 1);
    packets.front()->SetPayloadSize(MessageWriter::HeaderSize);
    ExpectRefused(std::move(packets));
}

// Recv does not wait then: the job asked it again and again.
TEST_F(MessageTypeReadJobTest, ClosedConnectionEndsTheReading)
{
    connection.Close();
    Run({});
    EXPECT_EQ(connection.CountReceives(), 1);
    EXPECT_TRUE(scheduler.jobs.empty());
}

TEST_F(MessageTypeReadJobTest, ClosedConnectionEndsAMessageInPart)
{
    connection.Close();
    Run(MakeMessage(3, KnownType, 1));
    EXPECT_EQ(connection.CountReceives(), 1);
    EXPECT_EQ(connection.CountReturned(), 1U);
    EXPECT_TRUE(scheduler.jobs.empty());
}

TEST_F(MessageTypeReadJobTest, GoodMessagesAreDispatched)
{
    for (const std::uint32_t count : { std::uint32_t { 1 }, MessageTypeReadJob::MaxMessagePackets }) {
        dispatched.clear();
        scheduler.jobs.clear();
        Run(MakeMessage(count, KnownType, count));
        EXPECT_EQ(dispatched, std::vector<std::size_t> { count });
        EXPECT_EQ(scheduler.jobs.size(), 1U) << "the next one is read";
        EXPECT_FALSE(connection.IsClosed());
    }
}

// They came into the middle of a message whose rest is not here yet.
TEST_F(MessageTypeReadJobTest, MessagesBeforeTheirTurnAreDispatchedAtOnce)
{
    auto split = MakeMessage(4, KnownType, 4);
    auto begin = split.TryGenerate(1);
    auto received = Ahead(MakeMessage(2, KnownType, 2));
    received.splice(Ahead(MakeMessage(3, KnownType, 3)));
    received.splice(split.TryGenerate(2));
    connection.Arrive(std::move(received));
    Run(std::move(begin));
    EXPECT_EQ(dispatched, (std::vector<std::size_t> { 2, 3 }));
    ASSERT_EQ(scheduler.jobs.size(), 1U) << "the next part is read";

    connection.Arrive(std::move(split));
    for (int runs = 0; runs < 2; ++runs) {
        const auto next = std::move(scheduler.jobs.back());
        scheduler.jobs.clear();
        dynamic_cast<ReadNetworkJob&>(*next).ExecuteReadNetwork(connection.GetStop(), scheduler, connection);
    }
    EXPECT_EQ(dispatched, (std::vector<std::size_t> { 2, 3, 4 })) << "no packet of another message is in it";
}

// Nothing else had arrived: the first packet of no packets was read.
TEST_F(MessageTypeReadJobTest, LostConnectionWithOnlyMessagesBeforeTheirTurn)
{
    connection.isLost = true;
    connection.Arrive(Ahead(MakeMessage(2, KnownType, 2)));
    Run({});
    EXPECT_EQ(dispatched, std::vector<std::size_t> { 2 });
    EXPECT_EQ(connection.restarts, 1);
}

TEST_F(MessageTypeReadJobTest, MessageBeforeItsTurnWithoutType)
{
    auto message = Ahead(MakeMessage(1, KnownType, 1));
    message.front()->SetPayloadSize(MessageWriter::HeaderSize);
    message.splice(MakeMessage(1, KnownType, 1));
    connection.Arrive(std::move(message));
    Run({});
    EXPECT_TRUE(connection.IsClosed());
    EXPECT_EQ(connection.CountReturned(), 2U);
    EXPECT_TRUE(dispatched.empty());
}

// Anyone who sees the packets can send one. The connection was closed, and every request
// waited until the unmount.
TEST_F(MessageTypeReadJobTest, AWrongMessageBeginsANewSession)
{
    connection.ExpectRestart();
    Run(MakeMessage(0, KnownType, 3));
    EXPECT_FALSE(connection.IsClosed());
    EXPECT_EQ(connection.restarts, 1);
    EXPECT_EQ(connection.CountReturned(), 3U);
    EXPECT_EQ(scheduler.jobs.size(), 1U) << "the next session is read";
}

#endif // __linux__
