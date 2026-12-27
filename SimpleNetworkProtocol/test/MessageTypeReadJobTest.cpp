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
#include "UDPQueue.hpp"

namespace {

using FastTransport::FileSystem::FileTree;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::MaxPayloadSize;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::Protocol::UDPQueue;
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
    void ReturnFreeDiskPackets(IPacket::List&& /*packets*/) override { }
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
    auto packets = UDPQueue::CreateBuffers(size);
    for (auto& packet : packets) {
        packet->SetPayloadSize(MaxPayloadSize);
    }
    const auto payload = packets.front()->GetPayload();
    std::memcpy(payload.data(), &count, sizeof(count));
    std::memcpy(payload.subspan(MessageWriter::HeaderSize).data(), &type, sizeof(type));
    return packets;
}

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

    // NOLINTBEGIN(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    FileTree tree { "/", std::filesystem::temp_directory_path() };
    FakeConnection connection;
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

// It threw an exception: nobody read the connection any more. The tree messages
// would replace the root.
TEST_P(UnknownTypeTest, IsSkipped)
{
    // More packets have come than those of the message.
    Run(MakeMessage(2, static_cast<MessageType>(GetParam()), 5)); // NOLINT(clang-analyzer-optin.core.EnumCastOutOfRange)
    EXPECT_FALSE(connection.IsClosed());
    EXPECT_EQ(connection.CountReturned(), 2U) << "only those of the message";
    EXPECT_TRUE(dispatched.empty());
    EXPECT_EQ(scheduler.jobs.size(), 1U) << "the next one is read";
}

INSTANTIATE_TEST_SUITE_P(MessageTypeReadJobTest, UnknownTypeTest, testing::Values(0, static_cast<int>(MessageType::RequestTree), static_cast<int>(MessageType::ResponseTree), 1000));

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

#endif // __linux__
