#include "RequestLog.hpp"
#include <gtest/gtest.h>

#ifdef __linux__

#include <cstddef>
#include <cstdint>
#include <fuse3/fuse_lowlevel.h>
#include <vector>

#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "UDPQueue.hpp"

namespace {

using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::Protocol::UDPQueue;
using FastTransport::TaskQueue::RequestLog;

// Adds a request that begins as `type` does; returns its ID.
std::uint64_t Add(RequestLog& log, MessageType type, std::uint64_t first)
{
    const auto requestId = log.NextId();
    MessageWriter writer(UDPQueue::CreateBuffers(2));
    writer << type << first;
    log.Add(writer.CopyWritten(), {});
    return requestId;
}

} // namespace

TEST(RequestLogTest, AnsweredRequestsAreDropped)
{
    RequestLog log;
    const auto first = Add(log, MessageType::RequestLookup, 1);
    const auto second = Add(log, MessageType::RequestRead, 2);
    const auto third = Add(log, MessageType::RequestWrite, 3);
    log.Answered(third);
    log.Answered(first);
    ASSERT_EQ(log.Size(), 1U) << "a read may be answered after a later request";
    EXPECT_EQ(log.GetRequests().begin()->first, second);
    EXPECT_EQ(RequestLog::TypeOf(log.GetRequests().begin()->second.content), MessageType::RequestRead);
}

// They have no answer: that to a later request tells that they were done.
TEST(RequestLogTest, RequestsWithoutAnswer)
{
    RequestLog log;
    const auto before = Add(log, MessageType::RequestLookup, 1);
    Add(log, MessageType::RequestSetTimes, 1);
    log.Answered(before);
    EXPECT_EQ(log.Size(), 1U) << "it came later than the answered one";
    const auto later = Add(log, MessageType::RequestLookup, 1);
    Add(log, MessageType::RequestSetTimes, 1);
    log.Answered(later);
    EXPECT_EQ(log.Size(), 1U);
}

// A new server is told what this would tell it.
TEST(RequestLogTest, ForgetsAreNotRepeated)
{
    RequestLog log;
    Add(log, MessageType::RequestForgetMulti, 0);
    EXPECT_EQ(log.Size(), 0U);
    Add(log, MessageType::RequestOpen, 1);
    EXPECT_EQ(log.Size(), 1U);
}

// Nobody answers an open the client did not wait for: the answer to anything
// later shows that it was done.
TEST(RequestLogTest, SilentOpenIsKeptUntilALaterAnswer)
{
    RequestLog log;
    Add(log, MessageType::RequestOpen, 0);
    EXPECT_EQ(log.Size(), 1U);
    const auto later = Add(log, MessageType::RequestLookup, 1);
    log.Answered(later);
    EXPECT_EQ(log.Size(), 0U);
}

TEST(RequestLogTest, MessageIsRepeatedAsItWas)
{
    std::vector<std::byte> data(5000);
    for (std::size_t i = 0; i < data.size(); ++i) {
        data[i] = static_cast<std::byte>(i % 251);
    }
    MessageWriter first(UDPQueue::CreateBuffers(10));
    EXPECT_TRUE(first.CopyWritten().empty());
    first.SetId(5);
    first << MessageType::RequestWrite;
    first.write(data.data(), data.size());
    const auto content = first.CopyWritten();
    EXPECT_EQ(content.size(), sizeof(MessageType) + data.size());
    const MessageReader original(first.GetWritedPackets());
    EXPECT_EQ(original.GetId(), 5U);
    EXPECT_FALSE(original.IsRepeated());

    MessageWriter second(UDPQueue::CreateBuffers(10));
    second.SetId(5U | MessageWriter::RepeatedBit);
    second.write(content.data(), content.size());
    MessageReader reader(second.GetWritedPackets());
    EXPECT_EQ(reader.GetId(), 5U);
    EXPECT_TRUE(reader.IsRepeated());
    MessageType type {};
    std::vector<std::byte> received(data.size());
    reader >> type;
    reader.read(received.data(), received.size());
    EXPECT_EQ(type, MessageType::RequestWrite);
    EXPECT_EQ(received, data);
}

#endif // __linux__
