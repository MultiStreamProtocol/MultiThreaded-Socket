#include "RequestLog.hpp"
#include "SharedData.hpp"
#include "TestPacketSize.hpp"
#include <gtest/gtest.h>

#ifdef __linux__

#include <array>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <span>
#include <vector>

#include "ChangeJournal.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"

namespace {

using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::TaskQueue::ChangeJournal;
using FastTransport::TaskQueue::JournalContext;
using FastTransport::TaskQueue::RequestLog;

// Adds a request that begins as `type` does; returns its ID.
std::uint64_t Add(RequestLog& log, MessageType type, std::uint64_t first, bool overtakes)
{
    const auto requestId = log.NextId();
    MessageWriter writer(FastTransport::Test::CreateBuffers(2));
    writer << type << first;
    log.Add(writer, {}, {}, nullptr, overtakes);
    return requestId;
}

std::uint64_t Add(RequestLog& log, MessageType type, std::uint64_t first)
{
    return Add(log, type, first, false);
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
    EXPECT_EQ(RequestLog::TypeOf(*log.GetRequests().begin()->second.head), MessageType::RequestRead);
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

// The answer to a request that went ahead of others says nothing of them.
TEST(RequestLogTest, OvertakenRequestsAreKept)
{
    RequestLog log;
    const auto write = Add(log, MessageType::RequestWrite, 1);
    Add(log, MessageType::RequestSetTimes, 1);
    Add(log, MessageType::RequestOpen, 0, true);
    const auto read = Add(log, MessageType::RequestRead, 1, true);
    const auto last = Add(log, MessageType::RequestLookup, 1);
    log.Answered(read);
    EXPECT_EQ(log.Size(), 3U) << "only the open before it was done too";
    EXPECT_EQ(log.GetDone(), 0U);
    log.Answered(write);
    EXPECT_EQ(log.Size(), 2U);
    EXPECT_EQ(log.GetDone(), write);
    log.Answered(last);
    EXPECT_EQ(log.Size(), 0U);
    EXPECT_EQ(log.GetDone(), last);
}

// The answer to a request done ahead of its order tells nothing of the others.
TEST(RequestLogTest, HurriedRequestsDoNotCountForThoseBefore)
{
    RequestLog log;
    const auto other = Add(log, MessageType::RequestWrite, 1);
    const auto opened = Add(log, MessageType::RequestOpen, 0);
    const auto write = Add(log, MessageType::RequestWrite, 2);
    EXPECT_TRUE(log.OthersWait(std::array { opened, write }));
    EXPECT_FALSE(log.OthersWait(std::array { other, opened, write }));
    EXPECT_TRUE(log.Hurry(std::array { opened, write }));
    log.Answered(write);
    EXPECT_EQ(log.GetDone(), 0U);
    EXPECT_TRUE(log.IsPending(other) && log.IsPending(opened));
    EXPECT_FALSE(log.IsPending(write));

    const auto last = Add(log, MessageType::RequestLookup, 1);
    log.Answered(other);
    log.Answered(last);
    EXPECT_EQ(log.GetDone(), last);
    EXPECT_EQ(log.Size(), 0U);
}

TEST(RequestLogTest, OnlySoManyRequestsAreHurried)
{
    RequestLog log;
    const auto other = Add(log, MessageType::RequestWrite, 1);
    std::vector<std::uint64_t> requests;
    for (std::size_t i = 0; i <= MaxHurriedRequests; ++i) {
        requests.push_back(Add(log, MessageType::RequestWrite, 1));
    }
    EXPECT_FALSE(log.Hurry(requests));
    const std::span<const std::uint64_t> most = std::span(requests).subspan(1);
    EXPECT_TRUE(log.Hurry(most));
    EXPECT_TRUE(log.Hurry(most)) << "the same ones";
    EXPECT_FALSE(log.Hurry(std::span(requests).first(1)));
    for (const auto request : most) {
        log.Answered(request);
    }
    log.Answered(other);
    EXPECT_FALSE(log.Hurry(std::span(requests).first(1))) << "the server still notes the others";
    log.Answered(Add(log, MessageType::RequestLookup, 1));
    EXPECT_TRUE(log.Hurry(std::array { Add(log, MessageType::RequestWrite, 1) }));

    // The server holds them all until the fsync comes.
    std::vector<std::uint64_t> large;
    const std::vector<std::byte> content(1024UL * 1024);
    const auto data = FastTransport::Test::MakeSharedData(content);
    for (std::size_t bytes = 0; bytes < RequestLog::MaxHurriedBytes; bytes += content.size()) {
        large.push_back(log.NextId());
        MessageWriter writer(FastTransport::Test::CreateBuffers(900));
        writer << MessageType::RequestWrite << large.size();
        writer.write(content.data(), content.size());
        log.Add(writer, {}, {}, data, false);
    }
    EXPECT_FALSE(log.Hurry(large));
    EXPECT_TRUE(log.Hurry(std::span(large).subspan(1)));
}

// Requests sent again go in the order of their IDs.
TEST(RequestLogTest, RepeatedRequestsOvertakeNothing)
{
    RequestLog log;
    Add(log, MessageType::RequestSetTimes, 1);
    Add(log, MessageType::RequestOpen, 0, true);
    Add(log, MessageType::RequestSetTimes, 1);
    const auto read = Add(log, MessageType::RequestRead, 1, true);
    log.DropDone(1);
    EXPECT_EQ(log.Size(), 3U);
    log.Answered(read);
    EXPECT_EQ(log.Size(), 0U);
    EXPECT_EQ(log.GetDone(), read);
}

// The data of a write is shared with the cache, or is in the journal only.
TEST(RequestLogTest, DataIsNotCopied)
{
    const auto directory = std::filesystem::temp_directory_path() / "request_log_journal";
    std::filesystem::remove_all(directory);
    {
        ChangeJournal journal(directory);
        journal.SetOwner(1, 1);
        RequestLog log(&journal);
        std::vector<std::byte> bytes(5000);
        for (std::size_t i = 0; i < bytes.size(); ++i) {
            bytes[i] = static_cast<std::byte>(i % 251);
        }
        auto data = FastTransport::Test::MakeSharedData(bytes);
        const std::weak_ptr<FastTransport::Protocol::SharedPackets> packets = data;
        JournalContext context;
        context.needed = true;
        std::vector<std::byte> sent;
        for (const bool journaled : { false, true }) {
            (void)log.NextId();
            MessageWriter writer(FastTransport::Test::CreateBuffers(10));
            writer << MessageType::RequestWrite;
            writer << std::span<const std::byte>(bytes);
            sent = writer.CopyWritten();
            log.Add(writer, {}, journaled ? context : JournalContext {}, data, false);
        }
        int written = 0;
        const auto check = [&] {
            for (const auto& [requestId, request] : log.GetRequests()) {
                EXPECT_LT(request.head->size(), 100U);
                EXPECT_EQ(request.size, sent.size());
                if (const auto kept = log.GetPackets(requestId, request); kept != nullptr) {
                    EXPECT_EQ(kept, packets.lock()) << requestId;
                    continue;
                }
                ++written;
                MessageWriter writer(FastTransport::Test::CreateBuffers(10));
                log.Write(requestId, request, writer);
                EXPECT_EQ(writer.CopyWritten(), sent) << requestId;
            }
        };
        data.reset();
        check();
        journal.Drain();
        EXPECT_EQ(packets.use_count(), 1) << "the write that is not in the journal";
        written = 0;
        check();
        EXPECT_EQ(written, 1);
        log.Answered(1);
        EXPECT_TRUE(packets.expired());
        log.Answered(2);
        EXPECT_EQ(journal.Size(), 0U);
    }
    std::filesystem::remove_all(directory);
}

TEST(RequestLogTest, MessageIsRepeatedAsItWas)
{
    std::vector<std::byte> data(5000);
    for (std::size_t i = 0; i < data.size(); ++i) {
        data[i] = static_cast<std::byte>(i % 251);
    }
    MessageWriter first(FastTransport::Test::CreateBuffers(10));
    EXPECT_TRUE(first.CopyWritten().empty());
    first.SetId(5);
    first << MessageType::RequestWrite;
    first.write(data.data(), data.size());
    const auto content = first.CopyWritten();
    EXPECT_EQ(content.size(), sizeof(MessageType) + data.size());
    const MessageReader original(first.GetWritedPackets());
    EXPECT_EQ(original.GetId(), 5U);
    EXPECT_FALSE(original.IsRepeated());

    MessageWriter second(FastTransport::Test::CreateBuffers(10));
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
