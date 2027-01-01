#include <gtest/gtest.h>

#ifdef __linux__

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <ranges>
#include <span>
#include <sys/types.h>
#include <utility>
#include <vector>

#include "FakeConnection.hpp"
#include "FileSystem/ResponseDiskJob.hpp"
#include "FileSystem/ResponseFsyncJob.hpp"
#include "FileSystem/ResponseReadFileJob.hpp"
#include "FileTree.hpp"
#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "MessageReader.hpp"
#include "MessageWriter.hpp"
#include "OutgoingPacket.hpp"
#include "PacketNumber.hpp"
#include "RecvQueue.hpp"
#include "RecvQueueStatus.hpp"
#include "RemoteFileHandle.hpp"
#include "SendQueue.hpp"
#include "ServerJobHelpers.hpp"
#include "ServerTaskScheduler.hpp"
#include "TestPacketSize.hpp"
#include "TestTime.hpp"

namespace {

using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::RemoteFileId;
using FastTransport::Protocol::FirstPacketNumber;
using FastTransport::Protocol::InitialWindow;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::Protocol::PacketNumber;
using FastTransport::Protocol::RecvQueue;
using FastTransport::Protocol::RecvQueueStatus;
using FastTransport::Protocol::SendQueue;
using FastTransport::Protocol::SeqNumberType;
using FastTransport::Test::CreateBuffers;
using FastTransport::Test::PayloadSize;
using FastTransport::Test::TempDir;

constexpr auto AnyOrder = MessageWriter::AnyOrderBit;

IPacket::List MakeMessage(std::uint64_t messageId, std::size_t packets)
{
    MessageWriter writer(CreateBuffers(packets + 1));
    writer.SetId(messageId);
    const std::vector<std::byte> content((packets * PayloadSize()) - MessageWriter::HeaderSize, std::byte { 0xFF });
    writer.write(content.data(), content.size());
    return writer.GetWritedPackets();
}

// Numbers the packets as the sender does.
class Sender {
public:
    void Give(IPacket::List&& message) { _queue.SendPackets(std::move(message), true); }
    void GiveUrgent(IPacket::List&& message) { _queue.SendUrgentPackets(std::move(message)); }
    // In the order of their numbers.
    std::vector<IPacket::Ptr> Take(std::size_t count)
    {
        std::vector<IPacket::Ptr> result;
        auto packets = _queue.GetPacketsToSend(count);
        for (auto& packet : packets) {
            result.push_back(std::move(packet.GetPacket()));
        }
        return result;
    }
    void SetWindowEnd(PacketNumber end) { _queue.SetWindowEnd(FastTransport::Protocol::ToWire(end)); }

private:
    SendQueue _queue;
};

std::vector<SeqNumberType> PlacesOf(std::span<const IPacket::Ptr> packets)
{
    std::vector<SeqNumberType> places;
    std::ranges::transform(packets, std::back_inserter(places), [](const IPacket::Ptr& packet) { return packet->GetMessagePlace(); });
    return places;
}

class Receiver {
public:
    void Receive(IPacket::Ptr&& packet) { EXPECT_EQ(queue.AddPacket(std::move(packet)).first, RecvQueueStatus::New); }
    // What the application gets now: the numbers of the packets.
    std::vector<SeqNumberType> Deliver()
    {
        auto packets = TakePackets();
        std::vector<SeqNumberType> numbers;
        for (auto& packet : packets) {
            numbers.push_back(packet->GetSeqNumber());
            places.push_back(packet->GetMessagePlace());
        }
        return numbers;
    }
    IPacket::List TakePackets()
    {
        queue.ProccessUnorderedPackets();
        IPacket::List packets;
        queue.GetUserData().LockedSwap(packets);
        return packets;
    }

    // NOLINTBEGIN(misc-non-private-member-variables-in-classes)
    RecvQueue queue;
    std::vector<SeqNumberType> places;
    // NOLINTEND(misc-non-private-member-variables-in-classes)
};

using Numbers = std::vector<SeqNumberType>;

} // namespace

TEST(AnyOrderTest, SenderMarksThePlaces)
{
    Sender sender;
    sender.Give(MakeMessage(1, 2));
    sender.Give(MakeMessage(2U | AnyOrder, 3));
    sender.Give(MakeMessage(3U | AnyOrder, 1));
    sender.Give(MakeMessage(4, 1));
    // Not all at once: the later packets of a message do not begin one.
    Numbers places = PlacesOf(sender.Take(3));
    places.append_range(PlacesOf(sender.Take(10)));
    EXPECT_EQ(places, (Numbers { 0, 0, 1, 2, 3, 1, 0 }));
}

// The data of the second part, all ones, would be taken for an ID.
TEST(AnyOrderTest, SenderMarksThePlacesOfUrgentMessages)
{
    Sender sender;
    sender.GiveUrgent(MakeMessage(1, 3));
    EXPECT_EQ(PlacesOf(sender.Take(1)), (Numbers { 0 }));
    EXPECT_EQ(PlacesOf(sender.Take(2)), (Numbers { 0, 0 }));
    sender.GiveUrgent(MakeMessage(2U | AnyOrder, 3));
    sender.Give(MakeMessage(3, 1));
    EXPECT_EQ(PlacesOf(sender.Take(2)), (Numbers { 1, 2 }));
    EXPECT_EQ(PlacesOf(sender.Take(2)), (Numbers { 3, 0 }));
}

TEST(AnyOrderTest, AWholeMessageDoesNotWaitForALostPacket)
{
    Sender sender;
    sender.Give(MakeMessage(1, 2)); // 1, 2
    sender.Give(MakeMessage(2U | AnyOrder, 3)); // 3 - 5
    sender.Give(MakeMessage(3, 1)); // 6
    sender.Give(MakeMessage(4U | AnyOrder, 1)); // 7
    auto packets = sender.Take(10);
    Receiver receiver;
    // 2 is lost. The order in which the others arrive does not matter.
    receiver.Receive(std::move(packets[0]));
    receiver.Receive(std::move(packets[4]));
    receiver.Receive(std::move(packets[2]));
    EXPECT_EQ(receiver.Deliver(), Numbers { 1 }) << "a part is not given";
    receiver.Receive(std::move(packets[5]));
    receiver.Receive(std::move(packets[6]));
    receiver.Receive(std::move(packets[3]));
    EXPECT_EQ(receiver.Deliver(), (Numbers { 7, 3, 4, 5 })) << "6 keeps the order";
    EXPECT_EQ(receiver.places, (Numbers { 0, 1, 1, 2, 3 }));
    EXPECT_EQ(receiver.queue.GetLastAck(), 1U);
    EXPECT_EQ(receiver.queue.CountOutOfOrder(), 1U) << "only 6 waits";

    // It was sent once more though it had arrived.
    IPacket::Ptr again = std::move(CreateBuffers(1).front());
    again->SetSeqNumber(4);
    again->SetMessagePlace(2);
    EXPECT_EQ(receiver.queue.AddPacket(std::move(again)).first, RecvQueueStatus::Duplicated);

    receiver.Receive(std::move(packets[1]));
    EXPECT_EQ(receiver.Deliver(), (Numbers { 2, 6 })) << "the others are not given twice";
    EXPECT_EQ(receiver.queue.GetLastAck(), 7U);
    EXPECT_EQ(receiver.queue.CountOutOfOrder(), 0U);
}

// The application has its beginning, and gets the rest in the same way.
TEST(AnyOrderTest, AMessageThatHasBegunGoesOnInOrder)
{
    Sender sender;
    sender.Give(MakeMessage(1U | AnyOrder, 3));
    auto packets = sender.Take(10);
    Receiver receiver;
    receiver.Receive(std::move(packets[0]));
    EXPECT_EQ(receiver.Deliver(), Numbers { 1 });
    receiver.Receive(std::move(packets[2]));
    EXPECT_TRUE(receiver.Deliver().empty());
    receiver.Receive(std::move(packets[1]));
    EXPECT_EQ(receiver.Deliver(), (Numbers { 2, 3 }));
    EXPECT_EQ(receiver.places, (Numbers { 0, 0, 0 })) << "it came in its turn";
}

// The other side makes a mistake: no packet is lost or given twice for it.
TEST(AnyOrderTest, WrongPlacesDoNoHarm)
{
    const auto packet = [](SeqNumberType number, SeqNumberType place, std::uint32_t count) {
        IPacket::Ptr result = std::move(CreateBuffers(1).front());
        result->SetSeqNumber(number);
        result->SetMessagePlace(place);
        std::memcpy(result->GetPayload().data(), &count, sizeof(count));
        return result;
    };
    Receiver receiver;
    receiver.Receive(packet(2, 1, 2));
    receiver.Receive(packet(4, 3, 0)); // the third of two
    receiver.Receive(packet(5, 9, 0)); // it would begin before the first packet of all
    receiver.Receive(packet(6, 1, 0));
    receiver.Receive(packet(7, 1, std::numeric_limits<std::uint32_t>::max()));
    receiver.Receive(packet(8, std::numeric_limits<SeqNumberType>::max(), 1));
    EXPECT_TRUE(receiver.Deliver().empty());
    receiver.Receive(packet(3, 0, 0));
    receiver.Receive(packet(1, 0, 0));
    EXPECT_EQ(receiver.Deliver(), (Numbers { 1, 2, 3, 4, 5, 6, 7, 8 }));
}

// What went to the application before its turn has used the credit too.
TEST(AnyOrderTest, TheCreditIsRightInTheNextSession)
{
    Sender sender;
    sender.Give(MakeMessage(1, 1));
    sender.Give(MakeMessage(2, 1));
    sender.Give(MakeMessage(3U | AnyOrder, 4));
    auto packets = sender.Take(10);
    Receiver receiver;
    receiver.Receive(std::move(packets[0]));
    for (std::size_t index = 2; index < packets.size(); ++index) {
        receiver.Receive(std::move(packets[index]));
    }
    const std::size_t delivered = receiver.Deliver().size();
    EXPECT_EQ(delivered, 5U);
    receiver.queue.AddCredit(delivered);
    EXPECT_TRUE(receiver.queue.Reset().empty());
    EXPECT_EQ(receiver.queue.AnnounceWindow(), FirstPacketNumber + InitialWindow);

    // Nothing is left of the marks.
    Sender next;
    next.Give(MakeMessage(1, 6));
    for (auto& packet : next.Take(10)) {
        receiver.Receive(std::move(packet));
    }
    EXPECT_EQ(receiver.Deliver(), (Numbers { 1, 2, 3, 4, 5, 6 }));
}

namespace {

std::uint32_t CountOf(const IPacket::Ptr& packet)
{
    std::uint32_t count = 0;
    std::memcpy(&count, packet->GetPayload().data(), sizeof(count));
    return count;
}

std::uint64_t IdOf(const IPacket::Ptr& packet) { return MessageWriter::ReadId(*packet) & ~MessageWriter::FlagBits; }

// Takes the messages apart as the application does, and counts them.
class Application {
public:
    explicit Application(std::uint64_t messages)
        : _received(messages + 1)
    {
    }

    void Read(IPacket::List&& packets, RecvQueue& queue)
    {
        while (!packets.empty() && packets.front()->GetMessagePlace() != 0) {
            auto message = packets.TryGenerate(CountOf(packets.front()));
            SeqNumberType place = 0;
            for (auto& packet : message) {
                ASSERT_EQ(packet->GetMessagePlace(), ++place);
            }
            ASSERT_NE(MessageWriter::ReadId(*message.front()) & AnyOrder, 0U);
            ++_ahead;
            Take(std::move(message), queue);
        }
        _inOrder.splice(std::move(packets));
        while (!_inOrder.empty() && CountOf(_inOrder.front()) <= _inOrder.size()) {
            auto message = _inOrder.TryGenerate(CountOf(_inOrder.front()));
            const auto messageId = IdOf(message.front());
            ASSERT_GT(messageId, std::exchange(_lastInOrder, messageId));
            Take(std::move(message), queue);
        }
    }

    [[nodiscard]] std::uint64_t CountAll() const { return _all; }
    [[nodiscard]] std::uint64_t CountAhead() const { return _ahead; }
    [[nodiscard]] bool HasEachOnce() const
    {
        return std::ranges::all_of(_received | std::views::drop(1), [](int count) { return count == 1; });
    }

private:
    void Take(IPacket::List&& message, RecvQueue& queue)
    {
        for (auto& packet : message) {
            ASSERT_EQ(packet->GetMessagePlace() == 0, message.front()->GetMessagePlace() == 0);
        }
        ++_received.at(IdOf(message.front()));
        ++_all;
        queue.AddCredit(MessageReader(std::move(message)).GetPackets().size());
    }

    std::vector<int> _received;
    IPacket::List _inOrder;
    std::uint64_t _lastInOrder = 0;
    std::uint64_t _ahead = 0;
    std::uint64_t _all = 0;
};

} // namespace

// Loss and another order all the time, for longer than the queue has slots.
TEST(AnyOrderTest, EachMessageComesOnceAndWhole)
{
    constexpr std::uint64_t Messages = 20000;
    constexpr PacketNumber QueueSlots = FastTransport::Protocol::RecvQueue::DefaultSlots;
    constexpr std::size_t Credit = 3000;
    std::mt19937 random(1); // NOLINT(bugprone-random-generator-seed, cert-msc32-c, cert-msc51-cpp): the same each time
    const auto chance = [&random](unsigned percent) { return random() % 100 < percent; };

    Sender sender;
    Receiver receiver;
    receiver.queue.AddCredit(Credit);
    Application application(Messages);
    std::multimap<std::size_t, IPacket::Ptr> onTheWay;
    std::uint64_t given = 0;
    for (std::size_t now = 0; application.CountAll() < Messages && !HasFatalFailure(); ++now) {
        ASSERT_LT(now, Messages * 10) << "it does not go on: " << application.CountAll();
        for (int i = 0; i < 20 && given < Messages; ++i) {
            ++given;
            sender.Give(MakeMessage(given | (chance(70) ? AnyOrder : 0), 1 + (random() % 8)));
        }
        sender.SetWindowEnd(receiver.queue.AnnounceWindow());
        for (auto& packet : sender.Take(100)) {
            // A lost one comes when it is sent again.
            onTheWay.emplace(now + (random() % 3) + (chance(5) ? 20 : 0), std::move(packet));
        }
        while (!onTheWay.empty() && onTheWay.begin()->first <= now) {
            receiver.Receive(std::move(onTheWay.begin()->second));
            onTheWay.erase(onTheWay.begin());
        }
        application.Read(receiver.TakePackets(), receiver.queue);
    }
    EXPECT_TRUE(application.HasEachOnce());
    EXPECT_GT(application.CountAhead(), Messages / 10);
    EXPECT_GT(receiver.queue.GetLastAck(), QueueSlots);
    EXPECT_EQ(receiver.queue.CountOutOfOrder(), 0U);
}

namespace {

// Notes the IDs of what is sent, with their flags.
class SentIds : public FastTransport::Test::FakeConnection {
public:
    void Send(FastTransport::Protocol::IPacket::List&& data) override
    {
        if (data.empty()) {
            return;
        }
        {
            const std::scoped_lock lock(_mutex);
            _sent.push_back(MessageWriter::ReadId(*data.front()));
            _changed.notify_all();
        }
        FakeConnection::Send(std::move(data));
    }
    [[nodiscard]] std::uint64_t WaitForNext()
    {
        std::unique_lock lock(_mutex);
        if (!_changed.wait_for(lock, FastTransport::Test::TimeLimit(std::chrono::seconds(5)), [this] { return _sent.size() > _seen; })) {
            ADD_FAILURE() << "no answer";
            return 0;
        }
        return _sent.at(_seen++);
    }

private:
    std::mutex _mutex;
    std::condition_variable _changed;
    std::vector<std::uint64_t> _sent;
    std::size_t _seen = 0;
};

} // namespace

// An fsync tells of the writes before it, whose errors must be there first.
TEST(AnyOrderTest, OnlyReadsAreAnsweredInAnyOrder)
{
    const TempDir dir;
    FileTree tree { std::filesystem::path(dir.Path()), dir.Path() / "cache" };
    SentIds connection;
    connection.AddFreeSendPackets(CreateBuffers(3000));
    FastTransport::TaskQueue::ServerTaskScheduler scheduler(connection, tree);
    const auto answerTo = [&](std::unique_ptr<FastTransport::TaskQueue::ResponseDiskJob> job, MessageWriter& request) {
        job->InitReader(MessageReader(request.GetWritedPackets()));
        scheduler.Schedule(std::move(job));
        return connection.WaitForNext();
    };
    const auto file = static_cast<RemoteFileId>(77); // NOLINT(clang-analyzer-optin.core.EnumCastOutOfRange)

    MessageWriter read(CreateBuffers(2));
    read.SetId(5);
    read << std::uint64_t { 1 } << std::size_t { 4096 } << off_t { 0 } << off_t { 0 } << file;
    EXPECT_EQ(answerTo(std::make_unique<FastTransport::TaskQueue::ResponseReadFileJob>(), read), 5U | AnyOrder);

    MessageWriter sync(CreateBuffers(2));
    sync.SetId(6);
    sync << std::uint64_t { 1 } << file << false << std::span<const std::uint64_t>();
    EXPECT_EQ(answerTo(std::make_unique<FastTransport::TaskQueue::ResponseFsyncJob>(), sync), 6U);
}

#endif // __linux__
