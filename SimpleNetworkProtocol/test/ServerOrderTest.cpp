#include <gtest/gtest.h>

#ifdef __linux__

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <semaphore>
#include <set>
#include <span>
#include <stop_token>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "ConnectionAddr.hpp"
#include "FastTransportProtocol.hpp"
#include "FileSystem/ResponseDiskJob.hpp"
#include "FileTree.hpp"
#include "IPacket.hpp"
#include "MessageReader.hpp"
#include "MessageWriter.hpp"
#include "ResponseFuseNetworkJob.hpp"
#include "ServerTaskScheduler.hpp"
#include "TestPacketSize.hpp"
#include "WrittenPlace.hpp"

using namespace std::chrono_literals;

namespace {

using FastTransport::FileSystem::FileTree;
using FastTransport::Protocol::ConnectionAddr;
using FastTransport::Protocol::FastTransportContext;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::TaskQueue::ResponseDiskJob;
using FastTransport::TaskQueue::ResponseFuseNetworkJob;
using FastTransport::TaskQueue::ServerTaskScheduler;
using FastTransport::TaskQueue::WrittenPlace;

using Body = std::function<void()>;

// Jobs that change nothing, run on the main queue, on a disk queue, and as a write.
class MainRequest : public ResponseFuseNetworkJob {
public:
    MainRequest(Body body, bool changes)
        : _body(std::move(body))
        , _changes(changes)
    {
    }
    Message ExecuteResponse(std::stop_token /*stop*/, Writer& /*writer*/, FileTree& /*fileTree*/) override
    {
        _body();
        return {};
    }
    [[nodiscard]] bool ChangesFiles() const override { return _changes; }

private:
    Body _body;
    bool _changes;
};

class DiskRequest : public ResponseDiskJob {
public:
    DiskRequest(Body body, bool write)
        : _body(std::move(body))
        , _write(write)
    {
    }
    void ReadRequest() override { }
    [[nodiscard]] std::size_t GetWriterPacketsNeeded(std::size_t /*payloadSize*/) const override { return 1; }
    Message ExecuteResponse(std::stop_token /*stop*/, Writer& /*writer*/, FileTree& /*fileTree*/) override
    {
        _body();
        return {};
    }
    [[nodiscard]] bool ChangesFiles() const override { return _write; }
    [[nodiscard]] std::span<const std::uint64_t> GetNeededRequests() const override { return needed; }

    [[nodiscard]] WrittenPlace GetWrittenPlace(FileTree& /*fileTree*/) const override { return place; }

    WrittenPlace place; // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    std::vector<std::uint64_t> needed; // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)

private:
    Body _body;
    bool _write;
};

// Notes the packets for its answer and gives them back. `used` is told when they are
// free again: the job is destroyed after that.
class PacketsRequest : public DiskRequest {
public:
    using Packets = std::set<const FastTransport::Protocol::IPacket*>;

    explicit PacketsRequest(std::promise<Packets>&& used)
        : DiskRequest({}, false)
        , _used(std::move(used))
    {
    }
    PacketsRequest(const PacketsRequest&) = delete;
    PacketsRequest(PacketsRequest&&) = delete;
    PacketsRequest& operator=(const PacketsRequest&) = delete;
    PacketsRequest& operator=(PacketsRequest&&) = delete;
    ~PacketsRequest() override { _used.set_value(std::move(_packets)); }

    [[nodiscard]] std::size_t GetWriterPacketsNeeded(std::size_t /*payloadSize*/) const override { return Count + 1; }
    Message ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& /*fileTree*/) override
    {
        auto packets = writer.GetDataPackets(Count);
        for (const auto& packet : packets) {
            _packets.insert(packet.get());
        }
        return packets;
    }

    static constexpr std::size_t Count = 16;

private:
    std::promise<Packets> _used;
    Packets _packets;
};

class ServerOrderTest : public testing::Test {
protected:
    static constexpr auto Patience = 10s;
    static constexpr const char* Folder = "/tmp/test_server_order";

    ServerOrderTest()
    {
        std::filesystem::remove_all(Folder);
        std::filesystem::create_directories(std::filesystem::path(Folder) / "cache");
        tree = std::make_unique<FileTree>(Folder, std::filesystem::path(Folder) / "cache");
        connection->AddFreeSendPackets(FastTransport::Test::CreateBuffers(3000));
        scheduler = std::make_unique<ServerTaskScheduler>(*connection, *tree);
    }

    void Send(std::unique_ptr<ResponseFuseNetworkJob> job, std::uint64_t flags)
    {
        MessageWriter writer(FastTransport::Test::CreateBuffers(1));
        writer.SetId(++last | flags);
        writer << 0;
        job->InitReader(MessageReader(writer.GetWritedPackets()));
        scheduler->Schedule(std::move(job));
    }
    Body Note(char name)
    {
        return [this, name] {
            {
                const std::scoped_lock lock(mutex);
                order += name;
            }
            done.release();
        };
    }
    void SendMain(char name, std::uint64_t flags = 0) { Send(std::make_unique<MainRequest>(Note(name), true), flags); } // NOLINT(fuchsia-default-arguments-declarations)
    void SendRead(char name, std::uint64_t flags = 0) { Send(std::make_unique<DiskRequest>(Note(name), false), flags); } // NOLINT(fuchsia-default-arguments-declarations)
    void SendSync(char name, std::vector<std::uint64_t> needed)
    {
        auto sync = std::make_unique<DiskRequest>(Note(name), false);
        sync->needed = std::move(needed);
        Send(std::move(sync), MessageWriter::OvertakesBit);
    }
    void SendWrite(char name) { Send(std::make_unique<DiskRequest>(Note(name), true), 0); }
    // A write the disk does not finish until `disk` is released.
    void SendSlowWrite(char name)
    {
        Send(std::make_unique<DiskRequest>([this, note = Note(name)] {
            disk.acquire();
            note();
        },
                 true),
            0);
    }
    void SendWriteTo(std::uint64_t file, Body body)
    {
        auto write = std::make_unique<DiskRequest>(std::move(body), true);
        write->place = { .file = file };
        Send(std::move(write), 0);
    }
    std::string WaitFor(std::size_t count)
    {
        while (count-- > 0) {
            if (!done.try_acquire_for(Patience)) {
                ADD_FAILURE() << "a request does not run";
                break;
            }
        }
        const std::scoped_lock lock(mutex);
        return order;
    }

    // NOLINTBEGIN(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    FastTransportContext context { ConnectionAddr("127.0.0.1", 44600), FastTransport::Test::PayloadSize() };
    FastTransport::Protocol::IConnection::Ptr connection = context.Connect(ConnectionAddr("127.0.0.1", 44700));
    std::unique_ptr<FileTree> tree;
    std::uint64_t last = 0;
    std::mutex mutex;
    std::string order;
    std::counting_semaphore<> done { 0 };
    std::counting_semaphore<> disk { 0 };
    std::unique_ptr<ServerTaskScheduler> scheduler;
    // NOLINTEND(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
};

} // namespace

// Lookups waited until the disk had taken the writes before them.
TEST_F(ServerOrderTest, OnlyWhatOvertakesDoesNotWaitForTheDisk)
{
    SendSlowWrite('w');
    SendMain('a');
    SendWrite('x');
    SendRead('b');
    SendMain('U', MessageWriter::OvertakesBit);
    SendRead('V', MessageWriter::OvertakesBit);
    const auto overtook = WaitFor(2);
    EXPECT_TRUE(overtook == "UV" || overtook == "VU") << overtook;
    std::this_thread::sleep_for(50ms);
    EXPECT_EQ(WaitFor(0).size(), 2U) << "the others wait";
    disk.release();
    EXPECT_EQ(WaitFor(4).substr(2), "waxb");
}

// They went to the end of those the main queue keeps, and so round the whole pool: none was
// in the cache of the CPU any more when its turn came.
TEST_F(ServerOrderTest, PacketsUsedLastAreTakenFirst)
{
    const auto use = [this] {
        std::promise<PacketsRequest::Packets> used;
        auto packets = used.get_future();
        Send(std::make_unique<PacketsRequest>(std::move(used)), MessageWriter::OvertakesBit);
        EXPECT_EQ(packets.wait_for(Patience), std::future_status::ready);
        return packets.get();
    };
    const auto first = use();
    EXPECT_EQ(first.size(), PacketsRequest::Count);
    EXPECT_EQ(use(), first);
    EXPECT_EQ(use(), first);
}

// What the fsync needs, a write and a main request that wait and one that came
// ahead of its order, is done at once and in order; the rest keeps its order.
TEST_F(ServerOrderTest, FsyncWaitsOnlyForWhatItNeeds)
{
    SendSlowWrite('w'); // 1
    SendMain('a'); // 2
    SendMain('M'); // 3
    SendWrite('x'); // 4
    SendWrite('N'); // 5
    last = 6;
    Send(std::make_unique<DiskRequest>(Note('O'), true), MessageWriter::HurriedBit); // 7
    SendSync('S', { 3, 5, 7 });
    EXPECT_EQ(WaitFor(4), "MNOS");
    last = 5;
    SendMain('b'); // 6
    last = 8;
    SendWrite('y'); // 9
    std::this_thread::sleep_for(50ms);
    EXPECT_EQ(WaitFor(0), "MNOS") << "the others wait for the disk";
    disk.release();
    EXPECT_EQ(WaitFor(5), "MNOSwaxby");
}

// The write is with the disk already, or done.
TEST_F(ServerOrderTest, FsyncWaitsForAWriteThatHasBegun)
{
    SendSlowWrite('w'); // 1
    std::this_thread::sleep_for(50ms);
    SendSync('S', { 1 });
    SendMain('U', MessageWriter::OvertakesBit);
    EXPECT_EQ(WaitFor(1), "U");
    disk.release();
    EXPECT_EQ(WaitFor(2), "UwS");
    SendSync('T', { 1 });
    EXPECT_EQ(WaitFor(1), "UwST");
}

// The connection was lost before the fsync arrived: it is sent again, in order.
TEST_F(ServerOrderTest, WhatCameAheadIsDroppedWithTheSession)
{
    last = 1;
    Send(std::make_unique<DiskRequest>(Note('N'), true), MessageWriter::HurriedBit); // 2
    SendMain('U', MessageWriter::OvertakesBit);
    EXPECT_EQ(WaitFor(1), "U");
    scheduler->OnConnectionRestarted();
    last = 0;
    SendMain('a'); // 1
    SendWrite('n'); // 2
    SendMain('b'); // 3
    EXPECT_EQ(WaitFor(3), "Uanb");
}

// Changes before the first one that is not done must all be done.
TEST_F(ServerOrderTest, ChangesAreCountedInOrder)
{
    SendMain('a');
    EXPECT_EQ(WaitFor(1), "a");
    SendSlowWrite('w');
    SendMain('b');
    SendMain('U', MessageWriter::OvertakesBit);
    EXPECT_EQ(WaitFor(1), "aU");
    disk.release();
    EXPECT_EQ(WaitFor(2), "aUwb");
}

// A slow write holds up those to the same file and the other requests, not the
// writes to other files.
TEST_F(ServerOrderTest, WritesToDifferentFilesRunAtTheSameTime)
{
    const auto slow = [this](char name) {
        return [this, note = Note(name)] {
            disk.acquire();
            note();
        };
    };
    SendWriteTo(1, slow('a'));
    SendWriteTo(1, Note('b'));
    SendWriteTo(2, Note('c'));
    SendWriteTo(3, Note('d'));
    SendWriteTo(2, Note('e'));
    const auto others = WaitFor(3);
    EXPECT_LT(others.find('c'), others.find('e')) << others;
    EXPECT_TRUE(others.contains('d')) << others;
    SendWrite('x'); // of no known file
    SendWriteTo(4, Note('f'));
    SendMain('m');
    std::this_thread::sleep_for(50ms);
    EXPECT_EQ(WaitFor(0).size(), 3U);
    disk.release();
    EXPECT_EQ(WaitFor(5).substr(3), "abxfm");
}

// The connection was lost with writes waiting: they still need the open files.
TEST_F(ServerOrderTest, NewSessionBeginsAfterTheWritesOfTheLast)
{
    const auto folder = tree->GetRoot().AddChild("dir", std::filesystem::file_type::directory, 0).shared_from_this();
    SendSlowWrite('w');
    scheduler->OnConnectionRestarted();
    SendMain('U', MessageWriter::OvertakesBit);
    WaitFor(1);
    EXPECT_NE(tree->GetRoot().FindChild("dir"), nullptr);
    disk.release();
    SendMain('a');
    EXPECT_EQ(WaitFor(2), "Uwa");
    EXPECT_EQ(tree->GetRoot().FindChild("dir"), nullptr);
}

#endif // __linux__
