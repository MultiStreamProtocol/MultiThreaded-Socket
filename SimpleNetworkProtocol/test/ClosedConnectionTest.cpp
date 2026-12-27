#include <gtest/gtest.h>

#ifdef __linux__

#include <cstddef>
#include <cstdint>
#include <ctime>
#include <fcntl.h>
#include <filesystem>
#include <memory>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>
#include <utility>

#include "FakeConnection.hpp"
#include "FileHelpers.hpp"
#include "FileSystem/ResponseCreateJob.hpp"
#include "FileSystem/ResponseFuseNetworkJob.hpp"
#include "FileSystem/ResponseWriteJob.hpp"
#include "FileTree.hpp"
#include "Inode.hpp"
#include "Leaf.hpp"
#include "MessageReader.hpp"
#include "MessageWriter.hpp"
#include "RemoteFileHandle.hpp"
#include "ServerJobHelpers.hpp"
#include "ServerTaskScheduler.hpp"

namespace {

using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::RemoteFileId;
using FastTransport::FileSystem::RootInode;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::TaskQueue::ResponseCreateJob;
using FastTransport::TaskQueue::ResponseFuseNetworkJob;
using FastTransport::TaskQueue::ResponseWriteJob;
using FastTransport::TaskQueue::ServerTaskScheduler;
using FastTransport::Test::ClientFile;
using FastTransport::Test::FakeConnection;
using FastTransport::Test::MakeFreePackets;
using FastTransport::Test::ReadWhole;
using FastTransport::Test::RunOpen;
using FastTransport::Test::TempDir;

constexpr std::uint64_t Waiting = 7; // the ID of a request somebody waits for

// The requests that wait on the server when the connection is closed. The client
// has not got an answer and sends them again to the next run of the server, so
// they must not be done.
class ClosedConnectionTest : public testing::Test {
protected:
    void SetUp() override
    {
        std::filesystem::create_directories(root);
        (void)dir.WriteFile("export/file", "data");
        const auto& leaf = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 4);
        EXPECT_TRUE(RunOpen(tree, leaf, O_RDWR, ClientFile).empty());
    }

    // One packet each. The first runs on the main queue, the second on the queue
    // of the writes.
    static std::unique_ptr<ResponseFuseNetworkJob> MakeCreate()
    {
        constexpr mode_t Mode = S_IFREG | 0640; // NOLINT(bugprone-signed-bitwise)
        MessageWriter request(MakeFreePackets(1));
        request.SetId(1);
        request << Waiting << RootInode << std::string("new") << std::int32_t { O_RDWR } << Mode << getuid() << getgid() << std::uint64_t { 0 } << RemoteFileId::Invalid << timespec {};
        auto job = std::make_unique<ResponseCreateJob>();
        job->InitReader(MessageReader(request.GetWritedPackets()));
        return job;
    }
    static std::unique_ptr<ResponseFuseNetworkJob> MakeWrite()
    {
        MessageWriter request(MakeFreePackets(1));
        request.SetId(2);
        request << Waiting << ClientFile << off_t { 0 } << timespec {} << std::string("lost");
        auto job = std::make_unique<ResponseWriteJob>();
        job->InitReader(MessageReader(request.GetWritedPackets()));
        return job;
    }

    void ExpectUnchanged() const
    {
        EXPECT_FALSE(std::filesystem::exists(root / "new"));
        EXPECT_EQ(ReadWhole(root / "file"), "data");
    }

    // NOLINTBEGIN(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    TempDir dir;
    std::filesystem::path root = dir.Path() / "export";
    FileTree tree { std::filesystem::path(root), dir.Path() / "cache" };
    FakeConnection connection;
    // NOLINTEND(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
};

} // namespace

TEST_F(ClosedConnectionTest, WaitingRequestsAreDropped)
{
    constexpr int SendPackets = 1200;
    connection.AddFreeSendPackets(MakeFreePackets(SendPackets));
    connection.Close();
    {
        ServerTaskScheduler scheduler(connection, tree);
        scheduler.Schedule(MakeCreate());
        scheduler.Schedule(MakeWrite());
        EXPECT_TRUE(connection.WaitForReturned(2));
    }
    ExpectUnchanged();
    EXPECT_EQ(connection.GetSendPool()->CountFree(), static_cast<std::size_t>(SendPackets));
}

// No packets come back any more. The main queue waited for them until the end.
TEST_F(ClosedConnectionTest, NobodyWaitsForPackets)
{
    connection.Close();
    {
        ServerTaskScheduler scheduler(connection, tree);
        scheduler.Schedule(MakeCreate());
        scheduler.Schedule(MakeWrite());
        EXPECT_TRUE(connection.WaitForReturned(2));
    }
    ExpectUnchanged();
}

TEST_F(ClosedConnectionTest, ClosingEndsTheWaitForPackets)
{
    {
        ServerTaskScheduler scheduler(connection, tree);
        scheduler.Schedule(MakeCreate());
        scheduler.Schedule(MakeWrite());
        EXPECT_EQ(connection.CountReturned(), 0U) << "the first one waits for packets";
        connection.Close();
        EXPECT_TRUE(connection.WaitForReturned(2));
    }
    ExpectUnchanged();
}

#endif // __linux__
