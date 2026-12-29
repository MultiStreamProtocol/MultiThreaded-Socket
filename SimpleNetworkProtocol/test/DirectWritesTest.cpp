#include <gtest/gtest.h>

#ifdef __linux__

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <fcntl.h>
#include <filesystem>
#include <linux/fs.h>
#include <linux/magic.h>
#include <memory>
#include <optional>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>

#include "DirectWrites.hpp"
#include "FileHelpers.hpp"
#include "FileSystem/RequestWriteJob.hpp"
#include "FileSystem/ResponseWriteJob.hpp"
#include "FileTree.hpp"
#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "NativeFile.hpp"
#include "PayloadParts.hpp"
#include "RemoteFileHandle.hpp"
#include "SendPool.hpp"
#include "ServerFiles.hpp"
#include "ServerJobHelpers.hpp"
#include "UDPQueue.hpp"

// Large writes of the server past its page cache. What they need of the packets does
// not hold for 1300 bytes, so these tests make their own packets.

using FastTransport::FileSystem::DirectWrites;
using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::NativeFile;
using FastTransport::FileSystem::RemoteFileHandle;
using FastTransport::FileSystem::RemoteFileId;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::Protocol::PayloadParts;
using FastTransport::Protocol::SendPool;
using FastTransport::Protocol::UDPQueue;
using FastTransport::TaskQueue::RequestWriteJob;
using FastTransport::TaskQueue::ResponseWriteJob;
using FastTransport::Test::ReadWhole;
using FastTransport::Test::TempDir;

namespace {

constexpr std::size_t Payload = 8192;
constexpr std::size_t Size = 1024UL * 1024;
constexpr std::size_t Fields = RequestWriteJob::DataOffset;

// The message as the client makes it from what the kernel gives it: `head` is before
// the data, which is all `byte`.
IPacket::List MakeMessage(std::size_t size, std::size_t payload, char byte, RemoteFileId file, off_t offset, const timespec& mtime)
{
    const auto pool = std::make_shared<SendPool>();
    auto packets = UDPQueue::CreateBuffers(RequestWriteJob::PacketsFor(size, payload), payload);
    for (auto& packet : packets) {
        packet->SetPayloadSize(payload);
    }
    RequestWriteJob::LayOut(packets, size);
    for (const auto part : PayloadParts(packets, Fields, size).Get()) {
        std::fill_n(const_cast<std::byte*>(part.data()), part.size(), static_cast<std::byte>(byte)); // NOLINT(cppcoreguidelines-pro-type-const-cast): they are ours
    }
    auto data = RequestWriteJob::Prepare(*pool, std::move(packets), size);
    MessageWriter writer(std::move(data.packets));
    writer << MessageType::RequestWrite << std::uint64_t { 1 } << file << offset << mtime << std::uint8_t { 0 } << static_cast<std::uint64_t>(size);
    if (data.isApart) {
        writer.EndPacket();
    }
    writer.Accept(Fields, size);
    return writer.GetWritedPackets();
}

class DirectWritesTest : public testing::Test {
protected:
    DirectWritesTest()
    {
        auto file = std::make_unique<NativeFile>(path);
        file->Open(O_RDWR);
        handle->file2 = std::move(file);
        remoteFile = tree.GetServerFiles().GetRemoteFileHandleRegistry().Register(handle);
        tree.GetServerFiles().SetDirectWrites(true);
    }

    std::unique_ptr<ResponseWriteJob> Receive(IPacket::List&& message)
    {
        auto job = std::make_unique<ResponseWriteJob>();
        MessageReader reader(std::move(message));
        MessageType type {};
        reader >> type;
        job->InitReader(std::move(reader));
        job->ReadRequest();
        return job;
    }
    // The time in the answer; nothing after an error.
    std::optional<timespec> Run(ResponseWriteJob& job)
    {
        MessageWriter writer(UDPQueue::CreateBuffers(2, Payload));
        job.ExecuteResponse({}, writer, tree);
        MessageReader reader(writer.GetWritedPackets());
        MessageType type {};
        std::uint64_t write = 0;
        int error = -1;
        off_t size = 0;
        timespec mtime {};
        reader >> type >> write >> error >> size >> mtime;
        return error == 0 ? std::optional(mtime) : std::nullopt;
    }

    // NOLINTBEGIN(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    TempDir directory;
    std::filesystem::path path = directory.WriteFile("file", "");
    FileTree tree { std::filesystem::path(directory.Path()), directory.Path() / "cache" };
    std::shared_ptr<RemoteFileHandle> handle = std::make_shared<RemoteFileHandle>();
    RemoteFileId remoteFile = RemoteFileId::Invalid;
    // NOLINTEND(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
};

} // namespace

TEST_F(DirectWritesTest, DataBeginsInAPacketOfItsOwn)
{
    // Of the kernel's sizes; the last packet may be partly filled.
    for (const std::size_t size : { Size, Size - 4096, std::size_t { 65536 } }) {
        MessageReader reader(MakeMessage(size, Payload, 'a', remoteFile, 0, {}));
        std::vector<std::byte> fields(Fields - MessageWriter::HeaderSize - sizeof(std::uint64_t));
        reader.read(fields.data(), fields.size());
        const auto data = reader.ReadParts();
        EXPECT_FALSE(reader.IsBad());
        EXPECT_EQ(data.Size(), size);
        EXPECT_TRUE(DirectWrites::Fits(data, 8192));
        EXPECT_FALSE(DirectWrites::Fits(data, 100));
    }
}

TEST_F(DirectWritesTest, OtherWritesGoThroughThePageCache)
{
    const auto place = [&](std::size_t size, std::size_t payload, off_t offset) { return Receive(MakeMessage(size, payload, 'a', remoteFile, offset, {}))->GetWrittenPlace(tree); };
    const auto direct = place(Size, Payload, 4096);
    EXPECT_TRUE(MayRunBeside(direct));
    EXPECT_EQ(direct.begin, 4096);
    EXPECT_EQ(direct.end, static_cast<off_t>(Size + 4096));
    EXPECT_FALSE(MayRunBeside(place(Size, Payload, 1)));
    EXPECT_FALSE(MayRunBeside(place(Size - 32, Payload, 0)));
    EXPECT_FALSE(MayRunBeside(place(4096, Payload, 0)));
    EXPECT_FALSE(MayRunBeside(place(Size, 1300, 0)));
    tree.GetServerFiles().SetDirectWrites(false);
    EXPECT_FALSE(MayRunBeside(place(Size, Payload, 4096)));
    EXPECT_NE(place(Size, Payload, 4096).file, 0U);
}

TEST_F(DirectWritesTest, WritesAtTheSameTimeAllReachTheFile)
{
    constexpr std::size_t Writes = 8;
    std::vector<std::unique_ptr<ResponseWriteJob>> jobs;
    std::string expected;
    for (std::size_t i = 0; i < Writes; ++i) {
        const char byte = static_cast<char>('a' + i);
        jobs.push_back(Receive(MakeMessage(Size, Payload, byte, remoteFile, static_cast<off_t>(i * Size), { .tv_sec = 1000, .tv_nsec = 0 })));
        expected.append(Size, byte);
    }
    {
        std::vector<std::jthread> threads;
        threads.reserve(Writes);
        for (auto& job : jobs) {
            threads.emplace_back([this, &job] { EXPECT_TRUE(Run(*job).has_value()); });
        }
    }
    EXPECT_TRUE(ReadWhole(path) == expected);
}

// Writes may end in another order than they were made. The file keeps the time of the
// last one: the client would take another for a change by somebody else.
TEST_F(DirectWritesTest, FileKeepsTheTimeOfTheLastWrite)
{
    const auto first = Receive(MakeMessage(Size, Payload, 'a', remoteFile, 0, { .tv_sec = 1000, .tv_nsec = 5 }));
    const auto second = Receive(MakeMessage(Size, Payload, 'b', remoteFile, static_cast<off_t>(Size), { .tv_sec = 1000, .tv_nsec = 7 }));
    const auto answered = Run(*second);
    ASSERT_TRUE(answered.has_value());
    EXPECT_EQ(answered->tv_nsec, 7); // NOLINT(bugprone-unchecked-optional-access)
    ASSERT_TRUE(Run(*first).has_value());
    struct stat status {};
    ASSERT_EQ(stat(path.c_str(), &status), 0);
    EXPECT_EQ(status.st_mtim.tv_sec, 1000);
    EXPECT_EQ(status.st_mtim.tv_nsec, 7);
}

// Without a descriptor for it, such as for a file the server may not open again.
TEST_F(DirectWritesTest, ErrorOfADirectWriteIsNotTheEnd)
{
    PayloadParts data;
    const std::vector<std::byte> bytes(Size + 1, std::byte { 'x' });
    // The disk takes no odd address or, on some file systems, any at all.
    data.Add(std::span(bytes).subspan(1));
    const auto* const file = dynamic_cast<const NativeFile*>(handle->file2.get());
    ASSERT_NE(file, nullptr);
    EXPECT_EQ(handle->directWrites.Write(*file, data, 0), 0);
    EXPECT_TRUE(ReadWhole(path) == std::string(Size, 'x'));
}

// A refusal costs time, and the next write is no different.
TEST_F(DirectWritesTest, FileSystemThatRefusesIsNotAskedAgain)
{
    static int asked = 0;
    static int answer = 0;
    const auto writeToDisk = [](int /*file*/, const PayloadParts& /*data*/, off_t /*offset*/) { ++asked; return answer; };
    const auto* const file = dynamic_cast<const NativeFile*>(handle->file2.get());
    ASSERT_NE(file, nullptr);
    const std::vector<std::byte> bytes(Size, std::byte { 'x' });
    PayloadParts data;
    data.Add(bytes);
    // A full disk may have space later.
    for (const auto& [error, expected] : { std::pair(EINVAL, 1), std::pair(EOPNOTSUPP, 1), std::pair(ENOSPC, 2) }) {
        asked = 0;
        answer = error;
        ASSERT_EQ(truncate(path.c_str(), 0), 0);
        DirectWrites writes(writeToDisk);
        EXPECT_EQ(writes.Write(*file, data, 0), 0);
        EXPECT_EQ(writes.Write(*file, data, static_cast<off_t>(Size)), 0);
        EXPECT_EQ(asked, expected) << "errno " << error;
        EXPECT_TRUE(ReadWhole(path) == std::string(2 * Size, 'x'));
    }
}

TEST(DirectWritesFileSystemTest, PageCacheIsUsedWhereADirectWriteIsCopied)
{
    constexpr std::uint64_t Zfs = 0x2FC12FC1;
    EXPECT_TRUE(DirectWrites::CopiesDirectWrites(BTRFS_SUPER_MAGIC, 0));
    EXPECT_TRUE(DirectWrites::CopiesDirectWrites(BTRFS_SUPER_MAGIC, FS_COMPR_FL));
    EXPECT_FALSE(DirectWrites::CopiesDirectWrites(BTRFS_SUPER_MAGIC, FS_NOCOW_FL));
    EXPECT_TRUE(DirectWrites::CopiesDirectWrites(Zfs, 0));
    EXPECT_FALSE(DirectWrites::CopiesDirectWrites(EXT4_SUPER_MAGIC, 0));
    EXPECT_FALSE(DirectWrites::CopiesDirectWrites(XFS_SUPER_MAGIC, 0));
}

#endif // __linux__
