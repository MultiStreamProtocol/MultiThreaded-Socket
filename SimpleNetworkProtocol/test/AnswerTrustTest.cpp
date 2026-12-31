#ifdef __linux__

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <gtest/gtest.h>
#include <initializer_list>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <utility>
#include <vector>

#include "CacheIndex.hpp"
#include "FileHandle.hpp"
#include "FileSystem/RequestFsyncJob.hpp"
#include "FileSystem/RequestGetAttrJob.hpp"
#include "FileSystem/RequestLookupJob.hpp"
#include "FileSystem/RequestReadDirPlusJob.hpp"
#include "FileSystem/RequestReadlinkJob.hpp"
#include "FileSystem/RequestReleaseDirJob.hpp"
#include "FileSystem/RequestReleaseJob.hpp"
#include "FileSystem/RequestRenameJob.hpp"
#include "FileSystem/RequestSetAttrJob.hpp"
#include "FileSystem/RequestSetXattrJob.hpp"
#include "FileSystem/RequestUnlinkJob.hpp"
#include "FileSystem/ResponseFsyncInJob.hpp"
#include "FileSystem/ResponseGetAttrInJob.hpp"
#include "FileSystem/ResponseReadDirPlusInJob.hpp"
#include "FileSystem/ResponseReadFileInJob.hpp"
#include "FileSystem/ResponseReleaseInJob.hpp"
#include "FileSystem/ResponseRenameInJob.hpp"
#include "FileSystem/ResponseUnlinkInJob.hpp"
#include "IPacket.hpp"
#include "InodeOf.hpp"
#include "Leaf.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "MetadataCacheFixture.hpp"
#include "PieceStatus.hpp"
#include "RemoteFileHandle.hpp"
#include "TestPacketSize.hpp"

// The client does not trust what the server sends back. Its messages had the addresses of
// its files and handles, and it used what the answer said as such: a wrong answer made it
// read or write any place in its memory.

namespace {

using namespace FastTransport::TaskQueue; // NOLINT(google-build-using-namespace): all the jobs

using FastTransport::FileSystem::FileHandle;
using FastTransport::FileSystem::Leaf;
using FastTransport::FileSystem::PieceStatus;
using FastTransport::FileSystem::RemoteFileId;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::Test::Attributes;
using FastTransport::Test::CreateBuffers;
using FastTransport::Test::DirectoryMode;
using FastTransport::Test::FileMode;
using FastTransport::Test::InodeOf;

template <class T>
concept CanBeSent = requires(MessageWriter& writer, const T& value) { writer << value; };
template <class T>
concept CanBeReceived = requires(MessageReader& reader, T& value) { reader >> value; };

static_assert(CanBeSent<std::uint64_t> && CanBeReceived<std::uint64_t>);
static_assert(!CanBeSent<FileHandle*> && !CanBeReceived<FileHandle*>);
static_assert(!CanBeSent<const Leaf*> && !CanBeReceived<const Leaf*>);
static_assert(!CanBeSent<fuse_req_t> && !CanBeReceived<fuse_req_t>);

class AnswerTrustTest : public FastTransport::Test::MetadataCacheTest {
protected:
    Leaf& AddFile(const std::string& name) { return AddKnown(name, std::filesystem::file_type::regular, Attributes(FileMode, DataEnd, 1)); }
    Leaf& AddDirectory(const std::string& name) { return AddKnown(name, std::filesystem::file_type::directory, Attributes(DirectoryMode, 0, 1)); }

    // Whether the message sent last has the address in it.
    bool HasAddress(const void* address)
    {
        std::array<std::byte, sizeof(address)> bytes {};
        std::memcpy(bytes.data(), static_cast<const void*>(&address), sizeof(address));
        std::vector<std::byte> message;
        for (auto& packet : sent) {
            const auto payload = packet->GetPayload();
            message.insert(message.end(), payload.begin(), payload.end());
        }
        return !std::ranges::search(message, bytes).empty();
    }
    void ExpectSentWithout(FuseNetworkJob&& job, std::initializer_list<const void*> addresses) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
    {
        ASSERT_TRUE(Send(std::move(job)));
        for (const void* address : addresses) {
            EXPECT_FALSE(HasAddress(address));
        }
    }

    // The request that waits gets an error, and only once.
    void ExpectRefused(ResponseInFuseNetworkJob&& job, MessageWriter& answer) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
    {
        const int before = session.Replies();
        Receive(std::move(job), answer);
        EXPECT_EQ(session.Replies(), before + 1);
        EXPECT_EQ(session.LastError(), -EIO);
    }

    static constexpr off_t DataEnd = 3 * Leaf::BlockSize;
};

} // namespace

TEST_F(AnswerTrustTest, RequestsHaveNoAddresses)
{
    auto& file = AddFile("file");
    auto& directory = AddDirectory("dir");
    auto& link = AddKnown("link", std::filesystem::file_type::symlink, Attributes(S_IFLNK | 0777, 6, 1)); // NOLINT(bugprone-signed-bitwise)
    FileHandle handle;
    const auto forget = [&] { file.Client().InvalidateAttributes(); };

    forget();
    ExpectSentWithout(RequestGetAttrJob(session.NewRequest(), InodeOf(file), RemoteFileId::Invalid), { &file });
    ExpectSentWithout(RequestSetAttrJob(session.NewRequest(), InodeOf(file), Attributes(FileMode, 5, 1), FUSE_SET_ATTR_SIZE, RemoteFileId::Invalid, nullptr), { &file });
    ExpectSentWithout(RequestSetXattrJob(session.NewRequest(), InodeOf(file), "user.a", "value", 0), { &file });
    ExpectSentWithout(RequestReadlinkJob(session.NewRequest(), InodeOf(link)), { &link });
    ExpectSentWithout(RequestReadDirPlusJob(session.NewRequest(), InodeOf(directory), 4096, 0, &handle), { &directory, &handle });
    ExpectSentWithout(RequestRenameJob(session.NewRequest(), { .parent = InodeOf(directory), .name = "a", .newParent = InodeOf(directory), .newName = "b" }, 0), { &directory });
    ExpectSentWithout(RequestUnlinkJob(session.NewRequest(), InodeOf(directory), "a", false), { &directory });
    auto& pending = scheduler.GetPendingSyncs();
    ExpectSentWithout(RequestFsyncJob(pending, pending.Add(session.NewRequest()), InodeOf(file), &handle, false), { &file, &handle });
    ExpectSentWithout(RequestReleaseJob(session.NewRequest(), InodeOf(file), &handle), { &file, &handle });
    ExpectSentWithout(RequestReleaseDirJob(session.NewRequest(), InodeOf(directory), &handle), { &directory, &handle });
    for (auto* const request : pending.TakeAll()) {
        fuse_reply_err(request, EIO);
    }
}

// The answer has the ID of a request that asked for something else.
TEST_F(AnswerTrustTest, AnswerOfAnotherKindFailsTheRequest)
{
    const auto ask = [this] { ASSERT_TRUE(Send(RequestLookupJob(session.NewRequest(), FUSE_ROOT_ID, "unknown"))); };
    ask();
    MessageWriter attributes(CreateBuffers(2));
    attributes << lastRequest << 0 << FastTransport::Test::ServerInode;
    WriteAttributes(attributes, Attributes(FileMode, 1, 1));
    ExpectRefused(ResponseGetAttrInJob {}, attributes);

    ask();
    MessageWriter listing(CreateBuffers(2));
    listing << lastRequest << std::uint32_t { 0 } << CreateBuffers(1);
    ExpectRefused(ResponseReadDirPlusInJob {}, listing);

    ask();
    MessageWriter renamed(CreateBuffers(2));
    renamed << lastRequest << std::string("a") << std::string("b") << std::uint32_t { 0 } << 0;
    ExpectRefused(ResponseRenameInJob {}, renamed);

    ask();
    MessageWriter removed(CreateBuffers(2));
    removed << lastRequest << std::string("a") << 0;
    ExpectRefused(ResponseUnlinkInJob {}, removed);
}

TEST_F(AnswerTrustTest, AnswerOfAnotherKindDoesNotRename)
{
    auto& file = AddFile("file");
    file.Client().InvalidateAttributes();
    ASSERT_TRUE(Send(RequestGetAttrJob(session.NewRequest(), InodeOf(file), RemoteFileId::Invalid)));
    MessageWriter renamed(CreateBuffers(2));
    renamed << lastRequest << std::string("a") << std::string("b") << std::uint32_t { 0 } << 0;
    ExpectRefused(ResponseRenameInJob {}, renamed);
}

// Its ID can be guessed.
TEST_F(AnswerTrustTest, FsyncThatWasNotSentFails)
{
    const auto syncId = scheduler.GetPendingSyncs().Add(session.NewRequest());
    MessageWriter answer(CreateBuffers(2));
    answer << syncId << 0;
    ExpectRefused(ResponseFsyncInJob {}, answer);
}

TEST_F(AnswerTrustTest, OnlyAFileThatIsBeingClosedIsReleased)
{
    auto& file = AddFile("file");
    const auto remoteFile = Open(file, O_RDONLY).remoteFile;
    const auto isOpen = [&] { return tree.GetClientSession().GetOpenFiles().contains(remoteFile); };
    const auto answer = [&](RemoteFileId closed) {
        MessageWriter message(CreateBuffers(2));
        message << NoWaitingRequest << 0 << closed;
        Receive(ResponseReleaseInJob {}, message);
    };
    ASSERT_TRUE(isOpen());
    answer(remoteFile);
    EXPECT_TRUE(isOpen()) << "the application has it open";

    auto* const handle = reinterpret_cast<FileHandle*>(session.LastOpen().fh); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
    ASSERT_TRUE(Send(RequestReleaseJob(session.NewRequest(), InodeOf(file), handle)));
    EXPECT_TRUE(isOpen()) << "a server started anew has to open it for the requests before";
    EXPECT_EQ(handle->remoteFile, remoteFile) << "it lives until the answer";
    answer(static_cast<RemoteFileId>(12345)); // NOLINT(clang-analyzer-optin.core.EnumCastOutOfRange)
    EXPECT_TRUE(isOpen());
    answer(remoteFile);
    EXPECT_FALSE(isOpen());
    answer(remoteFile);
}

// The server may send any number, also one of another file's shard.
TEST_F(AnswerTrustTest, AnswerToAnUnknownFetchIsDropped)
{
    auto& file = AddFile("file");
    ASSERT_TRUE(file.Blocks().SetInFlight(0));
    const auto fetchId = tree.GetCache().AddFetch(file, static_cast<std::size_t>(Leaf::BlockSize), 0, 0);
    const auto answer = [&](std::uint64_t answered, int error) {
        MessageWriter message(CreateBuffers(2));
        message << answered << RemoteFileId::Invalid << error;
        if (error == 0) {
            message << CreateBuffers(1);
        }
        Receive(ResponseReadFileInJob {}, message);
    };
    for (const std::uint64_t unknown : { std::uint64_t { 0 }, fetchId + 1, fetchId + FastTransport::FileSystem::CacheIndex::ShardCount, reinterpret_cast<std::uint64_t>(&file) }) { // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
        answer(unknown, 0);
        answer(unknown, EIO);
    }
    EXPECT_EQ(file.Blocks().GetStatus(0), PieceStatus::InFlight);
    EXPECT_FALSE(HasBlock(file, 0));

    answer(fetchId, EIO);
    EXPECT_EQ(file.Blocks().GetStatus(0), PieceStatus::NotFound);

    // A second answer does not end the next fetch of the block.
    ASSERT_TRUE(file.Blocks().SetInFlight(0));
    answer(fetchId, EIO);
    EXPECT_EQ(file.Blocks().GetStatus(0), PieceStatus::InFlight);
}

// Without its data the answer would mean that the file ends there.
TEST_F(AnswerTrustTest, CutReadAnswerIsAnError)
{
    auto& file = AddFile("file");
    ASSERT_TRUE(file.Blocks().SetInFlight(1));
    MessageWriter message(CreateBuffers(2));
    message << tree.GetCache().AddFetch(file, static_cast<std::size_t>(Leaf::BlockSize), Leaf::BlockSize, 0) << RemoteFileId::Invalid;
    Receive(ResponseReadFileInJob {}, message);
    EXPECT_EQ(file.Blocks().GetStatus(1), PieceStatus::NotFound);
    EXPECT_EQ(file.GetSize(), static_cast<std::uintmax_t>(DataEnd));
}

#endif // __linux__
