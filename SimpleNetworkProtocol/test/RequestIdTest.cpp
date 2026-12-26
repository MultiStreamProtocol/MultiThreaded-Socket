#include <gtest/gtest.h>

#ifdef __linux__

#include <cerrno>
#include <cstdint>
#include <fcntl.h>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <string>

#include "FileSystem/RequestGetAttrJob.hpp"
#include "FileSystem/ResponseOpenInJob.hpp"
#include "FileSystem/ResponseRenameInJob.hpp"
#include "InodeOf.hpp"
#include "Leaf.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "MetadataCacheFixture.hpp"
#include "RemoteFileHandle.hpp"
#include "UDPQueue.hpp"

using FastTransport::FileSystem::RemoteFileId;
using FastTransport::Protocol::MessageWriter;
using FastTransport::Protocol::UDPQueue;
using FastTransport::TaskQueue::RequestGetAttrJob;
using FastTransport::Test::Attributes;
using FastTransport::Test::FileMode;
using FastTransport::Test::InodeOf;
using FastTransport::Test::MetadataCacheTest;
using FastTransport::Test::ServerInode;

namespace {

class RequestIdTest : public MetadataCacheTest { };

} // namespace

// The server used to get the address of the request and the client replied to
// whatever the answer brought back: a second answer reached freed memory, or
// the request that had the address by then.
TEST_F(RequestIdTest, DuplicateAnswerTouchesNoOtherRequest)
{
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    AskAttributes(file, Attributes(FileMode, 100, 1));
    const auto answered = lastRequest;
    ASSERT_EQ(session.Replies(), 1);

    file.Client().InvalidateAttributes();
    ASSERT_TRUE(Send(RequestGetAttrJob(session.NewRequest(), InodeOf(file), RemoteFileId::Invalid)));
    const auto waiting = lastRequest;
    ReceiveGetAttr(answered, file, Attributes(FileMode, 5000, 2));
    EXPECT_EQ(session.Replies(), 1);
    EXPECT_EQ(file.GetSize(), 100U);
    EXPECT_FALSE(file.Client().GetAttributes().has_value());

    ReceiveGetAttr(waiting, file, Attributes(FileMode, 200, 3));
    EXPECT_EQ(session.Replies(), 2);
    EXPECT_EQ(session.LastError(), 0);
    EXPECT_EQ(session.LastAttributes().attr.size, 200U);
}

TEST_F(RequestIdTest, UnknownAnswerIsIgnored)
{
    constexpr std::uint64_t Unknown = 12345;
    auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    file.Client().InvalidateAttributes();
    ASSERT_TRUE(Send(RequestGetAttrJob(session.NewRequest(), InodeOf(file), RemoteFileId::Invalid)));
    const auto waiting = lastRequest;

    ReceiveGetAttr(Unknown, file, Attributes(FileMode, 5000, 2));
    ReceiveGetAttrError(Unknown, EIO);
    ReceiveLookup(Unknown, "other", ServerInode + 1, Attributes(FileMode, 1, 1));
    MessageWriter renamed(UDPQueue::CreateBuffers(2));
    renamed << Unknown << static_cast<fuse_ino_t>(FUSE_ROOT_ID) << std::string("file") << static_cast<fuse_ino_t>(FUSE_ROOT_ID) << std::string("new") << std::uint32_t { 0 } << 0;
    Receive(FastTransport::TaskQueue::ResponseRenameInJob {}, renamed);
    fuse_file_info fileInfo {};
    fileInfo.flags = O_RDONLY;
    MessageWriter opened(UDPQueue::CreateBuffers(2));
    opened << Unknown << 0 << fileInfo << static_cast<RemoteFileId>(1); // NOLINT(clang-analyzer-optin.core.EnumCastOutOfRange)
    Receive(FastTransport::TaskQueue::ResponseOpenInJob {}, opened);

    EXPECT_EQ(session.Replies(), 0);
    EXPECT_EQ(file.GetSize(), 100U);
    EXPECT_FALSE(file.Client().GetAttributes().has_value());
    EXPECT_NE(tree.GetRoot().FindChild("file"), nullptr);
    EXPECT_EQ(tree.GetRoot().FindChild("new"), nullptr);
    EXPECT_EQ(tree.GetRoot().FindChild("other"), nullptr);
    EXPECT_TRUE(tree.GetClientSession().GetOpenFiles().empty());

    ReceiveGetAttr(waiting, file, Attributes(FileMode, 100, 1));
    EXPECT_EQ(session.Replies(), 1) << "the one that waits is answered";
    EXPECT_EQ(session.LastError(), 0);
}

TEST_F(RequestIdTest, MessageCarriesTheRequestId)
{
    const auto& unknown = tree.GetRoot().AddOrReplaceChild("unknown", std::filesystem::file_type::regular, 1, ServerInode + 1);
    EXPECT_EQ(Open(unknown, O_RDONLY).request, lastRequest);

    const auto& known = AddKnown("known", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    EXPECT_EQ(Open(known, O_RDONLY).request, NoWaitingRequest) << "it has its reply";
}

#endif // __linux__
