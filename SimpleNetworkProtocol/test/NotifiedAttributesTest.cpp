#include <gtest/gtest.h>

#ifdef __linux__

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <fuse3/fuse_lowlevel.h>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <utility>

#include "FileSystem/NotifyInvalEntryJob.hpp"
#include "FileSystem/NotifyInvalInodeJob.hpp"
#include "FileSystem/RequestGetAttrJob.hpp"
#include "FileSystem/RequestLookupJob.hpp"
#include "FileSystem/RequestReadlinkJob.hpp"
#include "FileSystem/RequestWriteJob.hpp"
#include "FileSystem/SendNotifyInvalEntryJob.hpp"
#include "FileSystem/SendNotifyInvalInodeJob.hpp"
#include "FileTree.hpp"
#include "Inode.hpp"
#include "InodeOf.hpp"
#include "Leaf.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "MetadataCacheFixture.hpp"
#include "RemoteFileHandle.hpp"
#include "ServerJobHelpers.hpp"
#include "SharedData.hpp"

// The server tells of someone else's change together with the attributes the file has now, so
// the client need not ask for them.

namespace FastTransport::Test {

namespace {
    using FileSystem::RemoteFileId;

    class NotifiedAttributesTest : public MetadataCacheTest {
    protected:
        NotifiedAttributesTest()
        {
            ReceiveSession(Caller, DirectoryMode);
            tree.GetClientSession().GetRequestOrder().NoteDone(1);
        }

        static void WriteStatus(Protocol::MessageWriter& message, std::uint64_t inode, const struct stat& attr, const std::string& target)
        {
            message << 0 << inode;
            WriteAttributes(message, attr);
            message << true << target;
        }
        void NotifyChanged(const struct stat& attr)
        {
            Protocol::MessageWriter message(CreateBuffers(2));
            message << std::uint64_t { ServerInode } << true;
            WriteStatus(message, ServerInode, attr, "");
            Receive(TaskQueue::NotifyInvalInodeJob {}, message);
        }
        void NotifyName(const std::string& name, std::uint64_t inode, const struct stat& attr, const std::string& target)
        {
            Protocol::MessageWriter message(CreateBuffers(2));
            message << std::uint64_t { FileSystem::RootInode } << name << true;
            WriteStatus(message, inode, attr, target);
            Receive(TaskQueue::NotifyInvalEntryJob {}, message);
        }
        // Whether the client has to ask the server.
        bool Asks(const FileSystem::Leaf& leaf)
        {
            return Send(TaskQueue::RequestGetAttrJob(session.NewRequest(), InodeOf(leaf), RemoteFileId::Invalid));
        }
        bool AsksFor(const std::string& name)
        {
            return Send(TaskQueue::RequestLookupJob(session.NewRequest(), FUSE_ROOT_ID, std::string(name)));
        }
        void Write(const FileSystem::Leaf& leaf)
        {
            ASSERT_TRUE(Send(TaskQueue::RequestWriteJob(scheduler, session.NewRequest(), InodeOf(leaf), RemoteFileId::Invalid, 0, MakeWriteData(10))));
        }
    };

    // Whether the message of the change of `inode` has attributes, and the size in them.
    std::pair<bool, off_t> Told(FileSystem::FileTree& tree, std::uint64_t inode)
    {
        Protocol::MessageWriter writer(MakeFreePackets(4));
        TaskQueue::SendNotifyInvalInodeJob(inode).ExecuteResponse({}, writer, tree);
        Protocol::MessageReader reader(writer.GetWritedPackets());
        MessageType type {};
        std::uint64_t told = 0;
        bool hasStatus = false;
        reader >> type >> told >> hasStatus;
        EXPECT_EQ(type, MessageType::NotifyInvalInode);
        EXPECT_EQ(told, inode);
        struct stat attr {};
        if (hasStatus) {
            int error = -1;
            std::uint64_t links = 0;
            reader >> error >> attr.st_ino >> attr.st_mode >> links >> attr.st_size;
            EXPECT_EQ(error, 0);
            EXPECT_EQ(attr.st_ino, inode);
        }
        EXPECT_FALSE(reader.IsBad());
        return { hasStatus, attr.st_size };
    }
} // namespace

TEST_F(NotifiedAttributesTest, AreKept)
{
    const auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, DataSize, 1));
    ReceiveBlock(file, 0, false);
    ASSERT_TRUE(HasBlock(file, 0));
    const auto attr = Attributes(S_IFREG | 0600, 50, 2); // NOLINT(bugprone-signed-bitwise)
    NotifyChanged(attr);
    EXPECT_FALSE(HasBlock(file, 0));
    EXPECT_FALSE(Asks(file));
    const auto known = file.Client().GetCachedStat(InodeOf(file));
    ASSERT_TRUE(known.has_value());
    EXPECT_EQ(known->st_size, 50);
    EXPECT_EQ(known->st_mode, attr.st_mode);
    EXPECT_EQ(known->st_mtim.tv_sec, 2);

    // Changed twice within one tick of the server's clock.
    ReceiveBlock(file, 0, false);
    NotifyChanged(attr);
    EXPECT_FALSE(HasBlock(file, 0));
}

// The server may have read them before it did what the client asked for.
TEST_F(NotifiedAttributesTest, OlderThanAnOwnChangeAreNotKept)
{
    const auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, 100, 1));
    Write(file);
    const auto write = lastRequest;
    NotifyChanged(Attributes(FileMode, 5, 2));
    EXPECT_FALSE(file.Client().GetAttributes().has_value()) << "a write is on its way";

    ReceiveWritten(1, 0, 100, 5);
    NotifyChanged(Attributes(FileMode, 5, 6));
    EXPECT_FALSE(file.Client().GetAttributes().has_value()) << "a request about the file is on its way";

    tree.GetClientSession().GetRequestOrder().NoteDone(write);
    NotifyChanged(Attributes(FileMode, 5, 4));
    EXPECT_FALSE(file.Client().GetAttributes().has_value()) << "older than the write";
    NotifyChanged(Attributes(FileMode, 5, 6));
    EXPECT_TRUE(file.Client().GetAttributes().has_value());
}

TEST_F(NotifiedAttributesTest, ANewFileIsKnown)
{
    tree.GetRoot().Directory().SetChildrenKnown(true);
    NotifyName("file", 20, Attributes(FileMode, 100, 1), "");
    NotifyName("link", 21, Attributes(S_IFLNK | 0777, 6, 1), "target"); // NOLINT(bugprone-signed-bitwise)
    NotifyName("dir", 22, Attributes(DirectoryMode, 0, 1), "");
    EXPECT_FALSE(AsksFor("file"));
    EXPECT_FALSE(AsksFor("link"));
    EXPECT_FALSE(Send(TaskQueue::RequestReadlinkJob(session.NewRequest(), InodeOf(*tree.GetRoot().FindChild("link")))));
    EXPECT_TRUE(AsksFor("dir")) << "nobody watches it";
    EXPECT_EQ(tree.GetRoot().FindChild("file")->GetServerLookups(), 1U);
}

// The server counted a lookup for the client.
TEST_F(NotifiedAttributesTest, ANameTheClientChangesIsGivenBack)
{
    tree.GetRoot().Directory().SetChildrenKnown(true);
    const auto made = CreateFile(FUSE_ROOT_ID, "file");
    ASSERT_FALSE(made.Empty());
    NotifyName("file", 20, Attributes(FileMode, 100, 1), "");
    EXPECT_EQ(tree.GetRoot().FindChild("file").get(), made.leaf.get());
    const auto forgets = tree.TakeServerForgets(10);
    ASSERT_EQ(forgets.size(), 1U);
    EXPECT_EQ(forgets.front().serverInode, 20U);
}

// Someone moved another file, known by another name, over this one.
TEST_F(NotifiedAttributesTest, AReplacedFileLosesItsData)
{
    const auto& file = AddKnown("file", std::filesystem::file_type::regular, Attributes(FileMode, DataSize, 1));
    ReceiveBlock(file, 0, false);
    NotifyName("file", ServerInode, Attributes(FileMode, DataSize, 1), "");
    EXPECT_TRUE(HasBlock(file, 0)) << "the same file";
    NotifyName("file", ServerInode, Attributes(FileMode, 10, 2), "");
    EXPECT_FALSE(HasBlock(file, 0));
    EXPECT_EQ(file.Client().GetCachedStat(InodeOf(file)).value_or(Attributes(0, 0, 0)).st_size, 10);
}

TEST(SendNotificationTest, AttributesAreSentIfTheyAreCurrent)
{
    const TempDir dir;
    const auto path = dir.WriteFile("file", "12345");
    std::filesystem::create_directory(dir.Path() / "dir");
    FileSystem::FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    auto& files = tree.GetServerFiles();
    const auto file = files.IssueServerInode(tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 5));
    const auto directory = files.IssueServerInode(tree.GetRoot().AddChild("dir", std::filesystem::file_type::directory, 0));

    EXPECT_EQ(Told(tree, file), std::pair(true, off_t { 5 }));
    EXPECT_FALSE(Told(tree, directory).first) << "nobody watches it";
    files.GetOwnChanges().Begin(path);
    EXPECT_FALSE(Told(tree, file).first) << "the client writes to it";
    files.GetOwnChanges().End(path);
    files.GetOwnChanges().ForgetUpTo(files.GetOwnChanges().StartPass());
    std::ofstream(path, std::ios::app) << "6";
    EXPECT_EQ(Told(tree, file), std::pair(true, off_t { 6 }));
    std::filesystem::remove(path);
    EXPECT_FALSE(Told(tree, file).first) << "it is gone";
}

TEST(SendNotificationTest, ANameIsSentAsItIsNow)
{
    const TempDir dir;
    FileSystem::FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    const auto exists = [&tree](const std::string& name) {
        Protocol::MessageWriter writer(MakeFreePackets(4));
        TaskQueue::SendNotifyInvalEntryJob(FileSystem::RootInode, std::string(name)).ExecuteResponse({}, writer, tree);
        Protocol::MessageReader reader(writer.GetWritedPackets());
        MessageType type {};
        std::uint64_t parent = 0;
        std::string told;
        bool found = false;
        reader >> type >> parent >> told >> found;
        EXPECT_EQ(type, MessageType::NotifyInvalEntry);
        EXPECT_EQ(told, name);
        return found;
    };
    const auto path = dir.WriteFile("file", "12345");
    EXPECT_TRUE(exists("file"));
    const auto leaf = tree.GetRoot().FindChild("file");
    ASSERT_NE(leaf, nullptr);
    EXPECT_EQ(leaf->GetNlookup(), 1U) << "held for the client";
    std::filesystem::remove(path);
    EXPECT_FALSE(exists("file"));
    tree.GetServerFiles().ForgetClient();
}

} // namespace FastTransport::Test

#endif // __linux__
