#include <gtest/gtest.h>

#ifdef __linux__

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <linux/fuse.h>
#include <map>
#include <memory>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <thread>
#include <utility>
#include <vector>

#include "ClientMetadata.hpp"
#include "DirectoryLimits.hpp"
#include "FileHandle.hpp"
#include "FileSystem/RequestDirectoryJob.hpp"
#include "FileSystem/RequestLookupJob.hpp"
#include "FileSystem/RequestOpenDirJob.hpp"
#include "FileSystem/RequestReadDirPlusJob.hpp"
#include "FileSystem/ResponseOpenDirJob.hpp"
#include "FileSystem/ResponseReleaseDirJob.hpp"
#include "FileTree.hpp"
#include "Inode.hpp"
#include "InodeOf.hpp"
#include "Leaf.hpp"
#include "MessageWriter.hpp"
#include "MetadataCacheFixture.hpp"
#include "ServerJobHelpers.hpp"

// The client lists a directory it knows without waiting for the server.

namespace FastTransport::Test {

namespace {
    using FileSystem::FileHandle;

    struct Entry {
        std::string name;
        fuse_entry_out entry;
        std::uint32_t type;
        off_t next;
    } __attribute__((aligned(128)));

    class LocalListingTest : public MetadataCacheTest {
    protected:
        static constexpr std::size_t WholePage = 60000;

        // The server's answer to the first lookup, with the whole root directory.
        void Know(const std::map<std::string, struct stat>& entries)
        {
            ReceiveSession(Caller, DirectoryMode);
            ASSERT_TRUE(Send(TaskQueue::RequestLookupJob(session.NewRequest(), FUSE_ROOT_ID, "none")));
            const auto whole = std::move(next);
            ASSERT_NE(whole, nullptr);
            ASSERT_TRUE(SendAs(lastRequest + 100, *whole));
            ReceiveDirectory(entries, true);
        }

        // Whether the client asks the server for this page. Else `entries` has the answer.
        bool Asks(FileHandle& handle, off_t offset, std::size_t size)
        {
            entries.clear();
            const int replies = session.Replies();
            if (Send(TaskQueue::RequestReadDirPlusJob(session.NewRequest(), FUSE_ROOT_ID, size, offset, &handle))) {
                return true;
            }
            EXPECT_EQ(session.Replies(), replies + 1);
            EXPECT_EQ(session.LastError(), 0);
            const auto text = session.LastReplyText();
            std::size_t position = 0;
            while (position < text.size()) {
                fuse_direntplus entry {};
                std::memcpy(&entry, text.substr(position).data(), sizeof(entry));
                entries.push_back({ .name = text.substr(position + FUSE_NAME_OFFSET_DIRENTPLUS, entry.dirent.namelen), .entry = entry.entry_out, .type = entry.dirent.type, .next = static_cast<off_t>(entry.dirent.off) });
                position += FUSE_DIRENTPLUS_SIZE(&entry);
            }
            return false;
        }
        [[nodiscard]] std::vector<std::string> Names() const
        {
            std::vector<std::string> names;
            names.reserve(entries.size());
            for (const auto& entry : entries) {
                names.push_back(entry.name);
            }
            return names;
        }

        std::vector<Entry> entries; // NOLINT(misc-non-private-member-variables-in-classes,cppcoreguidelines-non-private-member-variables-in-classes)
    };

    struct stat Known(std::uint64_t inode, mode_t mode, off_t size)
    {
        auto attr = Attributes(mode, size, 5);
        attr.st_ino = inode;
        return attr;
    }
    using NameList = std::vector<std::string>;
} // namespace

TEST_F(LocalListingTest, AKnownDirectoryIsListedByTheClient)
{
    Know({ { "file", Known(20, FileMode, 100) }, { "link", Known(21, S_IFLNK | 0777, 6) } }); // NOLINT(bugprone-signed-bitwise)
    ASSERT_FALSE(CreateFile(FUSE_ROOT_ID, "a").Empty());

    FileHandle handle;
    ASSERT_FALSE(Asks(handle, 0, WholePage));
    EXPECT_EQ(Names(), (NameList { ".", "..", "a", "file", "link" }));
    const auto file = tree.GetRoot().FindChild("file");
    const auto& listed = entries.at(3);
    EXPECT_EQ(listed.entry.nodeid, InodeOf(*file));
    EXPECT_EQ(listed.entry.attr.size, 100U);
    EXPECT_EQ(listed.entry.attr.mode, FileMode);
    EXPECT_GT(listed.entry.attr_valid, 0U);
    EXPECT_EQ(file->GetNlookup(), 1U) << "the kernel holds it";
    EXPECT_EQ(entries.at(0).entry.nodeid, 0U);
    EXPECT_EQ(entries.at(4).type, static_cast<std::uint32_t>(S_IFLNK) >> 12U);
    EXPECT_EQ(next, nullptr) << "nothing is missing";

    ASSERT_FALSE(Asks(handle, entries.back().next, WholePage));
    EXPECT_TRUE(entries.empty()) << "the end";

    tree.GetRoot().Directory().SetChildrenKnown(false);
    EXPECT_TRUE(Asks(handle, 0, WholePage));
}

// The names of a listing are those from its beginning: an offset is a place in them.
TEST_F(LocalListingTest, PagesFitTogetherIfTheDirectoryChanges)
{
    Know({ { "b", Known(20, FileMode, 1) }, { "c", Known(21, FileMode, 1) }, { "d", Known(22, FileMode, 1) }, { "e", Known(23, FileMode, 1) } });
    FileHandle handle;
    constexpr std::size_t FourEntries = std::size_t { 4 } * 160;
    ASSERT_FALSE(Asks(handle, 0, FourEntries));
    ASSERT_EQ(Names(), (NameList { ".", "..", "b", "c" }));
    EXPECT_EQ(tree.GetRoot().FindChild("d")->GetNlookup(), 0U) << "it did not fit";
    const auto offset = entries.back().next;

    ASSERT_FALSE(CreateFile(FUSE_ROOT_ID, "a").Empty());
    ASSERT_FALSE(Remove(FUSE_ROOT_ID, "b", false).Empty());
    ASSERT_FALSE(Remove(FUSE_ROOT_ID, "d", false).Empty());
    tree.GetRoot().Directory().SetChildrenKnown(false);
    ASSERT_FALSE(Asks(handle, offset, WholePage)) << "the server has other offsets";
    EXPECT_EQ(Names(), NameList { "e" });
}

// Nobody watches the directories in it, so the client does not know their attributes for long.
TEST_F(LocalListingTest, MissingAttributesAreAskedForAtOnce)
{
    Know({ { "dir", Known(20, DirectoryMode, 0) }, { "dir2", Known(21, DirectoryMode, 0) } });
    FileHandle handle;
    ASSERT_FALSE(Asks(handle, 0, WholePage));
    EXPECT_NE(entries.at(2).entry.nodeid, 0U) << "they have just come";
    EXPECT_EQ(entries.at(2).entry.attr_valid, 1U);

    const auto dir = tree.GetRoot().FindChild("dir");
    dir->Client().InvalidateAttributes();
    ASSERT_FALSE(Asks(handle, 0, WholePage)) << "the names are known";
    EXPECT_EQ(entries.at(2).name, "dir");
    EXPECT_EQ(entries.at(2).entry.nodeid, 0U);
    EXPECT_EQ(entries.at(2).type, static_cast<std::uint32_t>(S_IFDIR) >> 12U);
    EXPECT_EQ(next, nullptr) << "asked for a moment ago";

    std::this_thread::sleep_for(FileSystem::ClientMetadata::ListedLifetime);
    ASSERT_FALSE(Asks(handle, 0, WholePage));
    const auto refresh = std::move(next);
    ASSERT_NE(refresh, nullptr);
    ASSERT_TRUE(SendAs(lastRequest + 100, *refresh));
    ReceiveDirectory({ { "dir", Known(20, DirectoryMode, 0) }, { "dir2", Known(21, DirectoryMode, 0) } }, true);
    EXPECT_FALSE(Send(TaskQueue::RequestLookupJob(session.NewRequest(), FUSE_ROOT_ID, "dir")));
    EXPECT_FALSE(Send(TaskQueue::RequestLookupJob(session.NewRequest(), FUSE_ROOT_ID, "dir2")));
}

// The server does not send as many at once, so the client leaves the listing to it.
TEST_F(LocalListingTest, ManyEntriesWithoutAttributesAreListedByTheServer)
{
    ReceiveSession(Caller, DirectoryMode);
    auto& root = tree.GetRoot();
    for (std::size_t index = 0; index <= TaskQueue::MaxDirectoryEntries; ++index) {
        AddKnown(std::to_string(index), std::filesystem::file_type::regular, Attributes(FileMode, 1, 1));
    }
    root.Directory().SetChildrenKnown(true);
    FileHandle handle;
    EXPECT_FALSE(Asks(handle, 0, 4096));
    root.FindChild("7")->Client().InvalidateAttributes();
    EXPECT_TRUE(Asks(handle, 0, 4096));
}

TEST_F(LocalListingTest, OpendirDoesNotWait)
{
    Know({});
    fuse_file_info fileInfo {};
    fileInfo.flags = O_DIRECTORY;
    const int replies = session.Replies();
    ASSERT_TRUE(Send(TaskQueue::RequestOpenDirJob(session.NewRequest(), FUSE_ROOT_ID, &fileInfo))) << "the server is told";
    ASSERT_EQ(session.Replies(), replies + 1);
    EXPECT_EQ(session.LastError(), 0);
    const auto* const handle = reinterpret_cast<const FileHandle*>(session.LastOpen().fh); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
    const auto& files = tree.GetClientSession().GetOpenFiles();
    ASSERT_TRUE(files.contains(handle->remoteFile));
    EXPECT_TRUE(files.at(handle->remoteFile).directory);
    EXPECT_EQ(files.at(handle->remoteFile).serverInode, FileSystem::RootInode);

    tree.GetRoot().Directory().SetChildrenKnown(false);
    ASSERT_TRUE(Send(TaskQueue::RequestOpenDirJob(session.NewRequest(), FUSE_ROOT_ID, &fileInfo)));
    EXPECT_EQ(session.Replies(), replies + 1) << "the client does not know it";
}

// With the ID the client chose, and without an answer. A directory that cannot be opened
// has a handle too: the client closes it.
TEST(OpenDirectoryTest, ServerTakesTheIdOfTheClient)
{
    const TempDir dir;
    std::filesystem::create_directory(dir.Path() / "dir");
    std::filesystem::create_directory(dir.Path() / "gone");
    FileSystem::FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    auto& files = tree.GetServerFiles();
    auto& leaf = tree.GetRoot().AddChild("dir", std::filesystem::file_type::directory, 0);
    auto& gone = tree.GetRoot().AddChild("gone", std::filesystem::file_type::directory, 0);
    const auto held = gone.shared_from_this();
    std::filesystem::remove(dir.Path() / "gone");

    for (const bool exists : { true, false }) {
        auto& opened = exists ? leaf : gone;
        const auto inode = files.IssueServerInode(opened);
        Protocol::MessageWriter request(MakeFreePackets(4));
        request << std::uint64_t { 0 } << inode << ClientFile;
        EXPECT_TRUE(RunJob<TaskQueue::ResponseOpenDirJob>(tree, request).empty());
        const auto handle = files.GetRemoteFileHandleRegistry().Acquire(ClientFile);
        ASSERT_NE(handle, nullptr);
        EXPECT_EQ(handle->openError == 0, exists);
        EXPECT_TRUE(opened.Server().IsListed());
        EXPECT_EQ(opened.GetNlookup(), 1U);

        const FileHandle* const clientHandle = nullptr;
        Protocol::MessageWriter release(MakeFreePackets(4));
        release << std::uint64_t { 0 } << inode << ClientFile << clientHandle;
        (void)RunJob<TaskQueue::ResponseReleaseDirJob>(tree, release);
        EXPECT_EQ(files.GetRemoteFileHandleRegistry().Acquire(ClientFile), nullptr);
        EXPECT_FALSE(held->Server().IsListed());
        EXPECT_EQ(held->GetNlookup(), 0U);
    }
}

} // namespace FastTransport::Test

#endif // __linux__
