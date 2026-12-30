#include <gtest/gtest.h>

#ifdef __linux__

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <functional>
#include <fuse3/fuse_lowlevel.h>
#include <linux/fuse.h>
#include <map>
#include <memory>
#include <span>
#include <string>
#include <sys/inotify.h>
#include <sys/types.h>
#include <unistd.h>
#include <utility>
#include <vector>

#include "FileSystem/ResponseOpenDirJob.hpp"
#include "FileSystem/ResponseReadDirPlusJob.hpp"
#include "FileSystem/ResponseReclaimLeavesJob.hpp"
#include "FileSystem/ResponseReleaseDirJob.hpp"
#include "FileTree.hpp"
#include "Inode.hpp"
#include "Leaf.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "RemoteFileHandle.hpp"
#include "ServerJobHelpers.hpp"
#include "TestPacketSize.hpp"

// A listing of several pages, driven through the server's request handlers.

namespace {

using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::RemoteFileHandle;
using FastTransport::FileSystem::RemoteFileId;
using FastTransport::FileSystem::RootInode;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::TaskQueue::ResponseOpenDirJob;
using FastTransport::TaskQueue::ResponseReadDirPlusJob;
using FastTransport::TaskQueue::ResponseReclaimFilesJob;
using FastTransport::TaskQueue::ResponseReleaseDirJob;
using FastTransport::Test::MakeFreePackets;
using FastTransport::Test::RunJob;
using FastTransport::Test::RunRelease;
using FastTransport::Test::TempDir;

using Names = std::vector<std::string>;
// The names, each with the offset the listing goes on at after it.
using Page = std::vector<std::pair<std::string, off_t>>;

constexpr std::size_t PageSize = 1024;
constexpr int FirstFile = 10; // two digits each, so they sort as they count
constexpr int FileCount = 50;

void AppendEntries(std::span<const std::byte> payload, Page& page)
{
    constexpr std::size_t NameOffset = offsetof(fuse_direntplus, dirent.name);
    while (payload.size() >= NameOffset) {
        // The payload is not aligned.
        fuse_direntplus entry {};
        std::memcpy(&entry, payload.data(), NameOffset);
        const auto name = payload.subspan(NameOffset, entry.dirent.namelen);
        page.emplace_back(std::string(reinterpret_cast<const char*>(name.data()), name.size()), static_cast<off_t>(entry.dirent.off)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
        payload = payload.subspan((NameOffset + name.size() + 7U) & ~static_cast<std::size_t>(7));
    }
}

// The targets of the links in the page, by the server's inode, go into `links`.
Page RequestPage(FileTree& tree, RemoteFileId file, off_t offset, std::map<std::uint64_t, std::string>& links)
{
    MessageWriter request(MakeFreePackets(4));
    request << std::uint64_t { 0 } << fuse_ino_t {} << static_cast<fuse_ino_t>(RootInode) << PageSize << offset << file;
    ResponseReadDirPlusJob job;
    job.InitReader(MessageReader(request.GetWritedPackets()));
    MessageWriter writer(FastTransport::Test::CreateBuffers(110));
    job.ExecuteResponse({}, writer, tree);

    MessageReader reply(writer.GetWritedPackets());
    MessageType type {};
    std::uint64_t requestId = 0;
    fuse_ino_t clientInode = 0;
    IPacket::List data;
    std::uint32_t linkCount = 0;
    reply >> type >> requestId >> clientInode >> linkCount;
    for (std::uint32_t index = 0; index < linkCount && !reply.IsBad(); ++index) {
        std::uint64_t link = 0;
        reply >> link;
        reply >> links[link];
    }
    reply >> data;
    EXPECT_FALSE(reply.IsBad());
    EXPECT_EQ(type, MessageType::ResponseReadDirPlus);
    Page page;
    for (auto& packet : data) {
        AppendEntries(packet->GetPayload(), page);
    }
    return page;
}

// Reads the root page by page, as the kernel does.
class Listing {
public:
    Listing(FileTree& tree, RemoteFileId file, off_t offset)
        : _tree(tree)
        , _file(file)
        , _offset(offset)
    {
    }

    // Returns whether anything was in it.
    bool ReadPage()
    {
        const Page page = RequestPage(_tree, _file, _offset, _links);
        if (page.empty()) {
            return false;
        }
        for (const auto& [name, next] : page) {
            _names.push_back(name);
        }
        const off_t next = page.back().second;
        if (next <= _offset) {
            ADD_FAILURE() << "the listing does not go on after " << _offset;
            return false;
        }
        _offset = next;
        return true;
    }

    void ReadToEnd()
    {
        bool more = true;
        while (more) {
            more = ReadPage();
        }
    }

    [[nodiscard]] const Names& GetNames() const { return _names; }
    [[nodiscard]] const std::map<std::uint64_t, std::string>& GetLinks() const { return _links; }
    [[nodiscard]] off_t GetOffset() const { return _offset; }

private:
    std::reference_wrapper<FileTree> _tree;
    RemoteFileId _file;
    off_t _offset;
    Names _names;
    std::map<std::uint64_t, std::string> _links;
};

// Counts how often a directory is opened, which is needed to read it.
class DirectoryOpens {
public:
    explicit DirectoryOpens(const std::filesystem::path& directory)
        : _inotify(inotify_init1(IN_NONBLOCK | IN_CLOEXEC))
    {
        EXPECT_GE(inotify_add_watch(_inotify, directory.c_str(), IN_OPEN), 0);
    }
    DirectoryOpens(const DirectoryOpens&) = delete;
    DirectoryOpens(DirectoryOpens&&) = delete;
    DirectoryOpens& operator=(const DirectoryOpens&) = delete;
    DirectoryOpens& operator=(DirectoryOpens&&) = delete;
    ~DirectoryOpens() { close(_inotify); }

    // Since the last call. Equal events in a row become one, so call it after each
    // page. An event of the directory itself has no name after it.
    [[nodiscard]] std::size_t Take() const
    {
        std::array<std::byte, 4096> events {};
        const ssize_t size = read(_inotify, events.data(), events.size());
        return size > 0 ? static_cast<std::size_t>(size) / sizeof(inotify_event) : 0;
    }

private:
    int _inotify;
};

class DirectoryListingTest : public testing::Test {
protected:
    DirectoryListingTest()
    {
        std::filesystem::create_directories(share);
        for (int i = 0; i < FileCount; ++i) {
            CreateFile("file" + std::to_string(FirstFile + i));
        }
    }
    void TearDown() override { tree.GetServerFiles().ForgetClient(); }

    void CreateFile(const std::string& name) const { std::ofstream(share / name) << "data"; }

    // What is listed at first.
    static Names InitialNames()
    {
        Names names { ".", ".." };
        for (int i = 0; i < FileCount; ++i) {
            names.push_back("file" + std::to_string(FirstFile + i));
        }
        return names;
    }

    // The same with a file "a", which sorts before the others.
    static Names NamesWithNewFile()
    {
        Names names = InitialNames();
        names.insert(names.begin() + 2, "a");
        return names;
    }

    RemoteFileId OpenDirectory()
    {
        MessageWriter request(MakeFreePackets(4));
        request << std::uint64_t { 0 } << static_cast<fuse_ino_t>(RootInode) << RemoteFileId::Invalid;
        MessageReader reply(RunJob<ResponseOpenDirJob>(tree, request));
        MessageType type {};
        std::uint64_t requestId = 0;
        int error = -1;
        RemoteFileId file = RemoteFileId::Invalid;
        reply >> type >> requestId >> error;
        EXPECT_EQ(error, 0);
        if (error == 0) {
            reply >> file;
        }
        return file;
    }

    // Lists the first page, and returns the handle with the names it keeps.
    std::weak_ptr<RemoteFileHandle> BeginListing(RemoteFileId file)
    {
        EXPECT_TRUE(Listing(tree, file, 0).ReadPage());
        const auto handle = tree.GetServerFiles().GetRemoteFileHandleRegistry().Acquire(file);
        EXPECT_TRUE(handle != nullptr && handle->names.has_value());
        return handle;
    }

    // NOLINTBEGIN(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    TempDir dir;
    std::filesystem::path share = dir.Path() / "share";
    FileTree tree { std::filesystem::path(share), dir.Path() / "cache" };
    // NOLINTEND(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
};

} // namespace

// Regression: every page read the whole directory, so the time of a listing grew
// with the square of its size.
TEST_F(DirectoryListingTest, DirectoryIsReadOnce)
{
    Listing listing(tree, OpenDirectory(), 0);
    const DirectoryOpens opens(share);
    std::size_t reads = 0;
    int pages = 0;
    bool more = true;
    while (more) {
        more = listing.ReadPage();
        reads += opens.Take();
        ++pages;
    }
    EXPECT_GT(pages, 3);
    EXPECT_EQ(reads, 1U);
    EXPECT_EQ(listing.GetNames(), InitialNames());
}

TEST_F(DirectoryListingTest, TargetsOfLinksAreSent)
{
    std::filesystem::create_symlink("file10", share / "good");
    std::filesystem::create_symlink("nowhere", share / "zbroken");
    Listing listing(tree, OpenDirectory(), 0);
    listing.ReadToEnd();
    Names expected = InitialNames();
    expected.insert(expected.end(), { "good", "zbroken" });
    EXPECT_EQ(listing.GetNames(), expected);
    const auto inode = [&](const std::string& name) { return tree.GetRoot().FindChild(name)->GetServerInode(); };
    EXPECT_EQ(listing.GetLinks(), (std::map<std::uint64_t, std::string> { { inode("good"), "file10" }, { inode("zbroken"), "nowhere" } }));
}

// Regression: an offset was a position among the current files, so a new one
// moved those after it and an entry came twice.
TEST_F(DirectoryListingTest, CreatedFileMovesNothing)
{
    Listing listing(tree, OpenDirectory(), 0);
    EXPECT_TRUE(listing.ReadPage());
    CreateFile("a");
    listing.ReadToEnd();
    EXPECT_EQ(listing.GetNames(), InitialNames());
}

// Regression: likewise, a removed file made another one be missed.
TEST_F(DirectoryListingTest, RemovedFileHidesNothing)
{
    const std::string sent = "file10";
    const std::string unsent = "file40";
    Listing listing(tree, OpenDirectory(), 0);
    EXPECT_TRUE(listing.ReadPage());
    ASSERT_TRUE(std::ranges::contains(listing.GetNames(), sent));
    ASSERT_FALSE(std::ranges::contains(listing.GetNames(), unsent));
    for (const auto& name : { sent, unsent }) {
        std::filesystem::remove(share / name);
        // As ProcessInotifyEventJob does.
        tree.GetRoot().RemoveChild(name);
    }
    listing.ReadToEnd();

    Names expected = InitialNames();
    std::erase(expected, unsent);
    EXPECT_EQ(listing.GetNames(), expected);
}

TEST_F(DirectoryListingTest, TwoListingsAreIndependent)
{
    Listing first(tree, OpenDirectory(), 0);
    Listing second(tree, OpenDirectory(), 0);
    EXPECT_TRUE(first.ReadPage());
    CreateFile("a");
    EXPECT_TRUE(second.ReadPage());
    bool more = true;
    while (more) {
        const bool firstMore = first.ReadPage();
        const bool secondMore = second.ReadPage();
        more = firstMore || secondMore;
    }
    EXPECT_EQ(first.GetNames(), InitialNames());
    EXPECT_EQ(second.GetNames(), NamesWithNewFile());
}

TEST_F(DirectoryListingTest, RewindShowsNewFiles)
{
    const auto file = OpenDirectory();
    Listing listing(tree, file, 0);
    listing.ReadToEnd();
    EXPECT_EQ(listing.GetNames(), InitialNames());

    CreateFile("a");
    Listing again(tree, file, 0);
    again.ReadToEnd();
    EXPECT_EQ(again.GetNames(), NamesWithNewFile());
}

// The server was started anew during the listing: the client goes on with the
// offset and the handle it has.
TEST_F(DirectoryListingTest, PageWithoutAListIsAnswered)
{
    const auto file = OpenDirectory();
    Listing before(tree, file, 0);
    EXPECT_TRUE(before.ReadPage());
    const auto sent = static_cast<std::ptrdiff_t>(before.GetNames().size());
    const Names all = InitialNames();
    const Names rest(all.begin() + sent, all.end());

    FileTree restarted(std::filesystem::path(share), dir.Path() / "cache of the restarted");
    MessageWriter request(MakeFreePackets(4));
    request << std::uint32_t { 1 } << file << RootInode << O_RDONLY << std::uint8_t { 1 };
    EXPECT_TRUE(RunJob<ResponseReclaimFilesJob>(restarted, request).empty());

    Listing after(restarted, file, before.GetOffset());
    after.ReadToEnd();
    EXPECT_EQ(after.GetNames(), rest);

    Listing withoutHandle(restarted, RemoteFileId::Invalid, before.GetOffset());
    withoutHandle.ReadToEnd();
    EXPECT_EQ(withoutHandle.GetNames(), rest);

    // Files were removed meanwhile.
    EXPECT_FALSE(Listing(restarted, RemoteFileId::Invalid, 1000).ReadPage());
    restarted.GetServerFiles().ForgetClient();
}

TEST_F(DirectoryListingTest, OnlySentEntriesHaveLeaves)
{
    Listing listing(tree, OpenDirectory(), 0);
    EXPECT_TRUE(listing.ReadPage());
    EXPECT_LT(listing.GetNames().size(), static_cast<std::size_t>(FileCount));
    EXPECT_EQ(tree.GetRoot().GetChildren().size(), listing.GetNames().size() - 2) << "without . and ..";
}

TEST_F(DirectoryListingTest, ListIsFreedWithTheHandle)
{
    const auto file = OpenDirectory();
    const auto closed = BeginListing(file);
    EXPECT_FALSE(closed.expired());
    EXPECT_EQ(RunRelease<ResponseReleaseDirJob>(tree, RootInode, file, nullptr).error, 0);
    EXPECT_TRUE(closed.expired());

    // The client is gone without closing it.
    const auto left = BeginListing(OpenDirectory());
    EXPECT_FALSE(left.expired());
    tree.GetServerFiles().ForgetClient();
    EXPECT_TRUE(left.expired());
}

#endif // __linux__
