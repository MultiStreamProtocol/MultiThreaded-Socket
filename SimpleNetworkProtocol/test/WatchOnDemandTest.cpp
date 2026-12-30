#include <gtest/gtest.h>

#ifdef __linux__

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <functional>
#include <fuse3/fuse_lowlevel.h>
#include <map>
#include <memory>
#include <set>
#include <span>
#include <string>
#include <sys/stat.h>
#include <utility>
#include <vector>

#include "FileHandle.hpp"
#include "FileSystem/ResponseForgetMultiJob.hpp"
#include "FileSystem/ResponseGetAttrJob.hpp"
#include "FileSystem/ResponseLookupJob.hpp"
#include "FileSystem/ResponseMknodJob.hpp"
#include "FileSystem/ResponseOpenDirJob.hpp"
#include "FileSystem/ResponseReadDirPlusJob.hpp"
#include "FileSystem/ResponseReleaseDirJob.hpp"
#include "FileSystem/ResponseSetAttrJob.hpp"
#include "FileTree.hpp"
#include "IDirectoryWatcher.hpp"
#include "Inode.hpp"
#include "Leaf.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "RemoteFileHandle.hpp"
#include "TestPacketSize.hpp"

// Which directories the server watches for the client, driven through the
// real request handlers.

namespace {

using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::IDirectoryWatcher;
using FastTransport::FileSystem::RemoteFileId;
using FastTransport::FileSystem::RootInode;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::TaskQueue::ResponseForgetMultiJob;
using FastTransport::TaskQueue::ResponseFuseNetworkJob;
using FastTransport::TaskQueue::ResponseGetAttrJob;
using FastTransport::TaskQueue::ResponseLookupJob;
using FastTransport::TaskQueue::ResponseMknodJob;
using FastTransport::TaskQueue::ResponseOpenDirJob;
using FastTransport::TaskQueue::ResponseReadDirPlusJob;
using FastTransport::TaskQueue::ResponseReleaseDirJob;
using FastTransport::TaskQueue::ResponseSetAttrJob;

using Paths = std::set<std::filesystem::path>;

class RecordingWatcher : public IDirectoryWatcher {
public:
    int Watch(const std::filesystem::path& directory) override
    {
        _watches[++_last] = directory;
        if (onWatch) {
            onWatch(directory);
        }
        return _last;
    }
    void Unwatch(int watch) override { _watches.erase(watch); }
    [[nodiscard]] bool IsWatched(int watch) const override { return _watches.contains(watch); }

    [[nodiscard]] Paths Watched() const
    {
        Paths paths;
        for (const auto& [watch, path] : _watches) {
            EXPECT_TRUE(paths.insert(path).second) << "watched twice: " << path;
        }
        return paths;
    }

    std::function<void(const std::filesystem::path&)> onWatch; // NOLINT(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)

private:
    std::map<int, std::filesystem::path> _watches;
    int _last = 0;
};

class WatchOnDemandTest : public testing::Test {
protected:
    struct Entry {
        std::uint64_t inode = 0;
        std::uintmax_t size = 0;
        std::uint64_t nlink = 0;
        int error = 0;
        mode_t mode = 0;
    } __attribute__((aligned(32)));

    WatchOnDemandTest()
    {
        std::filesystem::remove_all(root);
        std::filesystem::create_directories(root / "dir" / "sub");
        std::filesystem::create_directories(root / "other");
        std::ofstream(root / "dir" / "file") << "data";
        tree.GetServerFiles().SetDirectoryWatcher(watcher);
    }
    void TearDown() override { std::filesystem::remove_all(root); }

    MessageReader Run(ResponseFuseNetworkJob&& job, MessageWriter& request) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
    {
        job.InitReader(MessageReader(request.GetWritedPackets()));
        MessageWriter reply(FastTransport::Test::CreateBuffers(110));
        job.ExecuteResponse({}, reply, tree);
        auto packets = reply.GetWritedPackets();
        return packets.empty() ? MessageReader() : MessageReader(std::move(packets)); // forget has no reply
    }

    Entry Lookup(std::uint64_t parent, const std::string& name)
    {
        MessageWriter request(FastTransport::Test::CreateBuffers(2));
        request << static_cast<fuse_req_t>(nullptr) << static_cast<fuse_ino_t>(parent) << name;
        return ReadEntry(Run(ResponseLookupJob {}, request));
    }

    Entry MakeDirectory(std::uint64_t parent, const std::string& name)
    {
        MessageWriter request(FastTransport::Test::CreateBuffers(2));
        request << static_cast<fuse_req_t>(nullptr) << static_cast<fuse_ino_t>(parent) << name
                << static_cast<mode_t>(S_IFDIR | 0755) << dev_t {} << uid_t {} << gid_t {} // NOLINT(bugprone-signed-bitwise)
                << std::uint64_t {} << timespec {} << std::string();
        return ReadEntry(Run(ResponseMknodJob {}, request));
    }

    void GetAttr(std::uint64_t inode)
    {
        MessageWriter request(FastTransport::Test::CreateBuffers(2));
        request << static_cast<fuse_req_t>(nullptr) << fuse_ino_t {} << static_cast<fuse_ino_t>(inode) << RemoteFileId::Invalid;
        Run(ResponseGetAttrJob {}, request);
    }

    void SetMode(std::uint64_t inode, mode_t mode)
    {
        MessageWriter request(FastTransport::Test::CreateBuffers(2));
        request << static_cast<fuse_req_t>(nullptr) << fuse_ino_t {} << static_cast<fuse_ino_t>(inode) << RemoteFileId::Invalid
                << FUSE_SET_ATTR_MODE << mode << uid_t {} << gid_t {} << off_t {} << timespec {} << timespec {};
        Run(ResponseSetAttrJob {}, request);
    }

    // Returns the names listed.
    std::string List(std::uint64_t inode)
    {
        MessageWriter request(FastTransport::Test::CreateBuffers(2));
        request << static_cast<fuse_req_t>(nullptr) << fuse_ino_t {} << static_cast<fuse_ino_t>(inode)
                << std::size_t { 4096 } << off_t {} << RemoteFileId::Invalid;
        auto reply = Run(ResponseReadDirPlusJob {}, request);
        MessageType type {};
        fuse_req_t fuseRequest = nullptr;
        fuse_ino_t clientInode = 0;
        IPacket::List data;
        std::uint32_t links = 0;
        reply >> type >> fuseRequest >> clientInode >> links >> data;
        EXPECT_EQ(links, 0U);
        std::string bytes;
        for (auto& packet : data) {
            for (const std::byte byte : packet->GetPayload()) {
                bytes.push_back(static_cast<char>(byte));
            }
        }
        return bytes;
    }

    RemoteFileId OpenDirectory(std::uint64_t inode)
    {
        MessageWriter request(FastTransport::Test::CreateBuffers(2));
        request << static_cast<fuse_req_t>(nullptr) << static_cast<fuse_ino_t>(inode) << RemoteFileId::Invalid;
        auto reply = Run(ResponseOpenDirJob {}, request);
        MessageType type {};
        fuse_req_t fuseRequest = nullptr;
        int error = 0;
        RemoteFileId file = RemoteFileId::Invalid;
        reply >> type >> fuseRequest >> error;
        EXPECT_EQ(error, 0);
        reply >> file;
        return file;
    }

    void CloseDirectory(std::uint64_t inode, RemoteFileId file)
    {
        MessageWriter request(FastTransport::Test::CreateBuffers(2));
        const FastTransport::FileSystem::FileHandle* const handle = nullptr;
        request << static_cast<fuse_req_t>(nullptr) << static_cast<fuse_ino_t>(inode) << file << handle;
        Run(ResponseReleaseDirJob {}, request);
    }

    void Forget(std::uint64_t inode, std::uint64_t nlookup)
    {
        MessageWriter request(FastTransport::Test::CreateBuffers(2));
        const std::vector<FileTree::ServerForget> forgets { { .serverInode = inode, .nlookup = nlookup } };
        request << static_cast<fuse_req_t>(nullptr) << std::span(forgets);
        Run(ResponseForgetMultiJob {}, request);
    }

    // NOLINTBEGIN(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    std::filesystem::path root = "/tmp/watch_on_demand_test";
    std::shared_ptr<RecordingWatcher> watcher = std::make_shared<RecordingWatcher>();
    FileTree tree { std::filesystem::path(root), root / "cache" };
    // NOLINTEND(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)

private:
    static Entry ReadEntry(MessageReader reply)
    {
        MessageType type {};
        fuse_req_t request = nullptr;
        fuse_ino_t parent = 0;
        std::string name;
        Entry entry;
        reply >> type >> request >> parent >> name >> entry.error;
        if (entry.error == 0) {
            reply >> entry.inode >> entry.mode >> entry.nlink >> entry.size;
        }
        return entry;
    }
};

} // namespace

TEST_F(WatchOnDemandTest, LookupWatchesTheDirectoriesTheClientUses)
{
    EXPECT_TRUE(watcher->Watched().empty());
    const auto directory = Lookup(RootInode, "dir");
    ASSERT_EQ(directory.error, 0);
    EXPECT_EQ(watcher->Watched(), (Paths { root, root / "dir" }));

    // Files are reported by their directory. Nothing is watched twice.
    EXPECT_EQ(Lookup(directory.inode, "file").error, 0);
    EXPECT_EQ(Lookup(RootInode, "dir").error, 0);
    EXPECT_EQ(watcher->Watched(), (Paths { root, root / "dir" }));
}

// The client caches that a name is missing, and must hear when it appears.
TEST_F(WatchOnDemandTest, FailedLookupWatchesTheDirectory)
{
    EXPECT_EQ(Lookup(RootInode, "missing").error, ENOENT);
    EXPECT_EQ(watcher->Watched(), (Paths { root }));
}

// `ls` of a directory with many subdirectories needs one watch: the kernel
// keeps listed entries for a second only.
TEST_F(WatchOnDemandTest, ListingWatchesOnlyTheListedDirectory)
{
    const auto listed = List(RootInode);
    EXPECT_NE(listed.find("dir"), std::string::npos);
    EXPECT_EQ(watcher->Watched(), (Paths { root }));

    // The attributes of a listed one, and what is in it, are cached longer.
    const auto directory = tree.GetRoot().FindChild("dir");
    ASSERT_NE(directory, nullptr);
    GetAttr(directory->GetServerInode());
    EXPECT_EQ(watcher->Watched(), (Paths { root, root / "dir" }));
    const auto other = tree.GetRoot().FindChild("other");
    ASSERT_NE(other, nullptr);
    EXPECT_EQ(Lookup(other->GetServerInode(), "missing").error, ENOENT);
    EXPECT_EQ(watcher->Watched(), (Paths { root, root / "dir", root / "other" }));
}

// The reply to a chmod of a directory that was only listed is cached too.
TEST_F(WatchOnDemandTest, ChangedDirectoryIsWatched)
{
    List(RootInode);
    const auto directory = tree.GetRoot().FindChild("dir");
    ASSERT_NE(directory, nullptr);
    SetMode(directory->GetServerInode(), 0700);
    EXPECT_EQ(watcher->Watched(), (Paths { root, root / "dir" }));
}

TEST_F(WatchOnDemandTest, MadeDirectoryIsWatched)
{
    ASSERT_EQ(MakeDirectory(RootInode, "made").error, 0);
    EXPECT_EQ(watcher->Watched(), (Paths { root, root / "made" }));
}

TEST_F(WatchOnDemandTest, ForgottenDirectoryIsNotWatched)
{
    const auto directory = Lookup(RootInode, "dir");
    Lookup(RootInode, "dir");
    Forget(directory.inode, 1);
    EXPECT_EQ(watcher->Watched(), (Paths { root, root / "dir" }));
    Forget(directory.inode, 1);
    EXPECT_EQ(watcher->Watched(), (Paths { root }));

    // And again when the client comes back, also after the watch ended by
    // itself.
    EXPECT_EQ(Lookup(RootInode, "dir").error, 0);
    EXPECT_EQ(watcher->Watched(), (Paths { root, root / "dir" }));
}

// What the client is told is read after the watch began: a change before it
// is in the reply, one after it is reported.
TEST_F(WatchOnDemandTest, AttributesAreReadAfterTheWatchBegan)
{
    watcher->onWatch = [this](const std::filesystem::path& directory) {
        if (directory == root / "dir") {
            std::filesystem::permissions(directory, std::filesystem::perms::owner_all);
        }
    };
    const auto directory = Lookup(RootInode, "dir");
    ASSERT_EQ(directory.error, 0);
    EXPECT_EQ(directory.mode & 0777U, 0700U);
}

// The same for the names of a listing.
TEST_F(WatchOnDemandTest, DirectoryIsReadAfterTheWatchBegan)
{
    watcher->onWatch = [this](const std::filesystem::path& directory) {
        if (directory == root) {
            std::ofstream(root / "late") << "data";
        }
    };
    EXPECT_NE(List(RootInode).find("late"), std::string::npos);
}

// Nobody told the server what happened in a directory while it was not
// watched: names it remembers may be gone or be something else.
TEST_F(WatchOnDemandTest, ChangesWhileNotWatchedAreFound)
{
    const auto directory = Lookup(RootInode, "dir");
    const auto file = Lookup(directory.inode, "file");
    EXPECT_NE(List(directory.inode).find("sub"), std::string::npos);
    Forget(file.inode, 2);

    std::filesystem::remove(root / "dir" / "file");
    std::filesystem::remove(root / "dir" / "sub");
    std::filesystem::create_directories(root / "dir" / "file");

    EXPECT_EQ(List(directory.inode).find("sub"), std::string::npos) << "a deleted entry is listed";
    const auto replaced = Lookup(directory.inode, "file");
    ASSERT_EQ(replaced.error, 0);
    EXPECT_TRUE(S_ISDIR(replaced.mode));
    const auto leaf = tree.GetRoot().FindChild("dir")->FindChild("file");
    ASSERT_NE(leaf, nullptr);
    EXPECT_EQ(leaf->GetType(), std::filesystem::file_type::directory);
    EXPECT_TRUE(watcher->Watched().contains(root / "dir" / "file"));
}

// The tree only grew: a Leaf stayed until its name was removed.
TEST_F(WatchOnDemandTest, ForgottenEntriesLeaveTheTree)
{
    const auto directory = Lookup(RootInode, "dir");
    const auto file = Lookup(directory.inode, "file");
    // The directory stays for what is in it.
    Forget(directory.inode, 1);
    EXPECT_NE(tree.GetRoot().FindChild("dir"), nullptr);
    Forget(file.inode, 1);
    EXPECT_TRUE(tree.GetRoot().GetChildren().empty());

    // In the other order, and the root itself is never dropped.
    const auto again = Lookup(RootInode, "dir");
    const auto fileAgain = Lookup(again.inode, "file");
    Forget(fileAgain.inode, 1);
    ASSERT_NE(tree.GetRoot().FindChild("dir"), nullptr);
    EXPECT_TRUE(tree.GetRoot().FindChild("dir")->GetChildren().empty());
    Forget(again.inode, 1);
    EXPECT_TRUE(tree.GetRoot().GetChildren().empty());
    EXPECT_EQ(Lookup(RootInode, "other").error, 0);
}

TEST_F(WatchOnDemandTest, NamesOfOneFileShareItsLeaf)
{
    std::filesystem::create_hard_link(root / "dir" / "file", root / "other" / "second");
    const auto dir = Lookup(RootInode, "dir");
    const auto other = Lookup(RootInode, "other");
    const auto first = Lookup(dir.inode, "file");
    const auto second = Lookup(other.inode, "second");
    EXPECT_EQ(first.inode, second.inode);
    EXPECT_EQ(second.nlink, 2U);
    const auto leaf = tree.FindLeafByServerInode(first.inode);
    ASSERT_NE(leaf, nullptr);
    EXPECT_EQ(leaf->GetNames().size(), 2U);

    // The first name goes: the file is found by the other one.
    std::filesystem::remove(root / "dir" / "file");
    EXPECT_EQ(Lookup(dir.inode, "file").error, ENOENT);
    EXPECT_EQ(leaf->GetFullPath(), root / "other" / "second");
    EXPECT_FALSE(leaf->IsDetached());

    // Someone puts another file there, unnoticed.
    std::filesystem::create_hard_link(root / "other" / "second", root / "dir" / "file");
    EXPECT_EQ(Lookup(dir.inode, "file").inode, first.inode);
    std::ofstream(root / "new") << "new";
    std::filesystem::rename(root / "new", root / "dir" / "file");
    EXPECT_NE(Lookup(dir.inode, "file").inode, first.inode);
    EXPECT_EQ(Lookup(other.inode, "second").inode, first.inode);
}

TEST_F(WatchOnDemandTest, ListedNamesOfOneFileShareItsLeaf)
{
    std::filesystem::create_hard_link(root / "dir" / "file", root / "dir" / "again");
    const auto dir = Lookup(RootInode, "dir");
    const std::string names = List(dir.inode);
    EXPECT_NE(names.find("again"), std::string::npos);
    EXPECT_NE(names.find("file"), std::string::npos);
    const auto file = Lookup(dir.inode, "file");
    EXPECT_EQ(Lookup(dir.inode, "again").inode, file.inode);

    // Two of the listing, two of the lookups: then every name is gone.
    const auto leaf = tree.FindLeafByServerInode(dir.inode);
    Forget(file.inode, 3);
    EXPECT_NE(leaf->FindChild("again"), nullptr);
    Forget(file.inode, 1);
    EXPECT_EQ(leaf->FindChild("again"), nullptr);
    EXPECT_EQ(leaf->FindChild("file"), nullptr);
}

// The Leaves of a listed directory stay until the listing is closed.
TEST_F(WatchOnDemandTest, ListedDirectoryKeepsItsEntries)
{
    const auto directory = Lookup(RootInode, "dir");
    const auto listing = OpenDirectory(directory.inode);
    List(directory.inode);
    const auto leaf = tree.GetRoot().FindChild("dir");
    Forget(leaf->FindChild("file")->GetServerInode(), 1);
    EXPECT_NE(leaf->FindChild("file"), nullptr);
    CloseDirectory(directory.inode, listing);
    EXPECT_EQ(leaf->FindChild("file"), nullptr);
    EXPECT_NE(leaf->FindChild("sub"), nullptr) << "the client holds it";
}

#endif // __linux__
