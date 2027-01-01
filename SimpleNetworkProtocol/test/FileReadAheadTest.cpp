#include <gtest/gtest.h>

#ifdef __linux__

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <fcntl.h>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <iterator>
#include <memory>
#include <string>
#include <sys/types.h>
#include <utility>
#include <vector>

#include "FileCache/ReadFileAheadJob.hpp"
#include "FileReadAhead.hpp"
#include "FileSystem/FuseNetworkJob.hpp"
#include "FileSystem/RequestOpenJob.hpp"
#include "FileSystem/ResponseReadFileInJob.hpp"
#include "FileTree.hpp"
#include "InodeOf.hpp"
#include "Leaf.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "MetadataCacheFixture.hpp"
#include "RemoteFileHandle.hpp"
#include "WholeDirectories.hpp"

// While an application reads the small files of a directory one after another the client
// fetches those to come.

namespace FastTransport::Test {

namespace {
    using FileSystem::FileReadAhead;
    using FileSystem::FileTree;
    using FileSystem::Leaf;
    using FileSystem::RemoteFileId;
    using FileSystem::WholeDirectories;
    using Names = std::vector<std::string>;

    class FileReadAheadTest : public testing::Test {
    protected:
        Leaf& AddDirectory(Leaf& parent, const std::string& name)
        {
            auto& directory = parent.AddChild(std::filesystem::path(name), std::filesystem::file_type::directory, 0);
            directory.SetServerInode(++_inode);
            directory.Directory().SetChildrenKnown(true);
            return directory;
        }
        Leaf& AddFile(Leaf& parent, const std::string& name, std::uintmax_t size)
        {
            auto& file = parent.AddChild(std::filesystem::path(name), std::filesystem::file_type::regular, size);
            file.SetServerInode(++_inode);
            file.NoteServerLookup();
            return file;
        }
        std::vector<Leaf*> AddFiles(Leaf& parent, int count, std::uintmax_t size)
        {
            std::vector<Leaf*> files;
            for (int index = 100; index < 100 + count; ++index) {
                files.push_back(&AddFile(parent, parent.GetName().native() + std::to_string(index), size));
            }
            return files;
        }
        // One of `files`, the entries of a directory, that is not the one after `last` in any
        // order. The addresses, by which one of the orders goes, are random. The first of a
        // directory may come after a file of another one.
        static std::size_t Unrelated(const std::vector<Leaf*>& files, const Leaf& last)
        {
            auto byInode = files;
            std::ranges::sort(byInode, {}, [](const Leaf* file) { return InodeOf(*file); });
            const auto comesFirst = [&last](const std::vector<Leaf*>& order, const Leaf* file) {
                const auto place = std::ranges::find(order, file);
                return place == order.begin() || *std::prev(place) == &last;
            };
            for (std::size_t index = 10; index < files.size(); ++index) {
                if (files.at(index) != &last && !comesFirst(files, files.at(index)) && !comesFirst(byInode, files.at(index))) {
                    return index;
                }
            }
            ADD_FAILURE() << "too few files";
            return 0;
        }
        // Until something is to be fetched, `most` at most. Returns the opened ones.
        std::vector<Leaf*> OpenInNoOrder(const std::vector<Leaf*>& files, std::size_t most)
        {
            std::vector<Leaf*> opened { files.front() };
            Open(*files.front());
            while (opened.size() < most) {
                EXPECT_TRUE(Take().empty()) << opened.size();
                opened.push_back(UnrelatedToAll(files, files, opened));
                Open(*opened.back());
            }
            return opened;
        }
        void Arrive(Leaf& directory, const std::string& name) { ahead.NoteArrived(*directory.FindChild(name), now); }
        // As Unrelated, one of `candidates` and not of `opened`.
        static Leaf* UnrelatedToAll(const std::vector<Leaf*>& files, const std::vector<Leaf*>& candidates, const std::vector<Leaf*>& opened)
        {
            std::vector<Leaf*> byInode = files;
            std::ranges::sort(byInode, {}, [](const Leaf* file) { return InodeOf(*file); });
            const auto follows = [&opened](const std::vector<Leaf*>& order, const Leaf* file) {
                const auto place = std::ranges::find(order, file);
                return place != order.begin() && *std::prev(place) == opened.back();
            };
            const auto found = std::ranges::find_if(candidates, [&](const Leaf* file) {
                return std::ranges::find(opened, file) == opened.end() && !follows(files, file) && !follows(byInode, file);
            });
            return *found;
        }
        void Open(Leaf& file) { ahead.NoteOpened(file, now); }
        // All that may be fetched now.
        Names Take()
        {
            Names names;
            while (const auto file = ahead.TakeNext()) {
                names.push_back(file->GetName().native());
            }
            return names;
        }

        // NOLINTBEGIN(misc-non-private-member-variables-in-classes,cppcoreguidelines-non-private-member-variables-in-classes)
        FileTree tree { "/tmp/test", "/tmp/test/cache" };
        FileReadAhead ahead;
        FileReadAhead::Time now = std::chrono::steady_clock::now();
        // NOLINTEND(misc-non-private-member-variables-in-classes,cppcoreguidelines-non-private-member-variables-in-classes)

    private:
        std::uint64_t _inode = 10;
    };
} // namespace

TEST_F(FileReadAheadTest, OnlyFilesReadInOrder)
{
    auto& directory = AddDirectory(tree.GetRoot(), "d");
    const auto files = AddFiles(directory, 60, 10);
    Open(*files.at(0));
    EXPECT_TRUE(Take().empty()) << "one file";
    Open(*files.at(0));
    const auto second = Unrelated(files, *files.at(0));
    Open(*files.at(second));
    const auto third = Unrelated(files, *files.at(second));
    Open(*files.at(third));
    EXPECT_TRUE(Take().empty()) << "in no order";
    Open(*files.at(third + 1));
    const auto first = Take();
    ASSERT_EQ(first.size(), FileReadAhead::FirstWindow);
    EXPECT_EQ(first.front(), files.at(third + 2)->GetName().native());
    Open(*files.at(third + 2));
    EXPECT_EQ(Take().size(), FileReadAhead::FirstWindow + 1) << "twice as many are ahead";

    now += FileReadAhead::Pause + std::chrono::seconds(1);
    Open(*files.at(third + 3));
    EXPECT_TRUE(Take().empty()) << "the run is over";
}

TEST_F(FileReadAheadTest, SkippedFilesDoNotCount)
{
    auto& directory = AddDirectory(tree.GetRoot(), "d");
    const auto files = AddFiles(directory, 30, 10);
    Open(*files.at(0));
    Open(*files.at(1));
    EXPECT_EQ(Take().size(), FileReadAhead::FirstWindow);
    Open(*files.at(9));
    EXPECT_EQ(Take().size(), 2 * FileReadAhead::FirstWindow) << "none of those before it";
}

TEST_F(FileReadAheadTest, OtherFilesEndIt)
{
    auto& directory = AddDirectory(tree.GetRoot(), "d");
    auto& other = AddDirectory(tree.GetRoot(), "e");
    const auto files = AddFiles(directory, 30, 10);
    const auto others = AddFiles(other, 30, 10);
    Open(*files.at(0));
    Open(*files.at(1));
    (void)Take();
    Open(*files.at(2));
    (void)Take();
    Open(*others.at(Unrelated(others, *files.at(2))));
    Open(*files.at(3));
    EXPECT_FALSE(Take().empty()) << "one of another application does not";
    const auto* last = files.at(3);
    for (int count = 0; count < 3; ++count) {
        const auto other = Unrelated(others, *last);
        Open(*others.at(other));
        last = others.at(other);
    }
    EXPECT_TRUE(Take().empty());
}

TEST_F(FileReadAheadTest, LargeAndEmptyFilesAreNotFetched)
{
    auto& directory = AddDirectory(tree.GetRoot(), "d");
    auto& first = AddFile(directory, "a", 10);
    auto& second = AddFile(directory, "b", 10);
    auto& large = AddFile(directory, "c", static_cast<std::uintmax_t>(Leaf::BlockSize) + 1);
    AddFile(directory, "d", 0);
    AddFile(directory, "e", static_cast<std::uintmax_t>(Leaf::BlockSize));
    Open(first);
    Open(second);
    EXPECT_EQ(Take(), (Names { "e" }));
    Open(large);
    EXPECT_TRUE(Take().empty()) << "the run goes on, nothing is fetched again";
}

TEST_F(FileReadAheadTest, ManyBytesStopIt)
{
    auto& directory = AddDirectory(tree.GetRoot(), "d");
    const auto files = AddFiles(directory, 200, static_cast<std::uintmax_t>(Leaf::BlockSize));
    Names taken;
    for (std::size_t index = 0; index < 10; ++index) {
        Open(*files.at(index));
        const auto next = Take();
        taken.insert(taken.end(), next.begin(), next.end());
    }
    EXPECT_EQ(taken.size(), 8 + (FileReadAhead::MaxBytes / static_cast<std::uintmax_t>(Leaf::BlockSize))) << "8 of them were opened";
}

// cat * passes over the directories, cp -r goes into them.
TEST_F(FileReadAheadTest, OtherDirectories)
{
    auto& top = AddDirectory(tree.GetRoot(), "top");
    auto& inner = AddDirectory(top, "b");
    auto& last = AddDirectory(top, "e");
    auto& first = AddFile(top, "a", 10);
    AddFiles(inner, 2, 10);
    auto& second = AddFile(top, "c", 10);
    AddFile(top, "d", 10);
    AddFiles(last, 1, 10);
    AddFile(AddDirectory(tree.GetRoot(), "z"), "outside", 10);
    Open(first);
    Open(second);
    EXPECT_EQ(Take(), (Names { "d" }));

    now += FileReadAhead::Pause + std::chrono::seconds(1);
    Open(first);
    Open(*inner.FindChild("b100"));
    EXPECT_EQ(Take(), (Names { "b101", "c", "d", "e100" })) << "not out of the directory with all of them";
}

// cp sorts the files of a directory by their inode numbers.
TEST_F(FileReadAheadTest, InTheOrderOfInodes)
{
    auto& directory = AddDirectory(tree.GetRoot(), "d");
    // The last name first: later ones mostly get higher addresses.
    std::vector<Leaf*> files;
    for (int index = 130; index > 100; --index) {
        files.push_back(&AddFile(directory, std::to_string(index), 10));
    }
    std::ranges::sort(files, [](const Leaf* left, const Leaf* right) { return InodeOf(*left) < InodeOf(*right); });
    const auto begin = std::ranges::adjacent_find(files, [](const Leaf* left, const Leaf* right) {
        return left->GetParent()->GetChildren().upper_bound(left->GetName().native())->second.get() != right;
    });
    if (std::distance(begin, files.end()) <= static_cast<std::ptrdiff_t>(FileReadAhead::FirstWindow) + 2) {
        GTEST_SKIP() << "the inodes are in the order of the names";
    }
    Open(**begin);
    Open(**std::next(begin));
    const auto next = Take();
    ASSERT_EQ(next.size(), FileReadAhead::FirstWindow);
    for (std::size_t index = 0; index < next.size(); ++index) {
        EXPECT_EQ(next.at(index), (*std::next(begin, static_cast<std::ptrdiff_t>(index) + 2))->GetName().native());
    }
}

TEST_F(FileReadAheadTest, WholeDirectoryReadInNoOrder)
{
    auto& directory = AddDirectory(tree.GetRoot(), "d");
    const auto files = AddFiles(directory, 200, 10);
    AddFile(directory, "large", static_cast<std::uintmax_t>(Leaf::BlockSize) + 1);
    const auto opened = OpenInNoOrder(files, 6);
    ASSERT_EQ(opened.size(), 6U) << "4 are not enough: 201 / 32 are needed";
    auto taken = Take();
    EXPECT_EQ(taken.size(), WholeDirectories::MaxOnTheWay) << "no more at the same time";
    EXPECT_TRUE(Take().empty());
    // Each one that arrives makes place for the next.
    for (std::size_t index = 0; index < taken.size(); ++index) {
        Arrive(directory, taken.at(index));
        const auto next = Take();
        EXPECT_LE(next.size(), 1U);
        taken.insert(taken.end(), next.begin(), next.end());
    }
    EXPECT_EQ(taken.size(), files.size() - opened.size()) << "not the large one";
    std::ranges::sort(taken);
    EXPECT_TRUE(std::ranges::adjacent_find(taken) == taken.end());
    for (const auto* file : opened) {
        EXPECT_FALSE(std::ranges::binary_search(taken, file->GetName().native()));
    }
}

// 4 MB at a time, the next ones when a file is opened that was not asked for.
TEST_F(FileReadAheadTest, LargeDirectoryReadInNoOrder)
{
    constexpr std::size_t Portion = WholeDirectories::MaxBytes / static_cast<std::uintmax_t>(Leaf::BlockSize);
    auto& directory = AddDirectory(tree.GetRoot(), "d");
    const auto files = AddFiles(directory, 120, static_cast<std::uintmax_t>(Leaf::BlockSize));
    auto opened = OpenInNoOrder(files, 4);
    auto first = Take();
    ASSERT_EQ(first.size(), Portion);
    const auto open = [&](std::size_t from) {
        const std::vector<Leaf*> rest(files.begin() + static_cast<std::ptrdiff_t>(from), files.end());
        opened.push_back(UnrelatedToAll(files, rest, opened));
        Open(*opened.back());
    };
    open(100);
    EXPECT_TRUE(Take().empty()) << "nothing has arrived";
    Arrive(directory, first.front());
    open(100);
    EXPECT_EQ(Take().size(), 1U) << "4 MB are on the way again";
    for (const auto& name : first) {
        Arrive(directory, name);
    }
    EXPECT_TRUE(Take().empty()) << "nobody needs them";
    open(100);
    EXPECT_EQ(Take().size(), Portion - 1);
}

// The files opened first may be the last ones in the order of the names.
TEST_F(FileReadAheadTest, NoFilesAfterTheKnownNames)
{
    auto& directory = AddDirectory(tree.GetRoot(), "d");
    directory.Directory().SetChildrenKnown(false);
    (void)directory.Directory().TakeNextPart();
    const auto late = AddFiles(directory, 60, 10);
    auto opened = OpenInNoOrder(late, 10);
    EXPECT_TRUE(Take().empty()) << "nothing is known for sure";
    // Not the next one by address either: that would be read in order.
    const auto openAnother = [&] {
        opened.push_back(UnrelatedToAll(late, late, opened));
        Open(*opened.back());
    };

    AddFile(directory, "a", 10);
    AddFile(directory, "b", 10);
    (void)directory.Directory().NotePart({ .after = "", .next = "b", .more = true, .all = true }, false);
    openAnother();
    EXPECT_EQ(Take(), (Names { "a", "b" }));
    directory.Directory().SetChildrenKnown(true);
    openAnother();
    EXPECT_FALSE(Take().empty());
}

TEST_F(FileReadAheadTest, FewFilesOfManyBringNoOthers)
{
    auto& directory = AddDirectory(tree.GetRoot(), "d");
    const auto files = AddFiles(directory, 800, 10);
    EXPECT_EQ(OpenInNoOrder(files, 24).size(), 24U);
    EXPECT_TRUE(Take().empty());
}

// The files that were on the way when a connection ended do not block it for good.
TEST_F(FileReadAheadTest, FilesThatNeverArrive)
{
    auto& directory = AddDirectory(tree.GetRoot(), "d");
    const auto files = AddFiles(directory, 60, static_cast<std::uintmax_t>(Leaf::BlockSize));
    OpenInNoOrder(files, 4);
    EXPECT_FALSE(Take().empty());
    now += FileReadAhead::Pause + std::chrono::seconds(1);
    OpenInNoOrder(files, 4);
    EXPECT_FALSE(Take().empty());
}

TEST_F(FileReadAheadTest, SlowReadsInNoOrder)
{
    auto& directory = AddDirectory(tree.GetRoot(), "d");
    const auto files = AddFiles(directory, 60, 10);
    for (std::size_t index = 0; index < 20; index += 2) {
        now += FileReadAhead::Pause + std::chrono::seconds(1);
        Open(*files.at(index));
        EXPECT_TRUE(Take().empty());
    }
}

TEST_F(FileReadAheadTest, WaitsForAnUnknownDirectory)
{
    auto& top = AddDirectory(tree.GetRoot(), "top");
    auto& unknown = AddDirectory(top, "c");
    auto& first = AddFile(top, "a", 10);
    auto& second = AddFile(AddDirectory(top, "b"), "b1", 10);
    AddFile(top, "d", 10);
    unknown.Directory().SetChildrenKnown(false);
    Open(first);
    Open(second);
    EXPECT_TRUE(Take().empty());
    AddFile(unknown, "c1", 10);
    EXPECT_EQ(Take(), (Names { "c1", "d" }));
}

namespace {
    // Through the jobs: open, fetch, close.
    class FileAheadJobsTest : public MetadataCacheTest {
    protected:
        Leaf& AddSmall(const std::string& name)
        {
            auto& file = AddKnown(name, std::filesystem::file_type::regular, Attributes(FileMode, 10, 1));
            file.NoteServerLookup();
            return file;
        }
        // Returns the requests for files to come.
        std::vector<std::unique_ptr<TaskQueue::FuseNetworkJob>> Open(Leaf& file)
        {
            fuse_file_info fileInfo {};
            fileInfo.flags = O_RDONLY;
            TaskQueue::RequestOpenJob job(session.NewRequest(), InodeOf(file), &fileInfo);
            EXPECT_TRUE(SendAs(lastRequest + 1, job));
            for (auto& cacheJob : job.TakeCacheJobs()) {
                scheduler.ScheduleCacheTreeJob(std::move(cacheJob));
            }
            scheduler.RunCacheTreeJobs(tree);
            return scheduler.TakeRequests();
        }
        // The answer to the read of the whole file.
        void ReceiveAhead(Leaf& file, RemoteFileId remoteFile, int error)
        {
            Protocol::MessageWriter message(CreateBuffers(2));
            message << tree.GetCache().AddFetch(file, static_cast<std::size_t>(Leaf::BlockSize), 0, 0) << remoteFile << error;
            if (error == 0) {
                auto data = CreateBuffers(1);
                data.front()->SetPayloadSize(10);
                message << std::move(data);
            }
            Receive(TaskQueue::ResponseReadFileInJob {}, message);
        }
        RemoteFileId AheadFile()
        {
            for (const auto& [remoteFile, file] : tree.GetClientSession().GetOpenFiles()) {
                if (FileSystem::IsAheadFile(remoteFile)) {
                    return remoteFile;
                }
            }
            return RemoteFileId::Invalid;
        }
    };
} // namespace

TEST_F(FileAheadJobsTest, NextFileIsFetchedAndClosed)
{
    ReceiveSession(Caller, DirectoryMode);
    auto& first = AddSmall("a");
    auto& second = AddSmall("b");
    auto& third = AddSmall("c");
    EXPECT_TRUE(Open(first).empty());
    auto requests = Open(second);
    ASSERT_EQ(requests.size(), 1U);
    ASSERT_TRUE(SendAs(lastRequest + 1, *requests.front()));
    const auto read = std::move(next);
    ASSERT_NE(read, nullptr);
    ASSERT_TRUE(SendAs(lastRequest + 1, *read));
    const auto remoteFile = AheadFile();
    ASSERT_NE(remoteFile, RemoteFileId::Invalid);
    EXPECT_TRUE(scheduler.TakeRequests().empty()) << "not closed before the data came";

    ReceiveAhead(third, remoteFile, 0);
    EXPECT_TRUE(HasBlock(third, 0));
    requests = scheduler.TakeRequests();
    ASSERT_EQ(requests.size(), 1U);
    EXPECT_TRUE(SendAs(lastRequest + 1, *requests.front())) << "the release";
    EXPECT_FALSE(SendAs(lastRequest + 1, *requests.front())) << "only once";
    EXPECT_TRUE(Open(third).empty());
}

TEST_F(FileAheadJobsTest, FileInTheCacheIsNotFetched)
{
    ReceiveSession(Caller, DirectoryMode);
    auto& first = AddSmall("a");
    auto& second = AddSmall("b");
    auto& third = AddSmall("c");
    ASSERT_TRUE(third.Blocks().SetInFlight(0));
    ReceivePackets(third, 0, 1);
    EXPECT_TRUE(Open(first).empty());
    const auto requests = Open(second);
    ASSERT_EQ(requests.size(), 1U);
    EXPECT_FALSE(SendAs(lastRequest + 1, *requests.front())) << "only looks for another file";
}

// Files that are in the cache already do not take the places of others.
TEST_F(FileAheadJobsTest, FilesInTheCacheMakePlace)
{
    ReceiveSession(Caller, DirectoryMode);
    std::vector<Leaf*> files;
    for (int index = 100; index < 100 + static_cast<int>(WholeDirectories::MaxOnTheWay) + 40; ++index) {
        files.push_back(&AddSmall(std::to_string(index)));
        ASSERT_TRUE(files.back()->Blocks().SetInFlight(0));
        ReceivePackets(*files.back(), 0, 1);
    }
    std::size_t skipped = 0;
    for (std::size_t count = 0; count < 20; ++count) {
        auto requests = Open(*files.at(files.size() - 1 - (3 * count)));
        while (!requests.empty()) {
            for (const auto& request : std::exchange(requests, {})) {
                ++skipped;
                EXPECT_FALSE(SendAs(lastRequest + 1, *request));
                for (auto& job : request->TakeCacheJobs()) {
                    scheduler.ScheduleCacheTreeJob(std::move(job));
                }
            }
            scheduler.RunCacheTreeJobs(tree);
            requests = scheduler.TakeRequests();
        }
    }
    EXPECT_GT(skipped, WholeDirectories::MaxOnTheWay);
}

TEST_F(FileAheadJobsTest, FileThatArrivesBringsTheNextOne)
{
    ReceiveSession(Caller, DirectoryMode);
    std::vector<Leaf*> files;
    for (int index = 100; index < 100 + static_cast<int>(WholeDirectories::MaxOnTheWay) + 40; ++index) {
        files.push_back(&AddSmall(std::to_string(index)));
    }
    std::vector<std::unique_ptr<TaskQueue::FuseNetworkJob>> requests;
    // Backwards, and not each one.
    for (std::size_t count = 0; count < files.size() / 3 && requests.size() < WholeDirectories::MaxOnTheWay; ++count) {
        requests = Open(*files.at(files.size() - 1 - (3 * count)));
    }
    ASSERT_EQ(requests.size(), WholeDirectories::MaxOnTheWay);
    ASSERT_TRUE(SendAs(lastRequest + 1, *requests.front()));
    ReceiveAhead(*files.front(), AheadFile(), 0);
    auto release = scheduler.TakeRequests();
    ASSERT_EQ(release.size(), 1U);
    ASSERT_TRUE(SendAs(lastRequest + 1, *release.front()));
    for (auto& job : release.front()->TakeCacheJobs()) {
        scheduler.ScheduleCacheTreeJob(std::move(job));
    }
    scheduler.RunCacheTreeJobs(tree);
    EXPECT_EQ(scheduler.TakeRequests().size(), 1U);
}

// The block does not stay InFlight: a read would wait for it forever.
TEST_F(FileAheadJobsTest, FailedFetchLeavesTheBlockFree)
{
    ReceiveSession(Caller, DirectoryMode);
    auto& first = AddSmall("a");
    auto& second = AddSmall("b");
    auto& third = AddSmall("c");
    Open(first);
    auto requests = Open(second);
    ASSERT_EQ(requests.size(), 1U);
    ASSERT_TRUE(SendAs(lastRequest + 1, *requests.front()));
    ReceiveAhead(third, AheadFile(), EACCES);
    EXPECT_EQ(scheduler.TakeRequests().size(), 1U) << "the release";
    EXPECT_EQ(third.Blocks().GetStatus(0), FileSystem::PieceStatus::NotFound);

    // The server refused an open of it meanwhile.
    ASSERT_TRUE(third.Blocks().SetInFlight(0));
    third.Client().NoteOpenRefused();
    EXPECT_FALSE(SendAs(lastRequest + 1, *requests.front()));
    for (auto& job : requests.front()->TakeCacheJobs()) {
        scheduler.ScheduleCacheTreeJob(std::move(job));
    }
    scheduler.RunCacheTreeJobs(tree);
    EXPECT_EQ(third.Blocks().GetStatus(0), FileSystem::PieceStatus::NotFound);
}

} // namespace FastTransport::Test

#endif // __linux__
