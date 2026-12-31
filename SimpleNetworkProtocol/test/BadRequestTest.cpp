#include <gtest/gtest.h>

#ifdef __linux__

#include <array>
#include <cerrno>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <fcntl.h>
#include <filesystem>
#include <functional>
#include <map>
#include <span>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>
#include <vector>

#include "CutMessage.hpp"
#include "FileHelpers.hpp"
#include "FileKind.hpp"
#include "FileSystem/ResponseCopyRangeJob.hpp"
#include "FileSystem/ResponseCreateJob.hpp"
#include "FileSystem/ResponseDiskJob.hpp"
#include "FileSystem/ResponseForgetMultiJob.hpp"
#include "FileSystem/ResponseFsyncJob.hpp"
#include "FileSystem/ResponseGetAttrJob.hpp"
#include "FileSystem/ResponseGetXattrJob.hpp"
#include "FileSystem/ResponseHelloJob.hpp"
#include "FileSystem/ResponseLinkJob.hpp"
#include "FileSystem/ResponseLookupJob.hpp"
#include "FileSystem/ResponseMknodJob.hpp"
#include "FileSystem/ResponseOpenDirJob.hpp"
#include "FileSystem/ResponseOpenJob.hpp"
#include "FileSystem/ResponseReadDirJob.hpp"
#include "FileSystem/ResponseReadDirPlusJob.hpp"
#include "FileSystem/ResponseReadFileJob.hpp"
#include "FileSystem/ResponseReadlinkJob.hpp"
#include "FileSystem/ResponseReclaimLeavesJob.hpp"
#include "FileSystem/ResponseReleaseDirJob.hpp"
#include "FileSystem/ResponseReleaseJob.hpp"
#include "FileSystem/ResponseRenameJob.hpp"
#include "FileSystem/ResponseSetAttrJob.hpp"
#include "FileSystem/ResponseSetTimesJob.hpp"
#include "FileSystem/ResponseSetXattrJob.hpp"
#include "FileSystem/ResponseUnlinkJob.hpp"
#include "FileSystem/ResponseWriteJob.hpp"
#include "FileTree.hpp"
#include "IPacket.hpp"
#include "Inode.hpp"
#include "InodeOf.hpp"
#include "Leaf.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "RemoteFileHandle.hpp"
#include "RequestProgress.hpp"
#include "ServerJobHelpers.hpp"
#include "SetAttrFlags.hpp"

// Requests that end too early. A field that is missing reads as zero, so a job
// that does not notice would truncate a file or write to the wrong place.

namespace {

using namespace FastTransport::TaskQueue; // NOLINT(google-build-using-namespace): all the jobs

using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::Leaf;
using FastTransport::FileSystem::RemoteFileId;
using FastTransport::FileSystem::RootInode;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::Test::ClientFile;
using FastTransport::Test::CutMessage;
using FastTransport::Test::InodeOf;
using FastTransport::Test::MakeFreePackets;
using FastTransport::Test::ReadWhole;
using FastTransport::Test::Repeat;
using FastTransport::Test::RunOpen;
using FastTransport::Test::RunWrite;
using FastTransport::Test::TempDir;
using Packets = FastTransport::Protocol::IPacket::List;

constexpr std::uint64_t Waiting = 7; // the ID of a request somebody waits for
constexpr std::uint64_t NotWaiting = 0;
constexpr std::uint64_t ClientInode = 77;
constexpr std::uint64_t OldFile = 1000; // IDs of the last run of the server

constexpr RemoteFileId ClientFileId(std::uint64_t number)
{
    return static_cast<RemoteFileId>(FastTransport::FileSystem::ClientFileIdBit | number); // NOLINT(clang-analyzer-optin.core.EnumCastOutOfRange)
}
constexpr RemoteFileId OtherFile = ClientFileId(6);
constexpr RemoteFileId Directory = ClientFileId(7);
constexpr RemoteFileId NewFile = ClientFileId(8);
constexpr RemoteFileId SecondNewFile = ClientFileId(9);

// Returns where each field ends in the message.
template <class... Fields>
std::vector<std::size_t> WriteFields(MessageWriter& writer, const Fields&... fields)
{
    std::vector<std::size_t> ends;
    ((writer << fields, ends.push_back(MessageWriter::HeaderSize + writer.GetWrittenSize())), ...);
    return ends;
}

// The message without its last bytes.
template <class... Fields>
Packets MakeCutMessage(std::size_t missing, const Fields&... fields)
{
    MessageWriter writer(MakeFreePackets(1));
    const auto ends = WriteFields(writer, fields...);
    return CutMessage(writer.GetWritedPackets(), ends.back() - missing);
}

using ReadError = std::function<int(MessageReader&)>;

// The error in an answer, after its type, `words` of 8 bytes and `names`.
ReadError ErrorAfter(int words, int names)
{
    return [words, names](MessageReader& reader) {
        MessageType type {};
        std::uint64_t word = 0;
        std::string name;
        int error = -1;
        reader >> type;
        for (int i = 0; i < words; ++i) {
            reader >> word;
        }
        for (int i = 0; i < names; ++i) {
            reader >> name;
        }
        reader >> error;
        return error;
    };
}

int ErrorOfRename(MessageReader& reader)
{
    MessageType type {};
    std::uint64_t word = 0;
    std::string name;
    std::uint32_t flags = 0;
    int error = -1;
    reader >> type >> word >> name >> name >> flags >> error;
    return error;
}

// The answer to a readdir has no place for an error.
int ErrorOfListing(MessageReader& reader)
{
    MessageType type {};
    std::uint64_t requestId = 0;
    int error = -1;
    reader >> type >> requestId >> error;
    EXPECT_EQ(type, MessageType::ResponseGetAttr);
    EXPECT_EQ(requestId, Waiting);
    return error;
}

struct stat StatOf(const std::filesystem::path& path)
{
    struct stat status {};
    EXPECT_EQ(lstat(path.c_str(), &status), 0) << path;
    return status;
}

class BadRequestTest : public testing::Test {
protected:
    void SetUp() override
    {
        std::filesystem::create_directories(root / "dir");
        (void)dir.WriteFile("export/file", "data");
        (void)dir.WriteFile("export/other", "more");
        file = &tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, 4);
        other = &tree.GetRoot().AddChild("other", std::filesystem::file_type::regular, 4);
        directory = &tree.GetRoot().AddChild("dir", std::filesystem::file_type::directory, 0);
        EXPECT_TRUE(RunOpen(tree, *file, O_RDWR, ClientFile).empty());
        EXPECT_TRUE(RunOpen(tree, *other, O_RDWR, OtherFile).empty());
        EXPECT_TRUE(RunOpen(tree, *directory, O_RDONLY, Directory).empty());
        directory->Server().NoteListing(1);
        before = ReadFiles();
    }

    // By path: the mode, the time and the content.
    [[nodiscard]] std::map<std::string, std::string> ReadFiles() const
    {
        std::map<std::string, std::string> files;
        for (const auto& entry : std::filesystem::recursive_directory_iterator(root)) {
            const auto status = StatOf(entry.path());
            files[entry.path().native()] = std::to_string(status.st_mode) + ' ' + std::to_string(status.st_mtim.tv_sec) + '.' + std::to_string(status.st_mtim.tv_nsec)
                + ' ' + (entry.is_regular_file() ? ReadWhole(entry.path()) : std::string());
        }
        return files;
    }

    void ExpectUnchanged()
    {
        EXPECT_EQ(ReadFiles(), before);
        EXPECT_EQ(tree.GetRoot().GetChildren().size(), 3U);
        for (const Leaf* leaf : { file, other, directory }) {
            EXPECT_EQ(leaf->GetNlookup(), 1U) << leaf->GetFullPath();
        }
        EXPECT_TRUE(directory->Server().IsListed());
        auto& registry = tree.GetServerFiles().GetRemoteFileHandleRegistry();
        for (const RemoteFileId handle : { ClientFile, OtherFile, Directory }) {
            EXPECT_NE(registry.Acquire(handle), nullptr) << handle;
        }
    }

    // Runs it as the scheduler does. Returns the answer.
    template <class Job>
    Packets Run(Packets&& message, Repeat repeat, bool refuse = false) // NOLINT(fuchsia-default-arguments-declarations)
    {
        Job job;
        job.InitReader(MessageReader(std::move(message)));
        job.SetProgress(progress, repeat);
        if (refuse) {
            MessageType type {};
            job.GetReader() >> type;
        }
        if constexpr (std::derived_from<Job, ResponseDiskJob>) {
            job.ReadRequest();
        } else if (refuse) {
            // As after an exception in the middle.
            std::uint64_t field = 0;
            job.GetReader() >> field;
        }
        if (refuse) {
            job.Refuse();
        }
        MessageWriter writer(MakeFreePackets(4));
        job.ExecuteResponse({}, writer, tree);
        EXPECT_TRUE(job.GetReader().IsBad());
        if (job.ChangesFiles()) {
            EXPECT_EQ(job.GetResult(), EIO) << "what a repeated request gets";
        }
        return writer.GetWritedPackets();
    }

    // Cuts the request before and inside of each field. The first one is its ID:
    // without it nobody can tell whom the answer is for.
    template <class Job, class... Fields>
    void ExpectRefused(const ReadError& readError, const Fields&... fields)
    {
        MessageWriter measured(MakeFreePackets(1));
        const auto ends = WriteFields(measured, fields...);
        std::vector<std::size_t> cuts;
        std::size_t begin = MessageWriter::HeaderSize;
        for (const std::size_t end : ends) {
            cuts.push_back(begin);
            cuts.push_back(end - 1);
            begin = end;
        }
        for (const std::size_t cut : cuts) {
            SCOPED_TRACE("cut at " + std::to_string(cut));
            for (const Repeat repeat : { Repeat::No, Repeat::Done }) {
                MessageReader answer(Run<Job>(MakeCutMessage(ends.back() - cut, fields...), repeat));
                if (cut >= ends.front()) {
                    EXPECT_EQ(readError(answer), EIO);
                }
                ExpectUnchanged();
            }
        }
        // It is whole, but the job threw.
        for (const Repeat repeat : { Repeat::No, Repeat::Done }) {
            MessageReader answer(Run<Job>(MakeCutMessage(0, MessageType::None, fields...), repeat, true));
            EXPECT_EQ(readError(answer), EIO);
            ExpectUnchanged();
        }
    }

    // NOLINTBEGIN(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
    TempDir dir;
    std::filesystem::path root = dir.Path() / "export";
    FileTree tree { std::filesystem::path(root), dir.Path() / "cache" };
    RequestProgress progress { dir.Path() / "cache" / "progress" };
    Leaf* file = nullptr;
    Leaf* other = nullptr;
    Leaf* directory = nullptr;
    std::map<std::string, std::string> before;
    // NOLINTEND(misc-non-private-member-variables-in-classes, cppcoreguidelines-non-private-member-variables-in-classes)
};

} // namespace

TEST_F(BadRequestTest, Lookup)
{
    ExpectRefused<ResponseLookupJob>(ErrorAfter(2, 1), Waiting, RootInode, std::string("file"));
}

// The server took as much memory as the message said.
TEST_F(BadRequestTest, HugeName)
{
    MessageWriter request(MakeFreePackets(1));
    request << Waiting << RootInode << (std::uint64_t { 1 } << 63U);
    MessageReader answer(Run<ResponseLookupJob>(request.GetWritedPackets(), Repeat::No));
    EXPECT_EQ(ErrorAfter(2, 1)(answer), EIO);
    ExpectUnchanged();
}

TEST_F(BadRequestTest, Create)
{
    constexpr std::int32_t Flags = O_RDWR | O_CREAT | O_TRUNC; // NOLINT(bugprone-signed-bitwise)
    constexpr mode_t Mode = S_IFREG | 0640; // NOLINT(bugprone-signed-bitwise)
    ExpectRefused<ResponseCreateJob>(ErrorAfter(2, 1), Waiting, RootInode, std::string("file"), Flags, Mode, getuid(), getgid(), std::uint64_t { 0 }, RemoteFileId::Invalid, timespec {});
}

// The application was told that the file is there: what it does next fails.
TEST_F(BadRequestTest, CreateWithoutWaiting)
{
    constexpr std::int32_t Flags = O_RDWR | O_CREAT; // NOLINT(bugprone-signed-bitwise)
    constexpr mode_t Mode = S_IFREG | 0640; // NOLINT(bugprone-signed-bitwise)
    MessageReader answer(Run<ResponseCreateJob>(MakeCutMessage(1, NotWaiting, RootInode, std::string("new"), Flags, Mode, getuid(), getgid(), ClientInode, NewFile, timespec {}), Repeat::No));
    EXPECT_EQ(ErrorAfter(2, 1)(answer), EIO);
    ExpectUnchanged();
    EXPECT_EQ(RunWrite(tree, NewFile), EIO);
}

TEST_F(BadRequestTest, Mknod)
{
    constexpr mode_t Mode = S_IFLNK | 0777; // NOLINT(bugprone-signed-bitwise)
    ExpectRefused<ResponseMknodJob>(ErrorAfter(2, 1), Waiting, RootInode, std::string("new"), Mode, dev_t { 0 }, getuid(), getgid(), std::uint64_t { 0 }, timespec {}, std::string("target"));
}

TEST_F(BadRequestTest, Link)
{
    ExpectRefused<ResponseLinkJob>(ErrorAfter(2, 1), Waiting, InodeOf(*file), RootInode, std::string("new"));
}

TEST_F(BadRequestTest, Unlink)
{
    ExpectRefused<ResponseUnlinkJob>(ErrorAfter(1, 1), Waiting, RootInode, std::string("file"), std::uint8_t { 0 });
}

TEST_F(BadRequestTest, Rename)
{
    ExpectRefused<ResponseRenameJob>(ErrorOfRename, Waiting, RootInode, std::string("file"), RootInode, std::string("new"), std::uint32_t { 0 });
}

TEST_F(BadRequestTest, GetAttr)
{
    ExpectRefused<ResponseGetAttrJob>(ErrorAfter(1, 0), Waiting, InodeOf(*file), RemoteFileId::Invalid);
}

// With a size of zero in place of the missing one the file would be empty.
TEST_F(BadRequestTest, SetAttr)
{
    constexpr int ToSet = SetAttr::Mode | SetAttr::Size | SetAttr::Mtime; // NOLINT(bugprone-signed-bitwise)
    ExpectRefused<ResponseSetAttrJob>(ErrorAfter(1, 0), Waiting, InodeOf(*file), RemoteFileId::Invalid, ToSet, mode_t { 0600 }, getuid(), getgid(), off_t { 2 }, timespec {}, timespec {});
}

TEST_F(BadRequestTest, Xattr)
{
    ExpectRefused<ResponseGetXattrJob>(ErrorAfter(1, 0), Waiting, InodeOf(*file), std::string("user.a"), std::uint64_t { 0 }, std::uint8_t { 0 });
    ExpectRefused<ResponseSetXattrJob>(ErrorAfter(1, 0), Waiting, InodeOf(*file), std::string("user.a"), std::uint8_t { 1 }, 0, std::string("value"));
}

TEST_F(BadRequestTest, Readlink)
{
    ExpectRefused<ResponseReadlinkJob>(ErrorAfter(1, 0), Waiting, InodeOf(*file));
}

TEST_F(BadRequestTest, Open)
{
    ExpectRefused<ResponseOpenJob>(ErrorAfter(1, 0), Waiting, InodeOf(*file), std::int32_t { O_RDWR }, NewFile);
    EXPECT_EQ(tree.GetServerFiles().GetRemoteFileHandleRegistry().Acquire(NewFile), nullptr);
    ExpectRefused<ResponseOpenDirJob>(ErrorAfter(1, 0), Waiting, InodeOf(*directory), NewFile);
    EXPECT_EQ(tree.GetServerFiles().GetRemoteFileHandleRegistry().Acquire(NewFile), nullptr);
}

TEST_F(BadRequestTest, Release)
{
    ExpectRefused<ResponseReleaseJob>(ErrorAfter(1, 0), Waiting, InodeOf(*file), ClientFile);
    ExpectRefused<ResponseReleaseDirJob>(ErrorAfter(1, 0), Waiting, InodeOf(*directory), Directory);
}

// An empty listing would tell the client that the directory is empty.
TEST_F(BadRequestTest, ReadDir)
{
    ExpectRefused<ResponseReadDirJob>(ErrorOfListing, Waiting, InodeOf(*directory), std::size_t { 4096 }, off_t { 0 }, Directory);
    ExpectRefused<ResponseReadDirPlusJob>(ErrorOfListing, Waiting, InodeOf(*directory), std::size_t { 4096 }, off_t { 0 }, Directory);
}

TEST_F(BadRequestTest, Write)
{
    ExpectRefused<ResponseWriteJob>(ErrorAfter(1, 0), Waiting, ClientFile, off_t { 0 }, timespec {}, std::uint8_t { 0 }, std::string("written"));
}

TEST_F(BadRequestTest, Read)
{
    ExpectRefused<ResponseReadFileJob>(ErrorAfter(2, 0), Waiting, std::size_t { 4 }, off_t { 0 }, off_t { 0 }, ClientFile);
}

TEST_F(BadRequestTest, Fsync)
{
    const std::array<std::uint64_t, 2> needed { 1, 2 };
    ExpectRefused<ResponseFsyncJob>(ErrorAfter(1, 0), Waiting, ClientFile, false, std::span<const std::uint64_t>(needed));
}

TEST_F(BadRequestTest, CopyRange)
{
    ExpectRefused<ResponseCopyRangeJob>(ErrorAfter(1, 0), Waiting, OtherFile, off_t { 0 }, ClientFile, off_t { 0 }, std::uint64_t { 4 }, timespec {});
}

TEST_F(BadRequestTest, ForgetMulti)
{
    const std::array<FileTree::ServerForget, 2> forgets { { { .serverInode = InodeOf(*file), .nlookup = 1 }, { .serverInode = InodeOf(*other), .nlookup = 1 } } };
    EXPECT_TRUE(Run<ResponseForgetMultiJob>(MakeCutMessage(1, NotWaiting, std::span<const FileTree::ServerForget>(forgets)), Repeat::No).empty());
    ExpectUnchanged();
}

TEST_F(BadRequestTest, Hello)
{
    EXPECT_TRUE(Run<ResponseHelloJob>(MakeCutMessage(1, ClientInode, std::uint8_t { 0 }), Repeat::No).empty());
    EXPECT_FALSE(progress.Knows(ClientInode));
    ExpectUnchanged();
}

// Of a list the complete entries count.
TEST_F(BadRequestTest, SetTimes)
{
    constexpr timespec Time { .tv_sec = 1000, .tv_nsec = 0 };
    const auto otherTime = StatOf(root / "other").st_mtim.tv_sec;
    EXPECT_TRUE(Run<ResponseSetTimesJob>(MakeCutMessage(1, std::size_t { 2 },
                                             InodeOf(*file), true, Time, true, Time,
                                             InodeOf(*other), true, Time, true, Time),
        Repeat::No)
            .empty());
    EXPECT_EQ(StatOf(root / "file").st_mtim.tv_sec, Time.tv_sec);
    EXPECT_EQ(StatOf(root / "other").st_mtim.tv_sec, otherTime);

    before = ReadFiles();
    EXPECT_TRUE(Run<ResponseSetTimesJob>(MakeCutMessage(1, std::size_t { 2 }), Repeat::Done).empty());
    ExpectUnchanged();
}

TEST_F(BadRequestTest, ReclaimLeaves)
{
    EXPECT_TRUE(Run<ResponseReclaimLeavesJob>(MakeCutMessage(1, std::uint32_t { 2 },
                                                  OldFile, RootInode, std::uint64_t { 1 }, FileKind::Regular, std::string("first"),
                                                  OldFile + 1, RootInode, std::uint64_t { 1 }, FileKind::Regular, std::string("second")),
        Repeat::No)
            .empty());
    EXPECT_EQ(tree.FindLeafByServerInode(OldFile + 1), nullptr);
    const auto leaf = tree.FindLeafByServerInode(OldFile);
    ASSERT_NE(leaf, nullptr);
    EXPECT_EQ(leaf->GetFullPath(), root / "first");
    leaf->ReleaseRef();
}

TEST_F(BadRequestTest, ReclaimFiles)
{
    EXPECT_TRUE(Run<ResponseReclaimFilesJob>(MakeCutMessage(1, std::uint32_t { 2 },
                                                 NewFile, InodeOf(*file), O_RDWR, std::uint8_t { 0 },
                                                 SecondNewFile, InodeOf(*other), O_RDWR, std::uint8_t { 0 }),
        Repeat::No)
            .empty());
    auto& registry = tree.GetServerFiles().GetRemoteFileHandleRegistry();
    EXPECT_NE(registry.Acquire(NewFile), nullptr);
    EXPECT_EQ(registry.Acquire(SecondNewFile), nullptr);
    EXPECT_EQ(file->GetNlookup(), 2U);
    EXPECT_EQ(other->GetNlookup(), 1U);
}

TEST_F(BadRequestTest, ReclaimRename)
{
    // Not on the disk, as if it had been renamed. The missing flags could have
    // said that the two were exchanged.
    const auto& leaf = tree.GetRoot().AddChild("renamed", std::filesystem::file_type::regular, 0);
    EXPECT_TRUE(Run<ResponseReclaimRenameJob>(MakeCutMessage(1, Waiting, RootInode, std::string("renamed"), RootInode, std::string("other"), std::uint32_t { 0 }), Repeat::No).empty());
    EXPECT_EQ(tree.GetRoot().FindChild("renamed").get(), &leaf);
    EXPECT_EQ(tree.GetRoot().FindChild("other").get(), other);
}

#endif // __linux__
