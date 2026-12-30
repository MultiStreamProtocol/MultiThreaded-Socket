#include <gtest/gtest.h>

#ifdef __linux__

#include <cerrno>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <fuse3/fuse_lowlevel.h>
#include <string>
#include <sys/xattr.h>
#include <utility>

#include "FileSystem/ResponseGetXattrJob.hpp"
#include "FileSystem/ResponseSetXattrJob.hpp"
#include "FileSystem/ServerXattr.hpp"
#include "FileTree.hpp"
#include "HeaderTypes.hpp"
#include "Inode.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "NativeFile.hpp"
#include "RequestProgress.hpp"
#include "ServerJobHelpers.hpp"

using FastTransport::FileSystem::FileTree;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::Test::MakeFreePackets;
using FastTransport::Test::Repeat;
using FastTransport::Test::RunJob;
using FastTransport::Test::TempDir;

namespace {

int RunSetXattr(FileTree& tree, FastTransport::TaskQueue::RequestProgress& progress, Repeat repeat, const std::string& name, int flags)
{
    MessageWriter request(MakeFreePackets(4));
    request << static_cast<fuse_req_t>(nullptr) << static_cast<fuse_ino_t>(FUSE_ROOT_ID) << static_cast<fuse_ino_t>(FastTransport::FileSystem::RootInode) << name << std::uint8_t { 1 } << flags << std::string("value");
    FastTransport::TaskQueue::ResponseSetXattrJob job;
    job.InitReader(MessageReader(request.GetWritedPackets()));
    job.SetProgress(progress, repeat);
    MessageWriter writer(MakeFreePackets(4));
    job.ExecuteResponse({}, writer, tree);
    MessageReader reader(writer.GetWritedPackets());
    MessageType type {};
    fuse_req_t ignored = nullptr;
    fuse_ino_t inode = 0;
    int error = -1;
    reader >> type >> ignored >> inode >> error;
    EXPECT_EQ(type, MessageType::ResponseSetXattr);
    return error;
}

std::pair<int, std::string> RunGetXattr(FileTree& tree, const std::string& name)
{
    MessageWriter request(MakeFreePackets(4));
    request << static_cast<fuse_req_t>(nullptr) << static_cast<fuse_ino_t>(FastTransport::FileSystem::RootInode) << name << std::uint64_t { 100 } << std::uint8_t { 0 };
    MessageReader reader(RunJob<FastTransport::TaskQueue::ResponseGetXattrJob>(tree, request));
    MessageType type {};
    fuse_req_t ignored = nullptr;
    int error = -1;
    std::string value;
    reader >> type >> ignored >> error;
    if (error == 0) {
        std::uint8_t sizeOnly = 1;
        reader >> sizeOnly >> value;
        EXPECT_EQ(sizeOnly, 0);
    }
    return { error, value };
}

} // namespace

// The client asks for no others, but the server must not rely on that.
TEST(ServerXattrTest, OnlyServedNames)
{
    const TempDir dir;
    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    FastTransport::TaskQueue::RequestProgress progress(dir.Path() / "progress");
    EXPECT_EQ(RunSetXattr(tree, progress, Repeat::No, "security.capability", 0), EOPNOTSUPP);
    EXPECT_EQ(RunSetXattr(tree, progress, Repeat::No, "system.posix_acl_access", 0), EOPNOTSUPP);
    EXPECT_EQ(RunGetXattr(tree, "security.selinux").first, EOPNOTSUPP);
    EXPECT_EQ(RunSetXattr(tree, progress, Repeat::No, "user.a", 0), 0);
    EXPECT_EQ(RunGetXattr(tree, "user.a"), std::make_pair(0, std::string("value")));
    EXPECT_EQ(RunGetXattr(tree, ""), std::make_pair(0, std::string("user.a\0", 7)));
}

// The kernel may be too old to be asked by the name in an open directory.
TEST(ServerXattrTest, EntriesOfAnOpenDirectory)
{
    using FastTransport::TaskQueue::HasNoXattrs;
    const TempDir dir;
    std::ofstream(dir.Path() / "with").close();
    std::ofstream(dir.Path() / "without").close();
    std::filesystem::create_symlink("with", dir.Path() / "link");
    ASSERT_EQ(setxattr((dir.Path() / "with").c_str(), "user.a", "value", 5, 0), 0);
    FastTransport::FileSystem::NativeFile directory(dir.Path());
    directory.Open();
    ASSERT_TRUE(directory.IsOpened());
    const int handle = directory.GetHandle();
    EXPECT_FALSE(HasNoXattrs(handle, "with"));
    EXPECT_TRUE(HasNoXattrs(handle, "without"));
    EXPECT_TRUE(HasNoXattrs(handle, "link")) << "not those of its target";
    EXPECT_FALSE(HasNoXattrs(handle, "gone")) << "not certain";
}

TEST(ServerXattrTest, RepeatedRequest)
{
    const TempDir dir;
    FileTree tree(std::filesystem::path(dir.Path()), dir.Path() / "cache");
    FastTransport::TaskQueue::RequestProgress progress(dir.Path() / "progress");
    EXPECT_EQ(RunSetXattr(tree, progress, Repeat::No, "user.a", XATTR_CREATE), 0);
    EXPECT_EQ(RunSetXattr(tree, progress, Repeat::No, "user.a", XATTR_CREATE), EEXIST);
    EXPECT_EQ(RunSetXattr(tree, progress, Repeat::Maybe, "user.a", XATTR_CREATE), 0);
    EXPECT_EQ(RunSetXattr(tree, progress, Repeat::Done, "user.b", 0), 0);
    EXPECT_EQ(RunGetXattr(tree, "user.b").first, ENODATA) << "it is not done again";
}

#endif // __linux__
