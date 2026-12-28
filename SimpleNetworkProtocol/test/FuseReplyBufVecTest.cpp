#include <gtest/gtest.h>

#ifdef __linux__

#include <cstddef>
#include <dlfcn.h>
#include <string>
#include <vector>

#include <fuse3/fuse_lowlevel.h>

#include "FileCache/FuseReplyBufVec.hpp"
#include "FileCache/PinnedFuseBufVec.hpp"

namespace {

using FastTransport::FileSystem::FileCache::AllocateFuseBufVec;
using FastTransport::FileSystem::FileCache::BuildReplyIov;
using FastTransport::FileSystem::FileCache::FuseBufVecPtr;
using FastTransport::FileSystem::FileCache::MaxReplyIovCount;
using FastTransport::FileSystem::FileCache::ReplyBufVec;

// Replies to this request are recorded instead of being sent to libfuse.
const auto FakeRequest = reinterpret_cast<fuse_req_t>(0x1); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)

struct RecordedReplies {
    int iovCalls = 0;
    int nullIovCalls = 0;
    int bufCalls = 0;
    std::string bytes;
} __attribute__((aligned(64)));
RecordedReplies recordedReplies; // NOLINT(cppcoreguidelines-avoid-non-const-global-variables, fuchsia-statically-constructed-objects)

template <class Function>
Function* RealFuseFunction(const char* name)
{
    return reinterpret_cast<Function*>(dlsym(RTLD_NEXT, name)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
}

FuseBufVecPtr MakeMemoryBufVec(std::vector<std::vector<std::byte>>& pieces)
{
    auto bufvec = AllocateFuseBufVec(pieces.size());
    bufvec->count = pieces.size();
    bufvec->idx = 0;
    bufvec->off = 0;
    for (size_t i = 0; i < pieces.size(); ++i) {
        bufvec->buf[i] = {}; // NOLINT(cppcoreguidelines-pro-bounds-constant-array-index, bugprone-invalid-enum-default-initialization)
        bufvec->buf[i].mem = pieces[i].data(); // NOLINT(cppcoreguidelines-pro-bounds-constant-array-index)
        bufvec->buf[i].size = pieces[i].size(); // NOLINT(cppcoreguidelines-pro-bounds-constant-array-index)
    }
    return bufvec;
}

} // namespace

// The test binary's own definitions take precedence over libfuse's for every
// call made from it: calls for FakeRequest are recorded, all others are passed
// on to libfuse unchanged.
extern "C" int fuse_reply_iov(fuse_req_t request, const struct iovec* iov, int count) // NOLINT(readability-identifier-naming)
{
    if (request == FakeRequest) {
        recordedReplies.iovCalls++;
        recordedReplies.nullIovCalls += iov == nullptr ? 1 : 0;
        return 0;
    }
    static auto* real = RealFuseFunction<int(fuse_req_t, const struct iovec*, int)>("fuse_reply_iov");
    return real(request, iov, count);
}

extern "C" int fuse_reply_buf(fuse_req_t request, const char* buf, size_t size) // NOLINT(readability-identifier-naming)
{
    if (request == FakeRequest) {
        recordedReplies.bufCalls++;
        recordedReplies.bytes.assign(buf, buf == nullptr ? 0 : size);
        return 0;
    }
    static auto* real = RealFuseFunction<int(fuse_req_t, const char*, size_t)>("fuse_reply_buf");
    return real(request, buf, size);
}

// Read replies built from many packet payloads used to go through
// fuse_reply_data(FUSE_BUF_NO_SPLICE), which bounces the whole reply through a fresh
// posix_memalign buffer. BuildReplyIov does without: the iovecs must point at the
// payloads themselves.
TEST(FuseReplyBufVecTest, IovPointsAtPieces)
{
    std::vector<std::vector<std::byte>> pieces { std::vector<std::byte>(1300), std::vector<std::byte>(1300), std::vector<std::byte>(17) };
    auto bufvec = MakeMemoryBufVec(pieces);

    const auto result = BuildReplyIov(bufvec.get());
    ASSERT_TRUE(result.has_value());
    const std::vector<iovec> iov = result.value_or(std::vector<iovec> {});
    ASSERT_EQ(iov.size(), pieces.size());
    for (size_t i = 0; i < pieces.size(); ++i) {
        EXPECT_EQ(iov[i].iov_base, pieces[i].data());
        EXPECT_EQ(iov[i].iov_len, pieces[i].size());
    }
}

TEST(FuseReplyBufVecTest, HonoursIdxAndOff)
{
    std::vector<std::vector<std::byte>> pieces { std::vector<std::byte>(10), std::vector<std::byte>(20), std::vector<std::byte>(30) };
    auto bufvec = MakeMemoryBufVec(pieces);
    bufvec->idx = 1;
    bufvec->off = 5;

    const auto result = BuildReplyIov(bufvec.get());
    ASSERT_TRUE(result.has_value());
    const std::vector<iovec> iov = result.value_or(std::vector<iovec> {});
    ASSERT_EQ(iov.size(), 2U);
    EXPECT_EQ(iov[0].iov_base, &pieces[1][5]);
    EXPECT_EQ(iov[0].iov_len, 15U);
    EXPECT_EQ(iov[1].iov_base, pieces[2].data());
    EXPECT_EQ(iov[1].iov_len, 30U);
}

TEST(FuseReplyBufVecTest, SkipsEmptyPieces)
{
    std::vector<std::vector<std::byte>> pieces { std::vector<std::byte>(10), std::vector<std::byte>(), std::vector<std::byte>(30) };
    auto bufvec = MakeMemoryBufVec(pieces);

    const auto result = BuildReplyIov(bufvec.get());
    ASSERT_TRUE(result.has_value());
    const std::vector<iovec> iov = result.value_or(std::vector<iovec> {});
    ASSERT_EQ(iov.size(), 2U);
    EXPECT_EQ(iov[1].iov_base, pieces[2].data());
}

TEST(FuseReplyBufVecTest, NullBufVecIsEmptyReply)
{
    const auto result = BuildReplyIov(nullptr);
    ASSERT_TRUE(result.has_value());
    const std::vector<iovec> iov = result.value_or(std::vector<iovec> {});
    EXPECT_TRUE(iov.empty());
}

TEST(FuseReplyBufVecTest, FdBufferFallsBack)
{
    std::vector<std::vector<std::byte>> pieces { std::vector<std::byte>(10), std::vector<std::byte>(10) };
    auto bufvec = MakeMemoryBufVec(pieces);
    bufvec->buf[1].mem = nullptr; // NOLINT(cppcoreguidelines-pro-bounds-constant-array-index)
    bufvec->buf[1].fd = 0; // NOLINT(cppcoreguidelines-pro-bounds-constant-array-index)
    bufvec->buf[1].flags = FUSE_BUF_IS_FD; // NOLINT(cppcoreguidelines-pro-bounds-constant-array-index)

    EXPECT_FALSE(BuildReplyIov(bufvec.get()).has_value());
}

TEST(FuseReplyBufVecTest, TooManyPiecesFallsBack)
{
    std::vector<std::vector<std::byte>> fits(MaxReplyIovCount, std::vector<std::byte>(1));
    auto fitsBufVec = MakeMemoryBufVec(fits);
    EXPECT_TRUE(BuildReplyIov(fitsBufVec.get()).has_value());

    std::vector<std::vector<std::byte>> tooMany(MaxReplyIovCount + 1, std::vector<std::byte>(1));
    auto tooManyBufVec = MakeMemoryBufVec(tooMany);
    EXPECT_FALSE(BuildReplyIov(tooManyBufVec.get()).has_value());
}

// The kernel pins the memory of each iovec separately, which took most of the time of a
// read. So it must get one, with all the pieces in their order.
TEST(FuseReplyBufVecTest, PiecesGoToTheKernelTogether)
{
    const auto piece = [](char value, std::size_t size) { return std::vector<std::byte>(size, static_cast<std::byte>(value)); };
    // The second reply is shorter: nothing of the first one may follow it.
    for (const std::size_t size : { std::size_t { 1300 }, std::size_t { 20 } }) {
        std::vector<std::vector<std::byte>> pieces { piece('x', 10), piece('a', size), piece('b', size), piece('c', 7) };
        auto bufvec = MakeMemoryBufVec(pieces);
        bufvec->idx = 1;
        bufvec->off = 5;
        recordedReplies = {};

        EXPECT_EQ(ReplyBufVec(FakeRequest, bufvec.get()), 0);

        EXPECT_EQ(recordedReplies.iovCalls, 0);
        EXPECT_EQ(recordedReplies.bufCalls, 1);
        EXPECT_EQ(recordedReplies.bytes, std::string(size - 5, 'a') + std::string(size, 'b') + std::string(7, 'c'));
    }
}

TEST(FuseReplyBufVecTest, OnePieceIsNotCopied)
{
    std::vector<std::vector<std::byte>> pieces { std::vector<std::byte>(1300) };
    auto bufvec = MakeMemoryBufVec(pieces);
    recordedReplies = {};

    EXPECT_EQ(ReplyBufVec(FakeRequest, bufvec.get()), 0);

    EXPECT_EQ(recordedReplies.iovCalls, 1);
    EXPECT_EQ(recordedReplies.bufCalls, 0);
}

// An empty reply (0 bytes, e.g. a read at EOF) has no iovecs: the vector's
// data() is nullptr, and fuse_reply_iov memcpy's from it, which is undefined
// even for 0 bytes. It must go through fuse_reply_buf instead.
TEST(FuseReplyBufVecTest, EmptyReplyDoesNotPassNullIov)
{
    std::vector<std::vector<std::byte>> pieces;
    auto bufvec = MakeMemoryBufVec(pieces);
    recordedReplies = {};

    EXPECT_EQ(ReplyBufVec(FakeRequest, bufvec.get()), 0);

    EXPECT_EQ(recordedReplies.nullIovCalls, 0);
    EXPECT_EQ(recordedReplies.iovCalls + recordedReplies.bufCalls, 1);
}

#endif
