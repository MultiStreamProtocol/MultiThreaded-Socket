#include <gtest/gtest.h>

#ifdef __linux__

#include <array>
#include <cerrno>
#include <cstddef>
#include <fcntl.h>
#include <fuse3/fuse_lowlevel.h>
#include <string>
#include <unistd.h>

#include "FileSystem/ReadFuseBuffer.hpp"
#include "HeaderTypes.hpp"
#include "IPacket.hpp"
#include "SharedData.hpp"
#include "TestPacketSize.hpp"

namespace {

using FastTransport::Protocol::IPacket;
using FastTransport::TaskQueue::ReadFuseBuffer;
using FastTransport::Test::MakeFreePackets;

constexpr std::size_t Offset = 64;

std::string Text(std::size_t size)
{
    std::string text(size, ' ');
    for (std::size_t i = 0; i < size; ++i) {
        text[i] = static_cast<char>('a' + (i % 23));
    }
    return text;
}

std::string Payloads(const IPacket::List& packets, std::size_t size)
{
    std::string text;
    for (const auto& packet : packets) {
        const auto payload = packet->GetPayload();
        text.append(reinterpret_cast<const char*>(payload.data()), payload.size()); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    }
    return text.substr(Offset, size);
}

class Pipe {
public:
    explicit Pipe(const std::string& content)
    {
        EXPECT_EQ(pipe2(_ends.data(), O_CLOEXEC), 0);
        constexpr int Capacity = 1024 * 1024;
        EXPECT_GE(fcntl(_ends[1], F_SETPIPE_SZ, Capacity), Capacity); // NOLINT(cppcoreguidelines-pro-type-vararg, hicpp-vararg)
        EXPECT_EQ(write(_ends[1], content.data(), content.size()), static_cast<ssize_t>(content.size()));
        close(_ends[1]);
    }
    Pipe(const Pipe&) = delete;
    Pipe(Pipe&&) = delete;
    Pipe& operator=(const Pipe&) = delete;
    Pipe& operator=(Pipe&&) = delete;
    ~Pipe() { close(_ends[0]); }

    [[nodiscard]] fuse_bufvec Buffer(std::size_t size) const
    {
        fuse_bufvec buffer = FUSE_BUFVEC_INIT(size);
        buffer.buf[0].flags = FUSE_BUF_IS_FD; // NOLINT(cppcoreguidelines-pro-bounds-constant-array-index)
        buffer.buf[0].fd = _ends[0]; // NOLINT(cppcoreguidelines-pro-bounds-constant-array-index)
        return buffer;
    }

private:
    std::array<int, 2> _ends {};
};

} // namespace

TEST(ReadFuseBufferTest, FromAPipeIntoThePackets)
{
    // The last one has more packets than one readv takes.
    for (const std::size_t size : { std::size_t { 1 }, FastTransport::Test::PayloadSize() - Offset, std::size_t { 4096 }, std::size_t { 700'000 } }) {
        const auto text = Text(size);
        const Pipe pipe(text);
        const auto packets = MakeFreePackets(((Offset + size) / FastTransport::Test::PayloadSize()) + 1);
        auto buffer = pipe.Buffer(size);
        EXPECT_EQ(ReadFuseBuffer(buffer, packets, Offset), static_cast<ssize_t>(size));
        EXPECT_TRUE(Payloads(packets, size) == text) << size;
    }
}

TEST(ReadFuseBufferTest, TellsWhatThereWas)
{
    const auto text = Text(3000);
    const Pipe pipe(text);
    const auto packets = MakeFreePackets(5);
    auto buffer = pipe.Buffer(5000);
    EXPECT_EQ(ReadFuseBuffer(buffer, packets, Offset), 3000);
    EXPECT_EQ(Payloads(packets, 3000), text);

    buffer.buf[0].fd = -1; // NOLINT(cppcoreguidelines-pro-bounds-constant-array-index)
    EXPECT_EQ(ReadFuseBuffer(buffer, packets, Offset), -EBADF);
}

// Small writes.
TEST(ReadFuseBufferTest, FromMemory)
{
    auto text = Text(2000);
    const auto packets = MakeFreePackets(3);
    fuse_bufvec buffer = FUSE_BUFVEC_INIT(text.size());
    buffer.buf[0].mem = text.data(); // NOLINT(cppcoreguidelines-pro-bounds-constant-array-index)
    buffer.off = 10;
    EXPECT_EQ(ReadFuseBuffer(buffer, packets, Offset), 1990);
    EXPECT_EQ(Payloads(packets, 1990), text.substr(10));
}

#endif // __linux__
