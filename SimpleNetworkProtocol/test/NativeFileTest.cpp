#include <gtest/gtest.h>

#ifdef __linux__

#include <cstddef>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <string>
#include <unistd.h>
#include <vector>

#include "IPacket.hpp"
#include "NativeFile.hpp"
#include "Packet.hpp"

namespace {

using FastTransport::FileSystem::NativeFile;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::Packet;

// One packet per entry: payload of the given size filled with the given byte.
IPacket::List MakePackets(const std::vector<std::pair<size_t, char>>& payloads)
{
    IPacket::List packets;
    for (const auto& [size, value] : payloads) {
        auto packet = std::make_unique<Packet>(1500);
        std::vector<std::byte> payload(size, std::byte(value));
        packet->SetPayload(payload);
        packets.push_back(std::move(packet));
    }
    return packets;
}

std::string ReadAll(const std::filesystem::path& path)
{
    std::ifstream file(path, std::ios::binary);
    return { std::istreambuf_iterator<char>(file), std::istreambuf_iterator<char>() };
}

class NativeFileTest : public ::testing::Test {
protected:
    void SetUp() override
    {
        _path = std::filesystem::temp_directory_path() / ("native_file_test_" + std::to_string(::getpid()) + ".bin");
        std::filesystem::remove(_path);
    }
    void TearDown() override { std::filesystem::remove(_path); }

    [[nodiscard]] const std::filesystem::path& Path() const { return _path; }

private:
    std::filesystem::path _path;
};

} // namespace

// The last packet of a block is usually only partly used. Write used to give
// every iovec the first packet's payload size, writing the unused tail of the
// last packet past `size` into the cache file.
TEST_F(NativeFileTest, WriteStopsAtSize)
{
    NativeFile file(Path());
    file.Create();
    auto packets = MakePackets({ { 1400, 'a' }, { 1400, 'b' }, { 1400, 'c' } });

    EXPECT_TRUE(file.Write(packets, 3000, 0));

    EXPECT_EQ(std::filesystem::file_size(Path()), 3000U);
    EXPECT_TRUE(ReadAll(Path()) == std::string(1400, 'a') + std::string(1400, 'b') + std::string(200, 'c'));
}

// Packets do not all carry a full payload (e.g. a short read in the middle of
// merged ranges); each must contribute exactly its own payload.
TEST_F(NativeFileTest, WriteUsesEachPacketsPayloadSize)
{
    NativeFile file(Path());
    file.Create();
    auto packets = MakePackets({ { 1400, 'a' }, { 500, 'b' }, { 1400, 'c' } });

    EXPECT_TRUE(file.Write(packets, 3300, 0));

    EXPECT_TRUE(ReadAll(Path()) == std::string(1400, 'a') + std::string(500, 'b') + std::string(1400, 'c'));
}

// Asked for more bytes than the packets hold, Write used to walk past the end
// of the packet list (UB). It must refuse and write nothing.
TEST_F(NativeFileTest, WriteRefusesWhenPacketsHoldTooLittle)
{
    NativeFile file(Path());
    file.Create();
    auto packets = MakePackets({ { 1400, 'a' } });

    EXPECT_FALSE(file.Write(packets, 5000, 0));
    EXPECT_EQ(std::filesystem::file_size(Path()), 0U);
}

// A failed pwritev (here: read-only fd; in practice ENOSPC) was only checked
// by assert, and the block was marked OnDisk anyway.
TEST_F(NativeFileTest, WriteReportsFailure)
{
    std::ofstream(Path()) << "";
    NativeFile file(Path());
    file.Open(); // read-only
    auto packets = MakePackets({ { 1400, 'a' } });

    EXPECT_FALSE(file.Write(packets, 1400, 0));
}

// Open failures are runtime conditions (permissions, file deleted between
// lookup and open), reported via IsOpened(). Open used to assert, so a Debug
// server aborted on the first such open.
TEST_F(NativeFileTest, OpenMissingFileReportsNotOpened)
{
    NativeFile file(Path()); // does not exist
    file.Open();
    EXPECT_FALSE(file.IsOpened());
}

#endif
