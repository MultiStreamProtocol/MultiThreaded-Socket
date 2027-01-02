#include <gtest/gtest.h>

#ifdef __linux__

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <initializer_list>
#include <stdexcept>
#include <string>
#include <sys/types.h>
#include <vector>

#include "CacheIndex.hpp"
#include "ClientSettings.hpp"
#include "FileTree.hpp"
#include "Leaf.hpp"
#include "MessageTypeReadJob.hpp"
#include "PacketPools.hpp"
#include "PayloadSize.hpp"
#include "ReadAhead.hpp"
#include "RequestLog.hpp"
#include "TestPacketSize.hpp"
#include "UDPQueue.hpp"

namespace {

using namespace std::chrono_literals;
using FastTransport::Protocol::Compression;
using FastTransport::TaskQueue::ClientSettings;

ClientSettings Parse(std::initializer_list<const char*> options)
{
    std::vector<const char*> args { "127.0.0.1", "1234", "/mnt/x", "/tmp/cache" };
    args.insert(args.end(), options);
    return ClientSettings::Parse(args);
}

} // namespace

TEST(ClientSettingsTest, Defaults)
{
    const auto settings = Parse({});
    EXPECT_EQ(settings.bindAddress, "127.0.0.1");
    EXPECT_EQ(settings.bindPort, 1234);
    EXPECT_EQ(settings.mountPoint, "/mnt/x");
    EXPECT_EQ(settings.cacheDir, "/tmp/cache");
    EXPECT_EQ(settings.fuseOptions, "");
    EXPECT_EQ(settings.cacheLifetime, 30min);
    EXPECT_EQ(settings.cacheSize, 10ULL << 30U);
    EXPECT_EQ(settings.cacheMemory, 512ULL << 20U);
    EXPECT_EQ(settings.maxUnsynced, 256ULL << 20U);
    EXPECT_EQ(settings.payloadSize, 1300U);
    EXPECT_EQ(settings.networkMemory, 320ULL << 20U);
    EXPECT_EQ(settings.serverTimeout, 30s);
    EXPECT_EQ(settings.logInterval, 0s);
    EXPECT_EQ(settings.keyFile, "");
    EXPECT_EQ(settings.compression, Compression::Auto);
}

TEST(ClientSettingsTest, KeyFile)
{
    EXPECT_EQ(Parse({ "--key-file=/etc/snp.keys" }).keyFile, "/etc/snp.keys");
    EXPECT_THROW(Parse({ "--key-file=" }), std::invalid_argument) << "it must not start without encryption then";
    EXPECT_THROW(Parse({ "--key-file" }), std::invalid_argument);
}

TEST(ClientSettingsTest, WhenToCompress)
{
    EXPECT_EQ(Parse({ "--compression=never" }).compression, Compression::Never);
    EXPECT_EQ(Parse({ "--compression=auto" }).compression, Compression::Auto);
    EXPECT_EQ(Parse({ "--compression=always" }).compression, Compression::Always);
    EXPECT_THROW(Parse({ "--compression=" }), std::invalid_argument);
    EXPECT_THROW(Parse({ "--compression=yes" }), std::invalid_argument);
}

TEST(ClientSettingsTest, OptionsMayStandAnywhere)
{
    const std::vector<const char*> args { "--cache-size=500M", "127.0.0.1", "1234", "--cache-lifetime=2h", "/mnt/x", "/tmp/cache", "fsname=snp" };
    const auto settings = ClientSettings::Parse(args);
    EXPECT_EQ(settings.mountPoint, "/mnt/x");
    EXPECT_EQ(settings.fuseOptions, "fsname=snp");
    EXPECT_EQ(settings.cacheLifetime, 2h);
    EXPECT_EQ(settings.cacheSize, 500ULL << 20U);
}

TEST(ClientSettingsTest, RelativeCacheDirBecomesAbsolute)
{
    const std::vector<const char*> args { "127.0.0.1", "1234", "/mnt/x", "./cache" };
    EXPECT_EQ(ClientSettings::Parse(args).cacheDir, (std::filesystem::current_path() / "./cache").string());
}

TEST(ClientSettingsTest, Units)
{
    EXPECT_EQ(Parse({ "--cache-lifetime=90s" }).cacheLifetime, 90s);
    EXPECT_EQ(Parse({ "--cache-lifetime=5m" }).cacheLifetime, 5min);
    EXPECT_EQ(Parse({ "--cache-size=2048K" }).cacheSize, 2ULL << 20U);
    EXPECT_EQ(Parse({ "--max-unsynced=1M" }).maxUnsynced, 1ULL << 20U);
    EXPECT_EQ(Parse({ "--max-unsynced=0K" }).maxUnsynced, 0U);
    EXPECT_EQ(Parse({ "--cache-size=2T" }).cacheSize, 2ULL << 40U);
    EXPECT_EQ(Parse({ "--server-timeout=1m" }).serverTimeout, 1min);
    EXPECT_EQ(Parse({ "--log-connection=10s" }).logInterval, 10s);
}

// Every packet is created at start, so the limit decides how many.
TEST(ClientSettingsTest, PacketsForUnsyncedWrites)
{
    EXPECT_EQ(Parse({}).GetSendPackets(), 10000U + ((256U << 20U) / 1300U));
    EXPECT_EQ(Parse({ "--max-unsynced=0K" }).GetSendPackets(), 30000U);
    EXPECT_EQ(Parse({ "--max-unsynced=130M" }).GetSendPackets(), 10000U + ((130U << 20U) / 1300U));
    // No more than 286 MB were taken, so the writer waited for packets with less confirmed than it may.
    EXPECT_EQ(Parse({ "--max-unsynced=2G" }).GetSendPackets(), 10000U + ((2ULL << 30U) / 1300U));
}

// What fills the cache cannot be received into: the network memory is left for that.
TEST(ClientSettingsTest, PacketsForTheCacheInMemory)
{
    EXPECT_EQ(Parse({}).GetRecvPackets(), ((320U << 20U) / 1300U) + ((512U << 20U) / 1300U));
    EXPECT_EQ(Parse({ "--cache-memory=13M" }).GetRecvPackets(), ((320U << 20U) / 1300U) + ((13U << 20U) / 1300U));
}

// With a key, what is on its way waits in the packets for sealed messages. What was opened
// had as many again, which took 0.3 GB more.
TEST(ClientSettingsTest, AKeyTakesLittleMoreToReceive)
{
    using FastTransport::Protocol::PacketPools;
    const auto settings = Parse({});
    EXPECT_EQ(settings.GetSealedRecvPackets(), (320U << 20U) / 1300U);
    EXPECT_EQ(settings.GetOpenedRecvPackets(), ((64U << 20U) / 1300U) + ((512U << 20U) / 1300U));
    EXPECT_EQ(Parse({ "--network-memory=32M" }).GetOpenedRecvPackets(), ((32U << 20U) / 1300U) + ((512U << 20U) / 1300U)) << "never more than for the network";
    EXPECT_EQ(PacketPools::GetOpenedMemory(PacketPools::DefaultMemory), 64U << 20U);
}

// A server keeps the changes an fsync hurries until it comes. It could not open the
// fsync if they left no room for it.
TEST(ClientSettingsTest, HurriedChangesLeaveRoomToOpenAMessage)
{
    using FastTransport::Protocol::PacketPools;
    using FastTransport::TaskQueue::MessageTypeReadJob;
    using FastTransport::TaskQueue::RequestLog;
    const std::uint64_t largest = std::uint64_t { MessageTypeReadJob::MaxMessagePackets } * FastTransport::Protocol::LargestPayloadSize;
    EXPECT_GE(PacketPools::GetOpenedMemory(PacketPools::DefaultMemory), RequestLog::MaxHurriedBytes + largest);
    constexpr std::uint64_t LargestWrite = 1U << 20U;
    EXPECT_GE(PacketPools::GetOpenedMemory(PacketPools::LeastMemory), RequestLog::MaxHurriedBytes + (2 * LargestWrite));
}

TEST(ClientSettingsTest, NetworkMemory)
{
    using FastTransport::FileSystem::CacheIndex;
    EXPECT_EQ(Parse({ "--network-memory=1G" }).networkMemory, 1ULL << 30U);
    EXPECT_EQ(static_cast<std::size_t>(Parse({}).GetMaxFetches()), FastTransport::FileSystem::ReadAhead::MaxNear) << "the defaults limit only a read over a long fast link";
    EXPECT_EQ(static_cast<std::size_t>(Parse({ "--network-memory=640M", "--cache-memory=1G" }).GetMaxFetches()), FastTransport::FileSystem::ReadAhead::Max);
    EXPECT_EQ(Parse({ "--network-memory=32M" }).GetMaxFetches(), 204) << "four fifths of it";
    EXPECT_EQ(Parse({ "--cache-memory=13M" }).GetMaxFetches(), CacheIndex::MaxFetches) << "it would leave the memory unread";
}

TEST(ClientSettingsTest, PacketSize)
{
    EXPECT_EQ(Parse({ "--packet-size=1300" }).payloadSize, 1300U);
    EXPECT_EQ(Parse({ "--packet-size=8872" }).payloadSize, 8872U);
    EXPECT_EQ(Parse({ "--packet-size=8K" }).payloadSize, 8192U);
}

// Regression guard: the cache took every packet before it reached its limit, and the
// client could not receive any more. A read of a large file stopped for ever.
TEST(ClientSettingsTest, FullCacheLeavesPacketsToReceiveWith)
{
    using FastTransport::FileSystem::CacheIndex;
    for (const char* memory : { "--cache-memory=13M", "--cache-memory=512M", "--cache-memory=2G" }) {
        for (const char* size : { "--packet-size=1300", "--packet-size=8K", "--packet-size=8872" }) {
            const auto settings = Parse({ memory, size });
            const std::size_t cached = settings.cacheMemory / settings.payloadSize;
            const std::size_t block = FastTransport::Protocol::CountPackets(static_cast<std::size_t>(FastTransport::FileSystem::Leaf::BlockSize), settings.payloadSize);
            EXPECT_GE(settings.GetRecvPackets(), cached + (static_cast<std::size_t>(settings.GetMaxFetches()) * (block + 1))) << memory << ' ' << size;
        }
    }
}

TEST(ClientSettingsTest, MistakesAreRefused)
{
    for (const char* option : {
             "--cache-lifetime=",
             "--cache-lifetime=30",
             "--cache-lifetime=0s",
             "--cache-lifetime=-5m",
             "--cache-lifetime=5x",
             "--cache-lifetime=5mm",
             "--cache-lifetime=99999999999999999h",
             "--cache-size=",
             "--cache-size=G",
             "--cache-size=-1G",
             "--cache-size=1.5G",
             "--cache-size=10",
             "--cache-size=0G",
             "--cache-size=99999999999T",
             "--cache-size",
             "--cache-memory=12M",
             "--packet-size=",
             "--packet-size=1299",
             "--packet-size=8873",
             "--packet-size=9K",
             "--packet-size=8k",
             "--packet-size=18446744073709551615K",
             "--cache-memory=2T",
             "--max-unsynced=0",
             "--max-unsynced=65G",
             "--server-timeout=9s",
             "--log-connection=0s",
             "--network-memory=31M",
             "--network-memory=65G",
             "--network-memory=64",
             "--log-connection=10",
             "--cache-sise=1G",
         }) {
        EXPECT_THROW(Parse({ option }), std::invalid_argument) << option;
    }
    EXPECT_THROW(Parse({ "fsname=snp", "extra" }), std::invalid_argument);
    EXPECT_THROW(ClientSettings::Parse(std::vector<const char*> { "127.0.0.1", "1234", "/mnt/x" }), std::invalid_argument);
    EXPECT_THROW(ClientSettings::Parse(std::vector<const char*> { "127.0.0.1", "1234", "/mnt/x", "" }), std::invalid_argument);
    for (const char* port : { "x", "-1", "65536", "12x" }) {
        EXPECT_THROW(ClientSettings::Parse(std::vector<const char*> { "127.0.0.1", port, "/mnt/x", "/tmp/cache" }), std::invalid_argument) << port;
    }
}

TEST(ClientSettingsTest, ApplySetsTheTree)
{
    FastTransport::FileSystem::FileTree tree("/tmp/test_client_settings", "/tmp/test_client_settings/cache");
    Parse({ "--cache-lifetime=5m", "--cache-size=1M" }).Apply(tree);
    EXPECT_EQ(tree.GetMetadataLifetime(), 5min);
    EXPECT_EQ(tree.GetCache().GetDataLifetime(), 5min);
    EXPECT_FALSE(tree.GetCache().NeedsDiskEviction());

    // 13 MB in memory: this file does not fit.
    Parse({ "--cache-memory=13M" }).Apply(tree);
    using FastTransport::FileSystem::Leaf;
    constexpr std::size_t Blocks = 104;
    auto& leaf = tree.GetRoot().AddChild("file", std::filesystem::file_type::regular, Blocks * static_cast<std::size_t>(Leaf::BlockSize));
    const auto addBlock = [&](std::size_t index) {
        (void)tree.GetCache().AddData(leaf, static_cast<off_t>(index) * Leaf::BlockSize, static_cast<std::size_t>(Leaf::BlockSize), FastTransport::Protocol::UDPQueue::CreateBuffers(101, FastTransport::Protocol::DefaultPayloadSize));
    };
    for (std::size_t index = 0; index < Blocks - 1; ++index) {
        addBlock(index);
        ASSERT_FALSE(tree.GetCache().NeedsEviction()) << index;
    }
    addBlock(Blocks - 1);
    EXPECT_TRUE(tree.GetCache().NeedsEviction());
    Parse({}).Apply(tree);
    EXPECT_FALSE(tree.GetCache().NeedsEviction());
}

#endif // __linux__
