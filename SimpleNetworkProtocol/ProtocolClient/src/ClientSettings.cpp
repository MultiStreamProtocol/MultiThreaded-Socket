#include "ClientSettings.hpp"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#include "CompressionRule.hpp"
#include "ConnectionLog.hpp"
#include "FileTree.hpp"
#include "IConnection.hpp"
#include "Leaf.hpp"
#include "PacketPools.hpp"
#include "PayloadSize.hpp"
#include "ReadAhead.hpp"

namespace FastTransport::TaskQueue {

namespace {
    struct Unit {
        char name;
        std::uint64_t factor;
    } __attribute__((aligned(16)));

    // A whole number and one of `units`. The result lies in [min, max].
    std::uint64_t ParseWithUnit(std::string_view option, std::string_view value, std::span<const Unit> units, std::uint64_t min, std::uint64_t max)
    {
        std::uint64_t number = 0;
        const char* const end = value.data() + value.size(); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
        const auto [unitAt, error] = std::from_chars(value.data(), end, number); // NOLINT(bugprone-suspicious-stringview-data-usage)
        if (error == std::errc {} && unitAt + 1 == end) { // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
            for (const auto& unit : units) {
                if (unit.name == *unitAt && number <= max / unit.factor && number * unit.factor >= min) {
                    return number * unit.factor;
                }
            }
        }
        throw std::invalid_argument("bad value of " + std::string(option) + ": '" + std::string(value) + "'");
    }

    std::uint16_t ParsePort(std::string_view value)
    {
        std::uint16_t port = 0;
        const char* const end = value.data() + value.size(); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
        const auto [rest, error] = std::from_chars(value.data(), end, port); // NOLINT(bugprone-suspicious-stringview-data-usage)
        if (error != std::errc {} || rest != end) {
            throw std::invalid_argument("bad port: '" + std::string(value) + "'");
        }
        return port;
    }
} // namespace

ClientSettings ClientSettings::Parse(std::span<const char* const> args)
{
    static constexpr Unit TimeUnits[] { { .name = 's', .factor = 1 }, { .name = 'm', .factor = 60 }, { .name = 'h', .factor = 3600 }, { .name = 'd', .factor = 86400 } }; // NOLINT(cppcoreguidelines-avoid-c-arrays, hicpp-avoid-c-arrays, modernize-avoid-c-arrays)
    static constexpr Unit SizeUnits[] { { .name = 'K', .factor = 1ULL << 10U }, { .name = 'M', .factor = 1ULL << 20U }, { .name = 'G', .factor = 1ULL << 30U }, { .name = 'T', .factor = 1ULL << 40U } }; // NOLINT(cppcoreguidelines-avoid-c-arrays, hicpp-avoid-c-arrays, modernize-avoid-c-arrays)
    // The clock counts nanoseconds: a century is far from its end.
    constexpr std::uint64_t LongestLifetime = 100ULL * 366 * 86400;
    constexpr std::uint64_t SmallestCache = 1ULL << 20U;
    // Blocks read ahead must not leave the memory before they are used.
    constexpr std::uint64_t SmallestCacheMemory = 13ULL << 20U;
    constexpr std::uint64_t LargestCacheMemory = 1ULL << 40U;
    static_assert(LargestCacheMemory / Protocol::DefaultPayloadSize <= std::numeric_limits<int>::max());
    // A healthy server sends something every KeepAliveInterval; some of it gets lost.
    constexpr std::uint64_t ShortestServerTimeout = 10;
    static_assert(std::chrono::seconds(ShortestServerTimeout) > 3 * Protocol::IConnection::KeepAliveInterval);

    ClientSettings settings;
    std::vector<std::string_view> positional;
    for (const std::string_view arg : args) {
        if (!arg.starts_with("--")) {
            positional.push_back(arg);
            continue;
        }
        const auto equals = arg.find('=');
        const auto option = arg.substr(0, equals);
        const auto value = equals == std::string_view::npos ? std::string_view {} : arg.substr(equals + 1);
        if (option == "--cache-lifetime") {
            settings.cacheLifetime = std::chrono::seconds(ParseWithUnit(option, value, TimeUnits, 1, LongestLifetime));
        } else if (option == "--cache-size") {
            settings.cacheSize = ParseWithUnit(option, value, SizeUnits, SmallestCache, std::numeric_limits<std::uint64_t>::max());
        } else if (option == "--cache-memory") {
            settings.cacheMemory = ParseWithUnit(option, value, SizeUnits, SmallestCacheMemory, LargestCacheMemory);
        } else if (option == "--packet-size") {
            const auto size = Protocol::ParsePayloadSize(value);
            if (!size) {
                throw std::invalid_argument("bad value of " + std::string(option) + ": '" + std::string(value) + "'");
            }
            settings.payloadSize = *size;
        } else if (option == "--network-memory") {
            const auto memory = Protocol::PacketPools::ParseMemory(value);
            if (!memory) {
                throw std::invalid_argument("bad value of " + std::string(option) + ": '" + std::string(value) + "'");
            }
            settings.networkMemory = *memory;
        } else if (option == "--key-file") {
            if (value.empty()) {
                throw std::invalid_argument("bad value of " + std::string(option) + ": '" + std::string(value) + "'");
            }
            settings.keyFile = value;
        } else if (option == "--compression") {
            const auto compression = Protocol::ParseCompression(value);
            if (!compression) {
                throw std::invalid_argument("bad value of " + std::string(option) + ": '" + std::string(value) + "'");
            }
            settings.compression = *compression;
        } else if (option == "--max-unsynced") {
            settings.maxUnsynced = ParseWithUnit(option, value, SizeUnits, 0, std::numeric_limits<std::uint64_t>::max());
        } else if (option == "--server-timeout") {
            settings.serverTimeout = std::chrono::seconds(ParseWithUnit(option, value, TimeUnits, ShortestServerTimeout, LongestLifetime));
        } else if (option == "--log-connection") {
            const auto interval = Protocol::ConnectionLog::ParseInterval(value);
            if (!interval) {
                throw std::invalid_argument("bad value of " + std::string(option) + ": '" + std::string(value) + "'");
            }
            settings.logInterval = *interval;
        } else {
            throw std::invalid_argument("unknown option: " + std::string(arg));
        }
    }
    if (positional.size() < 4 || positional.size() > 5) {
        throw std::invalid_argument("expected 4 or 5 arguments besides the options, got " + std::to_string(positional.size()));
    }
    settings.bindAddress = positional[0];
    settings.bindPort = ParsePort(positional[1]);
    settings.mountPoint = positional[2];
    std::error_code error;
    settings.cacheDir = std::filesystem::absolute(positional[3], error).string();
    if (error) {
        throw std::invalid_argument("bad cache directory: '" + std::string(positional[3]) + "'");
    }
    if (positional.size() > 4) {
        settings.fuseOptions = positional[4];
    }
    return settings;
}

void ClientSettings::Apply(FileSystem::FileTree& tree) const
{
    tree.SetMetadataLifetime(cacheLifetime);
    tree.GetCache().SetDataLifetime(cacheLifetime);
    tree.GetCache().SetDiskLimit(cacheSize);
    tree.GetCache().SetMemoryLimit(cacheMemory);
    tree.GetCache().SetMaxFetches(GetMaxFetches());
    tree.GetClientSession().GetUnsyncedChanges().SetLimit(maxUnsynced);
    tree.GetClientSession().SetServerTimeout(serverTimeout);
}

std::size_t ClientSettings::GetSendPackets() const
{
    // More than --max-unsynced: the application waits for the server then, with
    // the data here. A few of the largest writes, of 1 MB.
    constexpr std::size_t ForWaitingWrites = 6000;
    constexpr std::size_t Most = 220000; // 286 MB
    const std::size_t most = Protocol::ScalePackets(Most, payloadSize);
    const auto forWrites = std::min<std::uint64_t>(maxUnsynced / payloadSize, most);
    return std::clamp<std::size_t>(forWrites + Protocol::ScalePackets(PacketsForOtherRequests + ForWaitingWrites, payloadSize), Protocol::ScalePackets(Protocol::PacketPools::DefaultSend, payloadSize), most);
}

std::size_t ClientSettings::GetRecvPackets() const
{
    return static_cast<std::size_t>((networkMemory / payloadSize) + (cacheMemory / payloadSize));
}

std::size_t ClientSettings::GetSealedRecvPackets() const
{
    return static_cast<std::size_t>(networkMemory / payloadSize);
}

std::size_t ClientSettings::GetOpenedRecvPackets() const
{
    return static_cast<std::size_t>((Protocol::PacketPools::GetOpenedMemory(networkMemory) / payloadSize) + (cacheMemory / payloadSize));
}

int ClientSettings::GetMaxFetches() const
{
    // The rest is for the answers to other requests. What is read ahead must also stay in
    // the memory until it is used, unless even the least does not.
    constexpr auto Block = static_cast<std::uint64_t>(FileSystem::Leaf::BlockSize);
    const std::uint64_t blocks = std::min(networkMemory * 4 / 5, cacheMemory / 2) / Block;
    return static_cast<int>(std::clamp<std::uint64_t>(blocks, FileSystem::CacheIndex::MaxFetches, FileSystem::ReadAhead::Max));
}

} // namespace FastTransport::TaskQueue
