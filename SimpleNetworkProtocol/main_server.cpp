#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <iterator>
#include <memory>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <sys/resource.h>
#include <vector>

#include "CompressionRule.hpp"
#include "ConnectionAddr.hpp"
#include "ConnectionContext.hpp"
#include "ConnectionLog.hpp"
#include "FastTransportProtocol.hpp"
#include "IPacket.hpp"
#include "KeyRing.hpp"
#include "PacketPools.hpp"
#include "PayloadSize.hpp"
#include "SealedConnection.hpp"

#include "FileTree.hpp"
#include "InotifyWatcherJob.hpp"
#include "ServerFiles.hpp"
#include "ServerMessageTypeReadJob.hpp"
#include "ServerTaskScheduler.hpp"

namespace {

using FastTransport::FileSystem::FileTree;
using FastTransport::Protocol::Compression;
using FastTransport::Protocol::ConnectionAddr;
using FastTransport::Protocol::FastTransportContext;
using FastTransport::Protocol::IConnection;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::KeyRing;
using FastTransport::Protocol::PacketPools;
using FastTransport::Protocol::SealedConnection;
using FastTransport::Protocol::Settings;
using FastTransport::TaskQueue::ServerMessageTypeReadJob;
using FastTransport::TaskQueue::ServerTaskScheduler;

void RunFileServer(std::stop_token stop, std::string_view srcAddress, uint16_t srcPort, std::string_view dstAddress, uint16_t dstPort, std::string_view shareDir, std::string_view cacheDir, std::size_t payloadSize, bool directWrites, std::chrono::seconds logInterval, std::uint64_t networkMemory, const std::optional<std::filesystem::path>& keyFile, Compression compression)
{
    // First: a bad path fails before the server connects.
    std::filesystem::path shareP = std::filesystem::absolute(shareDir);
    std::filesystem::path cacheP = std::filesystem::absolute(cacheDir);

    // `networkMemory` for each direction: with loss a client writes two or three times what
    // the link holds before a lost packet comes.
    PacketPools packets(networkMemory / payloadSize, networkMemory / payloadSize, payloadSize);
    const auto keys = keyFile ? std::make_shared<const KeyRing>(KeyRing::Load(*keyFile)) : nullptr;
    // An answer is in them only until it is encrypted.
    PacketPools plainPackets(keys ? PacketPools::GetOpenedMemory(networkMemory) / payloadSize : 0, keys ? networkMemory / 4 / payloadSize : 0, payloadSize);
    FastTransportContext src(ConnectionAddr(srcAddress, srcPort), payloadSize, keys, networkMemory);
    const ConnectionAddr dstAddr(dstAddress, dstPort);

    IConnection::Ptr srcConnection = src.Connect(dstAddr);

    packets.GiveTo(*srcConnection);
    srcConnection->GetContext().SetInt(Settings::LogInterval, static_cast<std::size_t>(logInterval.count()));
    if (keys != nullptr) {
        auto sealed = std::make_shared<SealedConnection>(srcConnection, SealedConnection::Side::Connecting, SealedConnection::SealOn::Sender, compression);
        plainPackets.GiveTo(*sealed);
        if (!sealed->Begin(stop)) {
            return;
        }
        srcConnection = std::move(sealed);
    }

    if (!std::filesystem::exists(cacheP)) {
        std::filesystem::create_directories(cacheP);
    }

    const std::filesystem::path watchRoot = shareP;
    FileTree fileTree(std::move(shareP), std::move(cacheP));
    fileTree.GetServerFiles().SetDirectWrites(directWrites);
    ServerTaskScheduler scheduler(*srcConnection, fileTree);
    // First: it gives the tree the watcher the requests need.
    scheduler.Schedule(std::make_unique<FastTransport::TaskQueue::InotifyWatcherJob>(watchRoot, fileTree, scheduler));
    scheduler.Schedule(ServerMessageTypeReadJob::Create(fileTree, IPacket::List()));
    scheduler.Wait(stop);
}

// One descriptor per file the clients have open; the usual limit is 1024.
void RaiseFileLimit()
{
    rlimit limit {};
    if (getrlimit(RLIMIT_NOFILE, &limit) != 0) {
        return;
    }
    limit.rlim_cur = limit.rlim_max;
    if (setrlimit(RLIMIT_NOFILE, &limit) != 0) {
        std::cerr << "cannot raise the limit of open files\n";
    }
}

uint16_t ParsePort(std::string_view arg)
{
    const int value = std::stoi(std::string(arg));
    if (value < 0 || value > UINT16_MAX) {
        throw std::out_of_range("port out of range: " + std::string(arg));
    }
    return static_cast<uint16_t>(value);
}

} // namespace

int main(int argc, char** argv)
try {
    RaiseFileLimit();
    std::vector<std::string_view> args(argv, std::next(argv, argc));
    std::optional<std::size_t> payloadSize = FastTransport::Protocol::DefaultPayloadSize;
    constexpr std::string_view PacketSizeOption = "--packet-size=";
    std::erase_if(args, [&](std::string_view arg) {
        if (!arg.starts_with(PacketSizeOption)) {
            return false;
        }
        payloadSize = FastTransport::Protocol::ParsePayloadSize(arg.substr(PacketSizeOption.size()));
        return true;
    });
    std::optional<std::chrono::seconds> logInterval = std::chrono::seconds(0);
    constexpr std::string_view LogOption = "--log-connection=";
    std::erase_if(args, [&](std::string_view arg) {
        if (!arg.starts_with(LogOption)) {
            return false;
        }
        logInterval = FastTransport::Protocol::ConnectionLog::ParseInterval(arg.substr(LogOption.size()));
        return true;
    });
    std::optional<std::uint64_t> networkMemory = PacketPools::DefaultMemory;
    constexpr std::string_view MemoryOption = "--network-memory=";
    std::erase_if(args, [&](std::string_view arg) {
        if (!arg.starts_with(MemoryOption)) {
            return false;
        }
        networkMemory = PacketPools::ParseMemory(arg.substr(MemoryOption.size()));
        return true;
    });
    std::optional<std::filesystem::path> keyFile;
    constexpr std::string_view KeyOption = "--key-file=";
    std::erase_if(args, [&](std::string_view arg) {
        if (!arg.starts_with(KeyOption)) {
            return false;
        }
        keyFile = arg.substr(KeyOption.size()); // an empty one cannot be read, and ends the program
        return true;
    });
    std::optional<Compression> compression = Compression::Auto;
    constexpr std::string_view CompressionOption = "--compression=";
    std::erase_if(args, [&](std::string_view arg) {
        if (!arg.starts_with(CompressionOption)) {
            return false;
        }
        compression = FastTransport::Protocol::ParseCompression(arg.substr(CompressionOption.size()));
        return true;
    });
    const bool directWrites = std::erase(args, "--direct-writes") != 0;
    // args: <bind_addr> <bind_port> <dst_addr> <dst_port> <share_dir> <cache_dir>
    if (args.size() < 7 || !payloadSize || !logInterval || !networkMemory || !compression) {
        const std::string_view progName = args.empty() ? "SimpleNetworkProtocolServer" : args.front();
        std::cerr << "Usage: " << progName
                  << " <bind_addr> <bind_port> <dst_addr> <dst_port> <share_dir> <cache_dir> [--packet-size=SIZE] [--network-memory=SIZE] [--key-file=PATH] [--compression=never|auto|always] [--direct-writes] [--log-connection=TIME]\n"
                  << "  --packet-size=SIZE  data in a packet, 1300 to 8872 bytes (default 1300); the client must\n"
                  << "                      use the same. More than 1452 bytes need jumbo frames on the whole\n"
                  << "                      way: 8K an MTU of at least 8240\n"
                  << "  --network-memory=SIZE  for data on its way to the client, and as much for what comes\n"
                  << "                      from it, at least 32M (default 512M), taken when needed: a fast link\n"
                  << "                      with a long round trip or loss needs much\n"
                  << "  --key-file=PATH     encrypt everything with a key the client has too. Each line has a\n"
                  << "                      number and a key of 64 hexadecimal digits, such as openssl rand -hex 32\n"
                  << "                      gives; the first one is used. Only its owner may read the file. It takes\n"
                  << "                      a quarter of the network memory more, and up to 64M\n"
                  << "  --compression=WHEN  with --key-file, what is sent is compressed before it is encrypted:\n"
                  << "                      never, always, or auto (default): while the network is slower than\n"
                  << "                      the compression\n"
                  << "  --direct-writes     large writes go to the disk at once, past the page cache where the\n"
                  << "                      file system gains from it (O_DIRECT). For --packet-size=8K and a\n"
                  << "                      fast disk; a file just written is read from the disk then\n"
                  << "  --log-connection=TIME  each TIME, e.g. 10s, a line about the connection goes to the log:\n"
                  << "                      speed, loss, round trip and what the sender waited for\n";
        return 1;
    }
    const std::string_view srcAddress = args[1];
    const uint16_t srcPort = ParsePort(args[2]);
    const std::string_view dstAddress = args[3];
    const uint16_t dstPort = ParsePort(args[4]);
    const std::string_view shareDir = args[5];
    const std::string_view cacheDir = args[6];
    RunFileServer(std::stop_token {}, srcAddress, srcPort, dstAddress, dstPort, shareDir, cacheDir, *payloadSize, directWrites, *logInterval, *networkMemory, keyFile, *compression);
    return 0;
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}
