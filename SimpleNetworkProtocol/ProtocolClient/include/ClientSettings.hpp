#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>

#include "CompressionRule.hpp"
#include "PacketPools.hpp"
#include "PayloadSize.hpp"
#include "UnsyncedChanges.hpp"

namespace FastTransport::FileSystem {
class FileTree;
} // namespace FastTransport::FileSystem

namespace FastTransport::TaskQueue {

// What the user sets on the client's command line. The server has no matching
// settings: it follows the client's forgets.
struct ClientSettings { // NOLINT(altera-struct-pack-align)
    // NOLINTBEGIN(misc-non-private-member-variables-in-classes)
    std::string bindAddress;
    std::uint16_t bindPort = 0;
    std::string mountPoint;
    // Absolute: files are opened there later, whatever the working directory is then.
    std::string cacheDir;
    std::string fuseOptions;
    // Data and metadata not used for this long are dropped.
    std::chrono::seconds cacheLifetime = std::chrono::minutes(30);
    // Bytes the files in cacheDir may take.
    std::uint64_t cacheSize = 10ULL * 1024 * 1024 * 1024;
    // Bytes of file data in memory, taken at start: the packets it is received in.
    std::uint64_t cacheMemory = 512ULL * 1024 * 1024;
    // Bytes of data in a packet: the same as the server's.
    std::size_t payloadSize = Protocol::DefaultPayloadSize;
    // Bytes of packets for data on its way from the server, taken at start. With the default
    // of cacheMemory it lets a read have ReadAhead::MaxNear on its way.
    std::uint64_t networkMemory = 320ULL * 1024 * 1024;
    // Of the keys the server has too (KeyRing); empty: nothing is encrypted.
    std::string keyFile;
    // Only of what is encrypted.
    Protocol::Compression compression = Protocol::Compression::Auto;
    // Bytes of confirmed writes the server may not have yet; 0: writes wait for it. Above
    // UnsyncedChanges::MaxNear only as far as the link needs.
    std::uint64_t maxUnsynced = FileSystem::UnsyncedChanges::DefaultLimit;
    // fsync fails when nothing came from the server for this long.
    std::chrono::seconds serverTimeout { 30 };
    // Between two lines about the connection in the log; 0: none.
    std::chrono::seconds logInterval { 0 };
    // NOLINTEND(misc-non-private-member-variables-in-classes)

    static constexpr std::string_view Usage = "<bind_addr> <bind_port> <mount_point> <cache_dir> [fuse_options] [options]\n"
                                              "  fuse_options: comma-separated FUSE mount options, e.g. fsname=snp\n"
                                              "                         allow_other lets other users in (default if root mounts)\n"
                                              "  --cache-lifetime=TIME  drop what was not used for TIME, e.g. 90s, 30m, 2h (default 30m)\n"
                                              "  --cache-size=SIZE      limit of the cache on disk, e.g. 500M, 10G (default 10G)\n"
                                              "  --cache-memory=SIZE    file data kept in memory, at least 13M (default 512M);\n"
                                              "                         taken at start, with what belongs to it 1.2 times that\n"
                                              "  --packet-size=SIZE     data in a packet, 1300 to 8872 bytes (default 1300); the server\n"
                                              "                         must use the same. More than 1452 bytes need jumbo frames\n"
                                              "                         on the whole way: 8K an MTU of at least 8240\n"
                                              "  --network-memory=SIZE  for data on its way from the server, at least 32M (default 320M), taken\n"
                                              "                         at start: a fast link with a long round trip or loss needs much\n"
                                              "  --key-file=PATH        encrypt everything with a key the server has too, and connect to no\n"
                                              "                         other. Each line has a number and a key of 64 hexadecimal digits,\n"
                                              "                         such as openssl rand -hex 32 gives. Only its owner may read the\n"
                                              "                         file. Takes more memory: that for writes twice, and up to 64M\n"
                                              "  --compression=WHEN     with --key-file, what is sent is compressed before it is\n"
                                              "                         encrypted: never, always, or auto (default): while the network\n"
                                              "                         is slower than the compression\n"
                                              "  --max-unsynced=SIZE    writes confirmed before the server has them, 0K for none (default 512M),\n"
                                              "                         and the memory for them, taken at start: with a long round\n"
                                              "                         trip fewer make the writer wait, on a slow link fsync waits\n"
                                              "                         until all of them are sent\n"
                                              "  --server-timeout=TIME  fsync fails with EIO when the server was silent for TIME,\n"
                                              "                         at least 10s (default 30s); the data is still sent later\n"
                                              "  --log-connection=TIME  each TIME, e.g. 10s, a line about the connection goes to the log:\n"
                                              "                         speed, loss, round trip and what the sender waited for\n";

    // `args` without the program's name. Throws std::invalid_argument with a
    // message for the user.
    static ClientSettings Parse(std::span<const char* const> args);
    void Apply(FileSystem::FileTree& tree) const;
    // Packets to create at start for what the client sends: the confirmed
    // writes must not take them all, other requests need some too.
    // With packets of DefaultPayloadSize; the writes leave them to the other requests.
    static constexpr std::size_t PacketsForOtherRequests = 4000;
    [[nodiscard]] std::size_t GetSendPackets() const;
    // The same for what it receives: the cache in memory, and what is on its way.
    [[nodiscard]] std::size_t GetRecvPackets() const;
    // With a key: those that carry sealed messages, and those for what was opened.
    [[nodiscard]] std::size_t GetSealedRecvPackets() const;
    [[nodiscard]] std::size_t GetOpenedRecvPackets() const;
    // How many blocks may be asked for at once.
    [[nodiscard]] int GetMaxFetches() const;
};

} // namespace FastTransport::TaskQueue
