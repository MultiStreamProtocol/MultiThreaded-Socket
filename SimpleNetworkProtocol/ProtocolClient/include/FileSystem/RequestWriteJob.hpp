#pragma once

#include <cstddef>
#include <cstdint>
#include <ctime>
#include <functional>
#include <fuse3/fuse_lowlevel.h>
#include <span>
#include <sys/types.h>
#include <utility>

#include "ChangeJournal.hpp"
#include "FuseNetworkJob.hpp"
#include "ITaskScheduler.hpp"
#include "MessageType.hpp"
#include "PayloadSize.hpp"
#include "RemoteFileHandle.hpp"
#include "SendPool.hpp"
#include "SharedPackets.hpp"
#include "WaitingRequest.hpp"

namespace FastTransport::TaskQueue {
using Writer = Protocol::MessageWriter;

// Sends data to write at `offset` through an open server handle, and tells the
// application at once that it is written, unless too much is on its way
// (UnsyncedChanges). What the client asks of the file later reaches the server
// after it. The server replies with ResponseWrite.
//
// The data stays in the packets it was read into: they are the message, and the
// cache and the journal read them too.
class RequestWriteJob : public FuseNetworkJob {
public:
    // Where the data begins in the first packet: after the fields ExecuteMain writes.
    static constexpr std::size_t DataOffset = Writer::HeaderSize + sizeof(MessageType) + sizeof(std::uint64_t) + sizeof(FileSystem::RemoteFileId) + sizeof(off_t) + sizeof(timespec) + sizeof(std::uint8_t) + sizeof(std::uint64_t);
    // Whether the data begins in a packet of its own. The server can write it to the disk
    // past its page cache then, which takes whole pages (FileSystem::DirectWrites).
    [[nodiscard]] static constexpr bool IsApart(std::size_t size, std::size_t payloadSize)
    {
        constexpr std::size_t Page = 4096;
        constexpr std::size_t Least = 64UL * 1024;
        return payloadSize % Page == 0 && size >= Least;
    }
    [[nodiscard]] static constexpr std::size_t PacketsFor(std::size_t size, std::size_t payloadSize) { return IsApart(size, payloadSize) ? 1 + Protocol::CountPackets(size, payloadSize) : Protocol::CountPackets(DataOffset + size, payloadSize); }
    // Before `size` bytes are read into free packets, from DataOffset on: ends the first
    // one there if the data is apart.
    static void LayOut(Message& packets, std::size_t size);

    struct Data {
        Message packets;
        Protocol::SharedPackets::Ptr shared;
        // As LayOut left it.
        bool isApart = false;
    } __attribute__((aligned(64)));
    // `size` bytes were read into packets of `pool` after LayOut; those that are not needed go
    // back to it.
    [[nodiscard]] static Data Prepare(Protocol::SendPool& pool, Message&& packets, std::size_t size);

    // Writes the message once more. `head` is all of it before the data, which is
    // read from the cache file into the packets. If it cannot be read, the
    // server gets no bytes, but answers the write with EIO.
    static void Repeat(Writer& writer, std::span<const std::byte> head, const ChangeJournal::FileData& data);

    RequestWriteJob(ITaskScheduler& scheduler, FileSystem::WaitingRequest request, fuse_ino_t inode, FileSystem::RemoteFileId remoteFile, off_t offset, Data data);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;
    void OnFailed() override;
    [[nodiscard]] Message TakePackets() override { return std::move(_data.packets); }

private:
    std::reference_wrapper<ITaskScheduler> _scheduler;
    FileSystem::WaitingRequest _request;
    // 0: not made yet.
    std::uint64_t _writeId = 0;
    fuse_ino_t _inode;
    FileSystem::RemoteFileId _remoteFile;
    off_t _offset;
    Data _data;
};
} // namespace FastTransport::TaskQueue
