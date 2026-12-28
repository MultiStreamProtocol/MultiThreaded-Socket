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
    [[nodiscard]] static constexpr std::size_t PacketsFor(std::size_t size, std::size_t payloadSize) { return Protocol::CountPackets(DataOffset + size, payloadSize); }

    struct Data {
        Message packets;
        Protocol::SharedPackets::Ptr shared;
    } __attribute__((aligned(64)));
    // `size` bytes were read into packets of `pool`; those that are not needed go
    // back to it.
    [[nodiscard]] static Data Prepare(Protocol::SendPool& pool, Message&& packets, std::size_t size);

    // Writes the message once more. `head` is all of it before the data, which is
    // read from the cache file into the packets. If it cannot be read, the
    // server gets no bytes, but answers the write with EIO.
    static void Repeat(Writer& writer, std::span<const std::byte> head, const ChangeJournal::FileData& data);

    RequestWriteJob(ITaskScheduler& scheduler, fuse_req_t request, fuse_ino_t inode, FileSystem::RemoteFileId remoteFile, off_t offset, Data data);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;
    [[nodiscard]] Message TakePackets() override { return std::move(_data.packets); }

private:
    std::reference_wrapper<ITaskScheduler> _scheduler;
    fuse_req_t _request;
    fuse_ino_t _inode;
    FileSystem::RemoteFileId _remoteFile;
    off_t _offset;
    Data _data;
};
} // namespace FastTransport::TaskQueue
