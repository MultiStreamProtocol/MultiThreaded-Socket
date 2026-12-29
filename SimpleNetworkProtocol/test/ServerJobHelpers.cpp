#include "ServerJobHelpers.hpp"
#include "TestPacketSize.hpp"

#ifdef __linux__

#include <cstddef>
#include <cstdint>
#include <ctime>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <span>
#include <sys/types.h>
#include <vector>

#include "FileHandle.hpp"
#include "FileSystem/ResponseDiskJob.hpp"
#include "FileSystem/ResponseFsyncJob.hpp"
#include "FileSystem/ResponseOpenJob.hpp"
#include "FileSystem/ResponseWriteJob.hpp"
#include "FileTree.hpp"
#include "HeaderTypes.hpp"
#include "InodeOf.hpp"
#include "Leaf.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "Packet.hpp"
#include "RemoteFileHandle.hpp"

namespace FastTransport::Test {

using FastTransport::FileSystem::FileHandle;
using FastTransport::FileSystem::FileTree;
using FastTransport::FileSystem::Leaf;
using FastTransport::FileSystem::RemoteFileHandle;
using FastTransport::FileSystem::RemoteFileId;
using FastTransport::Protocol::IPacket;
using FastTransport::Protocol::MessageReader;
using FastTransport::Protocol::MessageWriter;
using FastTransport::Protocol::Packet;

IPacket::List MakeFreePackets(int count)
{
    IPacket::List packets;
    for (int i = 0; i < count; i++) {
        packets.push_back(std::make_unique<Packet>(FastTransport::Test::WireSize()));
    }
    return packets;
}

std::shared_ptr<RemoteFileHandle> MakeHandle()
{
    return std::make_shared<RemoteFileHandle>();
}

MessageReader EncodeRelease(std::uint64_t inode, RemoteFileId remoteFile, const FileHandle* handle)
{
    MessageWriter writer(MakeFreePackets(4));
    writer << static_cast<fuse_req_t>(nullptr);
    writer << inode;
    writer << remoteFile;
    writer << handle;
    return MessageReader(writer.GetWritedPackets());
}

IPacket::List RunOpen(FileTree& tree, const Leaf& leaf, int flags, RemoteFileId remoteFile)
{
    const std::int32_t sentFlags = flags;
    MessageWriter request(MakeFreePackets(4));
    request << static_cast<fuse_req_t>(nullptr) << InodeOf(leaf) << sentFlags << remoteFile;
    FastTransport::TaskQueue::ResponseOpenJob job;
    job.InitReader(MessageReader(request.GetWritedPackets()));
    MessageWriter writer(MakeFreePackets(4));
    job.ExecuteResponse({}, writer, tree);
    return writer.GetWritedPackets();
}

namespace {

    int RunWriteBy(FileTree& tree, RemoteFileId remoteFile, std::uint8_t byUser, off_t offset, FastTransport::TaskQueue::ResponseDiskJob::FollowUp* followUp)
    {
        const std::vector<std::byte> data(10);
        MessageWriter request(MakeFreePackets(4));
        request << std::uint64_t { 1 } << remoteFile << offset << timespec {} << byUser << std::span<const std::byte>(data);
        FastTransport::TaskQueue::ResponseWriteJob job;
        job.InitReader(MessageReader(request.GetWritedPackets()));
        job.ReadRequest();
        MessageWriter writer(MakeFreePackets(4));
        job.ExecuteResponse({}, writer, tree);
        if (followUp != nullptr) {
            *followUp = job.TakeFollowUp();
        }
        MessageReader reader(writer.GetWritedPackets());
        MessageType type {};
        std::uint64_t writeId = 0;
        int error = -1;
        reader >> type >> writeId >> error;
        return error;
    }

} // namespace

int RunWrite(FileTree& tree, RemoteFileId remoteFile)
{
    return RunWriteBy(tree, remoteFile, 0, 0, nullptr);
}

int RunWriteByUser(FileTree& tree, RemoteFileId remoteFile)
{
    return RunWriteBy(tree, remoteFile, 1, 0, nullptr);
}

int RunWriteAt(FileTree& tree, RemoteFileId remoteFile, off_t offset, FastTransport::TaskQueue::ResponseDiskJob::FollowUp& followUp)
{
    return RunWriteBy(tree, remoteFile, 0, offset, &followUp);
}

int RunFsync(FileTree& tree, RemoteFileId remoteFile)
{
    MessageWriter request(MakeFreePackets(4));
    request << std::uint64_t { 0 } << std::uint64_t { 0 } << std::uint64_t { 0 } << remoteFile << false << std::span<const std::uint64_t>();
    FastTransport::TaskQueue::ResponseFsyncJob job;
    job.InitReader(MessageReader(request.GetWritedPackets()));
    job.ReadRequest();
    MessageWriter writer(MakeFreePackets(4));
    job.ExecuteResponse({}, writer, tree);
    MessageReader reader(writer.GetWritedPackets());
    MessageType type {};
    std::uint64_t ignored = 0;
    int error = -1;
    reader >> type >> ignored >> ignored >> ignored >> error;
    return error;
}

} // namespace FastTransport::Test

#endif // __linux__
