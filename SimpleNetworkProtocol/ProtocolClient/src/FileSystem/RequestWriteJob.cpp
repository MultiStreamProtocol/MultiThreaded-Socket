#include "RequestWriteJob.hpp"
#include <Tracy.hpp>

#include <cstddef>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <span>
#include <utility>

#include "ClientLeaf.hpp"
#include "HeaderTypes.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestWriteJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestWriteJob::RequestWriteJob(fuse_req_t request, fuse_ino_t inode, FileSystem::RemoteFileId remoteFile, off_t offset, std::shared_ptr<const std::vector<std::byte>> data)
    : _request(request)
    , _inode(inode)
    , _remoteFile(remoteFile)
    , _offset(offset)
    , _data(std::move(data))
{
    TRACER() << "Create";
}

std::size_t RequestWriteJob::GetWriterPacketsNeeded() const
{
    // The data plus a few packets for the header fields.
    static constexpr std::size_t HeaderPackets = 2;
    return (_data->size() / Protocol::MaxPayloadSize) + HeaderPackets;
}

FuseNetworkJob::Message RequestWriteJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestWriteJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request
             << " offset: " << _offset
             << " size: " << _data->size();

    if (auto* leaf = ToClientLeaf(_inode); leaf != nullptr) {
        leaf->NoteWriteSent();
    }

    writer << MessageType::RequestWrite;
    writer << _request;
    writer << _inode;
    writer << _remoteFile;
    writer << _offset;
    writer << std::span<const std::byte>(*_data);

    return {};
}

} // namespace FastTransport::TaskQueue
