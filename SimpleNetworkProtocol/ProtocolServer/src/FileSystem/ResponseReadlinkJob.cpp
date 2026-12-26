#include "ResponseReadlinkJob.hpp"
#include <Tracy.hpp>

#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <stop_token>
#include <system_error>

#include "Logger.hpp"
#include "MessageType.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseReadlinkJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseFuseNetworkJob::Message ResponseReadlinkJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseReadlinkJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = NoWaitingRequest;
    fuse_ino_t clientInode = 0;
    fuse_ino_t inode = 0;
    reader >> requestId;
    reader >> clientInode;
    reader >> inode;

    TRACER() << "Execute"
             << " request: " << requestId;

    std::error_code error;
    const auto target = std::filesystem::read_symlink(GetLeaf(inode, fileTree).GetFullPath(), error);
    writer << MessageType::ResponseReadlink;
    writer << requestId;
    writer << clientInode;
    writer << error.value();
    if (!error) {
        writer << target.native();
    }
    return {};
}

} // namespace FastTransport::TaskQueue
