#include "ResponseMknodJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <stop_token>
#include <string>
#include <sys/stat.h>
#include <sys/types.h>

#include "Logger.hpp"
#include "MessageType.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseMknodJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseFuseNetworkJob::Message ResponseMknodJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseMknodJob::ExecuteResponse");
    auto& reader = GetReader();
    fuse_req_t request = nullptr;
    fuse_ino_t parentId = 0;
    std::string name;
    mode_t mode = 0;
    dev_t rdev = 0;
    uid_t uid = 0;
    gid_t gid = 0;
    reader >> request;
    reader >> parentId;
    reader >> name;
    reader >> mode;
    reader >> rdev;
    reader >> uid;
    reader >> gid;

    TRACER() << "Execute"
             << " request: " << request
             << " name: " << name
             << " mode: " << mode;

    Leaf& parent = GetLeaf(parentId, fileTree);
    const std::filesystem::path path = parent.GetFullPath() / name;

    writer << MessageType::ResponseMknod;
    writer << request;
    writer << parentId;
    writer << name;

    const int result = S_ISDIR(mode) ? mkdir(path.c_str(), mode) : mknod(path.c_str(), mode, rdev); // NOLINT(hicpp-signed-bitwise)
    if (result != 0) {
        writer << errno;
        return {};
    }
    SetCreatorAttributes(path, mode, uid, gid);
    // After the last change to the file: see OwnChanges.
    fileTree.GetOwnChanges().Add(path);
    WriteEntry(writer, parent, name, true);

    return {};
}

} // namespace FastTransport::TaskQueue
