#include "ResponseUnlinkJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <cstdint>
#include <filesystem>
#include <stop_token>
#include <string>
#include <unistd.h>

#include "EntryName.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseUnlinkJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseFuseNetworkJob::Message ResponseUnlinkJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseUnlinkJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = NoWaitingRequest;
    std::uint64_t clientParent = 0;
    std::uint64_t parentId = 0;
    std::string name;
    std::uint8_t directory = 0;
    reader >> requestId;
    reader >> clientParent;
    reader >> parentId;
    reader >> name;
    reader >> directory;

    TRACER() << "Execute"
             << " request: " << requestId
             << " name: " << name
             << " directory: " << static_cast<int>(directory);

    Leaf& parent = GetLeaf(parentId, fileTree);
    const std::filesystem::path path = parent.GetFullPath() / name;

    int error = reader.IsBad() ? EIO : CheckEntryName(name);
    if (error != 0) {
        SetResult(error);
    } else if (IsDone()) {
        error = GetDoneResult();
    } else {
        const int result = directory != 0 ? rmdir(path.c_str()) : unlink(path.c_str());
        error = result == 0 ? 0 : errno;
        if (error == ENOENT && MayBeDone()) {
            // Done before the server was started anew.
            error = 0;
        }
        SetResult(error);
    }
    // If the client did not wait, it has told this server what is there now.
    if (error == 0 && (!IsDone() || requestId != NoWaitingRequest)) {
        fileTree.GetServerFiles().GetOwnChanges().Add(path);
        // The Leaf stays alive while the client still references it; the
        // client's forget releases it (see Leaf).
        parent.RemoveChild(name);
    }

    writer << MessageType::ResponseUnlink;
    writer << requestId;
    writer << clientParent;
    writer << name;
    writer << error;

    return {};
}

} // namespace FastTransport::TaskQueue
