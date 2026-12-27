#include "ResponseLookupJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <cstdint>
#include <stop_token>
#include <string>

#include "EntryName.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseLookupJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

ResponseFuseNetworkJob::Message ResponseLookupJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseLookupJob::ExecuteResponse");
    TRACER() << "Execute";
    auto& reader = GetReader();
    std::uint64_t requestId = NoWaitingRequest;
    std::uint64_t parentId = 0;
    std::string name;
    reader >> requestId;
    reader >> parentId;
    reader >> name;

    TRACER() << "Execute"
             << " request: " << requestId;

    Leaf& parent = GetLeaf(parentId, fileTree);

    writer << MessageType::ResponseLookup;
    writer << requestId;
    writer << parentId;
    writer << name;
    if (const int error = reader.IsBad() ? EIO : CheckEntryName(name); error != 0) {
        writer << error;
        return {};
    }
    WriteEntry(writer, parent, name, false, 0);

    return {};
}

} // namespace FastTransport::TaskQueue
