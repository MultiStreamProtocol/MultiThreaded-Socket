#include "RequestForgetMultiJob.hpp"
#include <Tracy.hpp>

#include <cstdint>
#include <fuse3/fuse_lowlevel.h>
#include <span>
#include <utility>
#include <vector>

#include "ClientLeaf.hpp"
#include "FuseRequestTracker.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestForgetMultiJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestForgetMultiJob::RequestForgetMultiJob(fuse_req_t request, std::span<fuse_forget_data> forgets)
    : _request(request)
    , _forgets(forgets.begin(), forgets.end())
{
    TRACER() << "Create";
}

FuseNetworkJob::Message RequestForgetMultiJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestForgetMultiJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request
             << " size: " << _forgets.size();

    const auto toServer = ReleaseForgets(_forgets);
    // The kernel does not wait for a forget: it ends here.
    fuse_reply_none(FUSE_UNTRACK(std::exchange(_request, nullptr)));

    if (!toServer.empty()) {
        // No request: the server sends no reply.
        writer << MessageType::RequestForgetMulti;
        writer << static_cast<fuse_req_t>(nullptr);
        writer << std::span(toServer);
    }
    return {};
}

std::vector<fuse_forget_data> RequestForgetMultiJob::ReleaseForgets(std::span<const fuse_forget_data> forgets)
{
    // Each Leaf is alive until its ReleaseRef, which may destroy it.
    std::vector<fuse_forget_data> toServer;
    toServer.reserve(forgets.size());
    for (const auto& forget : forgets) {
        auto* leaf = ToClientLeaf(forget.ino);
        if (leaf == nullptr) {
            // The root: ReleaseLeafRefJob releases it on the client.
            toServer.push_back(forget);
            continue;
        }
        const std::uint64_t serverLookups = forget.nlookup - leaf->TakeLocalLookups(forget.nlookup);
        if (serverLookups > 0) {
            toServer.push_back({ .ino = leaf->GetServerInode(), .nlookup = serverLookups });
        }
        if (leaf->GetNlookup() == forget.nlookup) {
            // The server stops watching a directory nobody holds: nothing
            // tells the client about changes from now on.
            leaf->SetChildrenKnown(false);
            leaf->InvalidateAttributes();
        }
        leaf->ReleaseRef(forget.nlookup);
    }
    return toServer;
}

} // namespace FastTransport::TaskQueue
