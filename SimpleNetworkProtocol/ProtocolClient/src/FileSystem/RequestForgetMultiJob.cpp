#include "RequestForgetMultiJob.hpp"
#include <Tracy.hpp>

#include <cstddef>
#include <fuse3/fuse_lowlevel.h>
#include <span>
#include <utility>
#include <vector>

#include "ClientLeaf.hpp"
#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "PayloadSize.hpp"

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

    std::vector<FileSystem::FileTree::ServerForget> toServer;
    FileSystem::FileTree* tree = nullptr;
    for (const auto& forget : _forgets) {
        auto* leaf = ToClientLeaf(forget.ino);
        if (leaf == nullptr) {
            // The root: ReleaseLeafRefJob releases it on the client.
            toServer.push_back({ .serverInode = forget.ino, .nlookup = forget.nlookup });
            continue;
        }
        tree = leaf->GetTree();
        if (leaf->IsDetached() && leaf->GetNlookup() == forget.nlookup) {
            tree->QueueServerForget(leaf->GetServerInode(), leaf->TakeServerLookups());
        }
        leaf->ReleaseRef(forget.nlookup); // may destroy it
    }
    // The kernel does not wait for a forget: it ends here.
    fuse_reply_none(FUSE_UNTRACK(std::exchange(_request, nullptr)));
    WriteServerForgets(writer, tree, std::move(toServer), _forgets.size());
    return {};
}

std::size_t RequestForgetMultiJob::GetWriterPacketsNeeded() const
{
    return PacketsFor(_forgets.size());
}

std::size_t RequestForgetMultiJob::PacketsFor(std::size_t forgets)
{
    // And a packet for the header.
    return (forgets * sizeof(FileSystem::FileTree::ServerForget) / Protocol::DefaultPayloadSize) + 2;
}

void RequestForgetMultiJob::WriteServerForgets(Writer& writer, FileSystem::FileTree* tree, std::vector<FileSystem::FileTree::ServerForget> forgets, std::size_t limit)
{
    if (tree != nullptr && forgets.size() < limit) {
        forgets.append_range(tree->TakeServerForgets(limit - forgets.size()));
    }
    if (forgets.empty()) {
        return;
    }
    // No request: the server sends no reply.
    writer << MessageType::RequestForgetMulti;
    writer << NoWaitingRequest;
    writer << std::span(forgets);
}

} // namespace FastTransport::TaskQueue
