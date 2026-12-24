#include "DropUnusedMetadataJob.hpp"
#include <Tracy.hpp>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <fuse3/fuse_lowlevel.h>
#include <stop_token>
#include <vector>

#include "FileTree.hpp"
#include "FuseNotifier.hpp"
#include "RemoteFileSystem.hpp"
#include "RequestForgetMultiJob.hpp"

namespace FastTransport::TaskQueue {

DropUnusedMetadataJob::DropUnusedMetadataJob(FileSystem::FileTree& tree)
    : _tree(tree)
{
}

std::size_t DropUnusedMetadataJob::MostForgets() const
{
    // One message's worth; the rest goes a second later.
    static constexpr std::size_t MaxForgets = 2 * FileSystem::FileTree::MaxDroppedLeaves;
    const auto& tree = _tree.get();
    return std::min(tree.ServerForgetCount() + tree.GetTrackedLeaves(), MaxForgets);
}

std::size_t DropUnusedMetadataJob::GetWriterPacketsNeeded() const
{
    return RequestForgetMultiJob::PacketsFor(MostForgets());
}

FuseNetworkJob::Message DropUnusedMetadataJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("DropUnusedMetadataJob::ExecuteMain");
    auto& tree = _tree.get();
    const auto limit = MostForgets();
    const auto heldByKernel = tree.DropUnusedLeaves(std::chrono::steady_clock::now());
    if (auto* const notifier = RemoteFileSystem::notifier.load(); notifier != nullptr) {
        notifier->Prune(std::vector<fuse_ino_t>(heldByKernel.begin(), heldByKernel.end()));
    }
    RequestForgetMultiJob::WriteServerForgets(writer, &tree, {}, limit);
    return {};
}

} // namespace FastTransport::TaskQueue
