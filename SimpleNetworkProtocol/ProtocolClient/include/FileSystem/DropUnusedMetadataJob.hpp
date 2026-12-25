#pragma once

#include <cstddef>
#include <functional>
#include <stop_token>

#include "FileTree.hpp"
#include "FuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

// Drops the entries not used for FileTree::GetMetadataLifetime, tells the
// server, and asks the kernel to forget the ones it still holds.
// ClientTaskScheduler runs it now and then.
class DropUnusedMetadataJob : public FuseNetworkJob {
public:
    explicit DropUnusedMetadataJob(FileSystem::FileTree& tree);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;
    [[nodiscard]] std::size_t GetWriterPacketsNeeded() const override;

private:
    [[nodiscard]] std::size_t MostForgets() const;

    std::reference_wrapper<FileSystem::FileTree> _tree;
};

} // namespace FastTransport::TaskQueue
