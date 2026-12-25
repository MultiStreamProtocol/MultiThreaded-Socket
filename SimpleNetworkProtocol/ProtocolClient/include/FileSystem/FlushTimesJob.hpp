#pragma once

#include <cstddef>
#include <stop_token>

#include "FuseNetworkJob.hpp"

namespace FastTransport::FileSystem {
class FileTree;
} // namespace FastTransport::FileSystem

namespace FastTransport::TaskQueue {

// Sends the file times set on the client only (ClientMetadata::SetTimesLocally) to the
// server, for all files in one RequestSetTimes message. Scheduled by a timer
// and before the requests that must see them on the server: forget, unlink,
// rename. Runs on the main queue, in order with those requests.
class FlushTimesJob : public FuseNetworkJob {
public:
    explicit FlushTimesJob(FileSystem::FileTree& tree);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

    [[nodiscard]] std::size_t GetWriterPacketsNeeded() const override;

    // One message's worth, far more than the files written between two
    // flushes; the rest goes in the next one.
    static constexpr std::size_t MaxFiles = 30000;

private:
    FileSystem::FileTree& _tree; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
};

} // namespace FastTransport::TaskQueue
