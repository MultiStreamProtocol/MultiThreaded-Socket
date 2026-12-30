#pragma once

#include <cstddef>
#include <stop_token>

#include "DirectoryLimits.hpp"
#include "ResponseFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

// Sends what is in a directory in the order of the names, so many after the last one the
// client has. Nothing if it does not want a part and that is not all, or if the directory is
// too large. Without what is mounted there.
class ResponseDirectoryJob : public ResponseFuseNetworkJob {
public:
    static constexpr std::size_t MaxEntries = MaxDirectoryEntries;
    static constexpr std::size_t MaxNames = MaxPartedDirectoryEntries;
    static constexpr std::size_t MaxSize = std::size_t { 256 } * 1024;

    Message ExecuteResponse(std::stop_token stop, Writer& writer, FileTree& fileTree) override;
};

} // namespace FastTransport::TaskQueue
