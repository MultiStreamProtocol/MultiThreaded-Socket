#pragma once

#include <memory>
#include <stop_token>

#include "FuseNetworkJob.hpp"

namespace FastTransport::FileSystem {
class FileTree;
class Leaf;
} // namespace FastTransport::FileSystem

namespace FastTransport::TaskQueue {

// Asks for everything in a directory the application has begun to use: names, attributes
// and targets of links. Nobody waits for it. With the answer the client tells itself
// which names there are and which are free.
class RequestDirectoryJob : public FuseNetworkJob {
public:
    explicit RequestDirectoryJob(std::shared_ptr<FileSystem::Leaf> directory);
    // `then` goes to the server after it.
    RequestDirectoryJob(std::shared_ptr<FileSystem::Leaf> directory, std::unique_ptr<FuseNetworkJob> then);
    // For the next directory nobody has opened yet (DirectoryReadAhead), and then for the ones
    // after it; nullptr if there is none.
    static std::unique_ptr<RequestDirectoryJob> CreateAhead(FileSystem::FileTree& tree);
    Message ExecuteMain(std::stop_token stop, Writer& writer) override;

private:
    std::shared_ptr<FileSystem::Leaf> _directory;
    std::unique_ptr<FuseNetworkJob> _then;
    bool _ahead = false;
};

} // namespace FastTransport::TaskQueue
