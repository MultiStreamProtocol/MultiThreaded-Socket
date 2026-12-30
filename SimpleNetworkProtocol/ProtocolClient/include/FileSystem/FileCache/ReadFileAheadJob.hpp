#pragma once

#include <cstdint>
#include <memory>
#include <stop_token>

#include "CacheTreeJob.hpp"

namespace FastTransport::FileSystem {
class Leaf;
} // namespace FastTransport::FileSystem

namespace FastTransport::TaskQueue {

// Asks for the data of a small file the application will probably open next
// (FileReadAhead), unless it is there or on its way.
class ReadFileAheadJob : public CacheTreeJob {
public:
    explicit ReadFileAheadJob(std::shared_ptr<FileSystem::Leaf> leaf);

    void ExecuteCachedTree(ITaskScheduler& scheduler, std::stop_token stop, FileTree& tree) override;
    [[nodiscard]] std::uint64_t GetInode() const noexcept override;

private:
    std::shared_ptr<FileSystem::Leaf> _leaf;
};

} // namespace FastTransport::TaskQueue
