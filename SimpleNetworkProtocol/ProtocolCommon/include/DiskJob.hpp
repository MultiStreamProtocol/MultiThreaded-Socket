#pragma once

#include <cstdint>
#include <memory>
#include <optional>

#include "Job.hpp"

namespace FastTransport::Containers {
template <class T>
class MultiList;
} // namespace FastTransport::Containers
  //
namespace FastTransport::Protocol {
class IPacket;
} // namespace FastTransport::Protocol

namespace FastTransport::TaskQueue {

class ITaskScheduler;

class DiskJob : public Job {
public:
    using Data = FastTransport::Containers::MultiList<std::unique_ptr<FastTransport::Protocol::IPacket>>;

    void Accept(ITaskScheduler& scheduler, std::unique_ptr<Job>&& job) override;

    // Jobs for the same inode run one after another, on one thread; those for none on
    // any. For writes to one file: the kernel does them one at a time anyway, and the
    // other threads would only spin.
    [[nodiscard]] virtual std::optional<std::uint64_t> GetWrittenInode() const { return std::nullopt; }
    virtual Data ExecuteDisk(ITaskScheduler& scheduler, Data&& free) = 0;
};

} // namespace FastTransport::TaskQueue
