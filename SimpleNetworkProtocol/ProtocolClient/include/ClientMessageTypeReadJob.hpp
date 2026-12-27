#pragma once

#include <cstdint>
#include <memory>

#include "MessageTypeReadJob.hpp"

namespace FastTransport::TaskQueue {

class ClientMessageTypeReadJob final : public MessageTypeReadJob {
public:
    ClientMessageTypeReadJob(FastTransport::FileSystem::FileTree& fileTree, Message&& messages)
        : MessageTypeReadJob(fileTree, std::move(messages))
    {
    }

    static std::unique_ptr<ReadNetworkJob> Create(FileTree& fileTree, Message&& messages);

protected:
    [[nodiscard]] std::unique_ptr<ReadNetworkJob> CreateNext(Message&& messages) override;
    bool DispatchSideSpecific(MessageType type, Protocol::MessageReader&& reader, ITaskScheduler& scheduler) override;
    void OnUnknownMessage(std::uint64_t messageId, ITaskScheduler& scheduler) override;
};

} // namespace FastTransport::TaskQueue
