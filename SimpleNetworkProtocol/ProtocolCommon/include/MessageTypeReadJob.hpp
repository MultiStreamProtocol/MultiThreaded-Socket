#pragma once

#include <cstdint>

#include "FileTree.hpp"
#include "MessageType.hpp"
#include "ReadNetworkJob.hpp"

namespace FastTransport::Protocol {
class MessageReader;
} // namespace FastTransport::Protocol

namespace FastTransport::TaskQueue {

// Base dispatcher. Takes the messages off the network and passes each with its
// type to DispatchSideSpecific, which the per-side subclasses override. A
// message without a sensible number of packets or without a type closes the
// connection, one of an unknown type is skipped. The static Create method is
// intentionally absent on this class — main_server.cpp uses
// ServerMessageTypeReadJob::Create, main_client.cpp uses
// ClientMessageTypeReadJob::Create.
class MessageTypeReadJob : public ReadNetworkJob {
protected:
    using FileTree = FastTransport::FileSystem::FileTree;

public:
    // Of one message. Both schedulers write at most 1100, and the free receive
    // packets must suffice for a message this long (PacketPools::DefaultRecv).
    static constexpr std::uint32_t MaxMessagePackets = 4096;

    MessageTypeReadJob(FastTransport::FileSystem::FileTree& fileTree, Message&& messages);

    void ExecuteReadNetwork(std::stop_token stop, ITaskScheduler& scheduler, IConnection& connection) override;

protected:
    [[nodiscard]] FastTransport::FileSystem::FileTree& GetFileTree() noexcept { return _fileTree; }
    // Subclass returns a fresh ReadNetworkJob that continues reading from the
    // same connection. Used to re-arm the read loop after the current message
    // is dispatched.
    [[nodiscard]] virtual std::unique_ptr<ReadNetworkJob> CreateNext(Message&& messages) = 0;
    // Handle a side-specific message. Returns true if handled, false if the
    // type is unknown for this side: then the reader is left as it was, and the
    // message is logged and skipped.
    virtual bool DispatchSideSpecific(MessageType type, Protocol::MessageReader&& reader, ITaskScheduler& scheduler) = 0;
    // A message with this ID (MessageReader::GetId) was skipped, before the next
    // one is read.
    virtual void OnUnknownMessage(std::uint64_t /*messageId*/, ITaskScheduler& /*scheduler*/) { }

private:
    // False if it has no type: then nobody can tell what was sent.
    [[nodiscard]] bool Dispatch(Message&& message, ITaskScheduler& scheduler, IConnection& connection);
    // The messages that came before their turn (IConnection::Recv) are dispatched, the rest
    // goes to _messages. False as from Dispatch.
    [[nodiscard]] bool Accept(Message&& received, ITaskScheduler& scheduler, IConnection& connection);

    std::reference_wrapper<FastTransport::FileSystem::FileTree> _fileTree;
    Message _messages;
};

} // namespace FastTransport::TaskQueue
