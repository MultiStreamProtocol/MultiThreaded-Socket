#pragma once

#include <condition_variable>
#include <cstddef>
#include <memory>
#include <mutex>
#include <stop_token>
#include <vector>

#include "IPacket.hpp"
#include "PayloadParts.hpp"

namespace FastTransport::Protocol {

class SendPool;

// Packets of a message whose data is needed for more than sending it, so that
// nobody has to copy it. The connection owns the packets while it sends them, and
// then gives them back here (SendPool::GiveBack). They are free again once nobody
// holds this either: each packet that is away refers to it, so the last one that
// comes back and the last reader decide.
class SharedPackets {
public:
    using Ptr = std::shared_ptr<SharedPackets>;

    // Made by SendPool::Share.
    SharedPackets(std::shared_ptr<SendPool> pool, const IPacket::List& packets, std::size_t offset, std::size_t size);
    SharedPackets(const SharedPackets&) = delete;
    SharedPackets(SharedPackets&&) = delete;
    SharedPackets& operator=(const SharedPackets&) = delete;
    SharedPackets& operator=(SharedPackets&&) = delete;
    ~SharedPackets();

    // For any thread. Nobody may change these bytes.
    [[nodiscard]] const PayloadParts& GetData() const noexcept { return _data; }

    static void Return(IPacket::Ptr&& packet);
    // The same message, to be sent once more. Waits until the connection has
    // given all of it back; empty if `stop` comes first.
    [[nodiscard]] static IPacket::List TakeAgain(const Ptr& shared, const std::stop_token& stop);

private:
    std::shared_ptr<SendPool> _pool;
    PayloadParts _data;

    std::mutex _mutex;
    std::condition_variable_any _allBack;
    // In the order of the message; null for those that are away.
    std::vector<IPacket::Ptr> _packets;
    std::size_t _back = 0;
};

} // namespace FastTransport::Protocol
