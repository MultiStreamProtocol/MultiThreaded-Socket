#include "SharedPackets.hpp"

#include <cassert>
#include <cstddef>
#include <memory>
#include <mutex>
#include <stop_token>
#include <utility>

#include "IPacket.hpp"
#include "SendPool.hpp"

namespace FastTransport::Protocol {

SharedPackets::SharedPackets(std::shared_ptr<SendPool> pool, const IPacket::List& packets, std::size_t offset, std::size_t size)
    : _pool(std::move(pool))
    , _data(packets, offset, size)
    , _packets(packets.size())
{
}

SharedPackets::~SharedPackets()
{
    IPacket::List free;
    for (auto& packet : _packets) {
        if (packet != nullptr) {
            free.push_back(std::move(packet));
        }
    }
    _pool->GiveBack(std::move(free));
}

void SharedPackets::Return(IPacket::Ptr&& packet)
{
    // Maybe the last one that holds it.
    const auto [shared, index] = packet->TakeShared();
    const std::scoped_lock lock(shared->_mutex);
    assert(shared->_packets.at(index) == nullptr);
    shared->_packets.at(index) = std::move(packet);
    if (++shared->_back == shared->_packets.size()) {
        shared->_allBack.notify_all();
    }
}

IPacket::List SharedPackets::TakeAgain(const Ptr& shared, const std::stop_token& stop)
{
    IPacket::List message;
    std::unique_lock lock(shared->_mutex);
    if (!shared->_allBack.wait(lock, stop, [&shared] { return shared->_back == shared->_packets.size(); })) {
        return message;
    }
    shared->_back = 0;
    for (std::size_t index = 0; index < shared->_packets.size(); ++index) {
        auto packet = std::move(shared->_packets.at(index));
        packet->SetShared(shared, index);
        message.push_back(std::move(packet));
    }
    return message;
}

} // namespace FastTransport::Protocol
