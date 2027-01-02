#include "SendPool.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <functional>
#include <memory>
#include <stop_token>
#include <utility>

#include "IPacket.hpp"
#include "SharedPackets.hpp"

namespace FastTransport::Protocol {

IPacket::List SendPool::TakeAll()
{
    return _packets.TakeAll();
}

IPacket::List SendPool::WaitAndTakeAll(const std::stop_token& stop, const std::function<bool()>& giveUp)
{
    return _packets.Wait(stop, giveUp) ? TakeAll() : IPacket::List();
}

IPacket::List SendPool::Take(const std::stop_token& stop, std::size_t least, std::size_t most, std::size_t leave, std::chrono::milliseconds patience)
{
    return _packets.WaitAndTake(stop, least, most, leave, patience);
}

void SendPool::GiveBack(IPacket::List&& packets) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    if (std::any_of(packets.begin(), packets.end(), [](const auto& packet) { return packet->IsShared(); })) { // NOLINT(boost-use-ranges, modernize-use-ranges, llvm-use-ranges): the iterators of MultiList are not enough for them
        IPacket::List free;
        for (auto& packet : packets) {
            if (packet->IsShared()) {
                SharedPackets::Return(std::move(packet));
            } else {
                free.push_back(std::move(packet));
            }
        }
        packets = std::move(free);
    }
    if (packets.empty()) {
        return;
    }
    for (auto& packet : packets) {
        packet->SetWholePayload();
    }
    if (const auto payloadSize = packets.front()->GetCapacity(); payloadSize != GetPayloadSize()) {
        _payloadSize.store(payloadSize, std::memory_order_relaxed);
    }
    _packets.GiveBack(std::move(packets));
}

std::shared_ptr<SharedPackets> SendPool::Share(IPacket::List& packets, std::size_t offset, std::size_t size)
{
    auto shared = std::make_shared<SharedPackets>(shared_from_this(), packets, offset, size);
    std::size_t index = 0;
    for (auto& packet : packets) {
        // Writes its size there now: later others read the packet while it is sent.
        (void)packet->GetHeader();
        packet->SetShared(shared, index++);
    }
    return shared;
}

} // namespace FastTransport::Protocol
