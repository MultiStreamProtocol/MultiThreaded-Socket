#pragma once

#include <algorithm>
#include <cstddef>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include "FileSystem/RequestWriteJob.hpp"
#include "IPacket.hpp"
#include "PayloadParts.hpp"
#include "SendPool.hpp"
#include "SharedPackets.hpp"
#include "TestPacketSize.hpp"
#include "UDPQueue.hpp"

namespace FastTransport::Test {

// Free ones, as a pool gives them.
inline Protocol::IPacket::List MakeFreePackets(std::size_t count)
{
    Protocol::SendPool pool;
    pool.GiveBack(FastTransport::Test::CreateBuffers(count));
    return pool.TakeAll();
}

inline std::vector<std::byte> ToVector(const Protocol::PayloadParts& parts)
{
    std::vector<std::byte> bytes;
    for (const auto part : parts.Get()) {
        bytes.insert(bytes.end(), part.begin(), part.end());
    }
    return bytes;
}

// The data of a write as FuseWriteBuf makes it, with packets of its own.
inline TaskQueue::RequestWriteJob::Data MakeWriteData(std::span<const std::byte> bytes)
{
    using Job = TaskQueue::RequestWriteJob;
    auto packets = MakeFreePackets(Job::PacketsFor(bytes.size(), PayloadSize()));
    Job::LayOut(packets, bytes.size());
    std::size_t offset = Job::DataOffset;
    std::span<const std::byte> left = bytes;
    for (auto& packet : packets) {
        const auto payload = packet->GetPayload().subspan(offset);
        const auto part = left.first(std::min(left.size(), payload.size()));
        std::ranges::copy(part, payload.begin());
        left = left.subspan(part.size());
        offset = 0;
    }
    return Job::Prepare(*std::make_shared<Protocol::SendPool>(), std::move(packets), bytes.size());
}

inline TaskQueue::RequestWriteJob::Data MakeWriteData(std::size_t size)
{
    return MakeWriteData(std::vector<std::byte>(size));
}

// Only the data: it holds the packets.
inline Protocol::SharedPackets::Ptr MakeSharedData(std::span<const std::byte> bytes)
{
    auto data = MakeWriteData(bytes);
    const auto pool = std::make_shared<Protocol::SendPool>();
    pool->GiveBack(std::move(data.packets));
    return data.shared;
}

} // namespace FastTransport::Test
