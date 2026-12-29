#include "MessageWriter.hpp"
#include <Tracy.hpp>

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <span>
#include <sys/stat.h>
#include <utility>
#include <vector>

#include "IPacket.hpp"

namespace FastTransport::Protocol {

MessageWriter::MessageWriter(IPacket::List&& packets)
    : _packets(std::move(packets))
    , _packet(_packets.begin())
{
    // The writer treats every packet under its iterator (`_packet`) as if it
    // has its full buffer to write into. Callers can hand
    // us packets that arrived with a shorter `payload_size` stored in the
    // header (e.g. the trailing short-read packet from a previous response was
    // returned to the free pool without a reset). Normalise here so the
    // invariant `_offset <= GetPayload().size()` holds for every packet we
    // iterate over.
    NormalizeCurrentPacket();
}

void MessageWriter::NormalizeCurrentPacket()
{
    if (_packet != _packets.end()) {
        (*_packet)->SetPayloadSize((*_packet)->GetCapacity());
    }
}

MessageWriter::MessageWriter(MessageWriter&&) noexcept = default;

MessageWriter::~MessageWriter() = default;

MessageWriter& MessageWriter::operator=(MessageWriter&&) noexcept = default;

MessageWriter& MessageWriter::operator<<(IPacket::List&& packets) // NOLINT(fuchsia-overloaded-operator)
{
    ZoneScopedN("MessageWriter::operator<<(List)");
    operator<<(packets.size());
    EndPacket();

    IPacket::List freePackets;
    assert(_packet != _packets.end());

    _packet++;

    {
        ZoneScopedN("MessageWriter::SpliceTail");
        freePackets.splice(_packets, _packet, _packets.end());
    }

    _writedPacketNumber += packets.size();
    {
        ZoneScopedN("MessageWriter::SpliceData");
        _packets.splice(std::move(packets));
    }
    _packet = _packets.end();
    _packet--;
    {
        ZoneScopedN("MessageWriter::SpliceFree");
        _packets.splice(std::move(freePackets));
    }
    _packet++;
    NormalizeCurrentPacket();

    _offset = 0;

    return *this;
}

MessageWriter& MessageWriter::operator<<(const std::filesystem::path& path) // NOLINT(fuchsia-overloaded-operator)
{
    operator<<(path.u8string());
    return *this;
}

MessageWriter& MessageWriter::write(const void* data, std::size_t size)
{
    auto src = std::span(static_cast<const std::byte*>(data), size);
    while (!src.empty()) {
        IPacket* packet = &GetPacket();
        if (_offset == packet->GetPayload().size()) {
            packet = &GetNextPacket();
        }

        const auto writeSize = std::min(src.size(), packet->GetPayload().size() - _offset);
        std::memcpy(packet->GetPayload().subspan(_offset).data(), src.data(), writeSize);
        _offset += writeSize;
        src = src.subspan(writeSize);
    }

    return *this;
}

std::vector<std::span<std::byte>> MessageWriter::Reserve(std::size_t size)
{
    std::vector<std::span<std::byte>> parts;
    while (size != 0) {
        IPacket* packet = &GetPacket();
        if (_offset == packet->GetPayload().size()) {
            packet = &GetNextPacket();
        }
        const auto free = packet->GetPayload().subspan(_offset);
        parts.push_back(free.first(std::min(size, free.size())));
        _offset += parts.back().size();
        size -= parts.back().size();
    }
    return parts;
}

void MessageWriter::EndPacket()
{
    GetPacket().SetPayloadSize(_offset);
}

void MessageWriter::Accept(std::size_t offset, std::size_t size)
{
    assert(_packet == _packets.begin() && _offset == offset);
    while (size != 0) {
        if (_offset == GetPacket().GetPayload().size()) {
            (void)GetNextPacket();
        }
        const auto accepted = std::min(size, GetPacket().GetPayload().size() - _offset);
        _offset += accepted;
        size -= accepted;
    }
}

MessageWriter& MessageWriter::flush()
{
    return *this;
}

IPacket::List MessageWriter::GetPackets()
{
    return std::move(_packets);
}

IPacket::List MessageWriter::GetWritedPackets()
{
    IPacket::List writedPackets;

    if (_packet == _packets.begin() && _offset == HeaderSize) {
        return writedPackets;
    }

    if (_offset == 0 && _packet != _packets.begin()) {
        _packet--;
    } else {
        EndPacket();
    }

    assert(_packet != _packets.end());
    std::memcpy(_packets.front()->GetPayload().data(), &_writedPacketNumber, sizeof(_writedPacketNumber));
    std::memcpy(_packets.front()->GetPayload().subspan(sizeof(_writedPacketNumber)).data(), &_id, sizeof(_id));
    _packet++;
    writedPackets.splice(_packets, _packets.begin(), _packet);
    return writedPackets;
}

std::uint64_t MessageWriter::ReadId(IPacket& first)
{
    std::uint64_t messageId = 0;
    std::memcpy(&messageId, first.GetPayload().subspan(sizeof(_writedPacketNumber)).data(), sizeof(messageId));
    return messageId;
}

void MessageWriter::WriteId(IPacket& first, std::uint64_t messageId)
{
    std::memcpy(first.GetPayload().subspan(sizeof(_writedPacketNumber)).data(), &messageId, sizeof(messageId));
}

std::vector<std::byte> MessageWriter::CopyWritten()
{
    std::vector<std::byte> content(GetWrittenSize());
    CopyWritten(content);
    return content;
}

std::size_t MessageWriter::GetWrittenSize()
{
    std::size_t size = 0;
    for (auto packet = _packets.begin(); packet != _packet; ++packet) {
        size += (*packet)->GetPayload().size();
    }
    return size + _offset - HeaderSize;
}

void MessageWriter::CopyWritten(std::span<std::byte> content)
{
    std::size_t begin = HeaderSize;
    for (auto packet = _packets.begin();; ++packet) {
        const bool last = packet == _packet;
        const auto payload = (*packet)->GetPayload();
        const auto written = payload.subspan(begin, std::min((last ? _offset : payload.size()) - begin, content.size()));
        std::ranges::copy(written, content.begin());
        content = content.subspan(written.size());
        begin = 0;
        if (last || content.empty()) {
            return;
        }
    }
}

std::size_t MessageWriter::GetPayloadSize()
{
    return GetPacket().GetCapacity();
}

IPacket::List MessageWriter::GetDataPackets(std::size_t size)
{
    ZoneScopedN("MessageWriter::GetDataPackets");
    IPacket::List freePackets;
    auto begin = _packet;
    assert(begin != _packets.end());
    begin++;
    {
        ZoneScopedN("GetDataPackets::SpliceTail");
        freePackets.splice(_packets, begin, _packets.end());
    }

    IPacket::List result;
    {
        ZoneScopedN("GetDataPackets::TryGenerate");
        result = freePackets.TryGenerate(size);
    }

    {
        ZoneScopedN("GetDataPackets::SpliceBack");
        _packets.splice(std::move(freePackets));
    }

    // Callers (ResponseReadFileJob) compute available capacity as
    // `result.size() * result.front()->GetPayload().size()` and assert against
    // it. The header-stored payload size on a "free" packet should always be
    // its capacity, but stale values can leak in from any path that returns
    // a packet to the send pool without resetting. Normalise here so the
    // contract — "data packets are empty and full-sized" — holds.
    for (auto& packet : result) {
        packet->SetPayloadSize(packet->GetCapacity());
    }

    return result;
}
void MessageWriter::AddFreePackets(IPacket::List&& freePackets)
{
    _packets.splice(std::move(freePackets));
}

IPacket& MessageWriter::GetPacket()
{
    return **_packet;
}

IPacket& MessageWriter::GetNextPacket()
{
    _writedPacketNumber++;
    _packet++;
    assert(_packet != _packets.end());

    _offset = 0;
    NormalizeCurrentPacket();

    return **_packet;
}

} // namespace FastTransport::Protocol
