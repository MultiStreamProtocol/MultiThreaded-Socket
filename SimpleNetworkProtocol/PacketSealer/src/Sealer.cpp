#include "Sealer.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <lz4.h>
#include <memory>
#include <optional>
#include <span>
#include <utility>

#include "FrameCipher.hpp"
#include "IPacket.hpp"
#include "PacketStream.hpp"
#include "PayloadParts.hpp"
#include "PayloadSize.hpp"
#include "SealedFrame.hpp"
#include "SessionKeys.hpp"

namespace FastTransport::Protocol {

Sealer::Sealer(std::shared_ptr<SentKeys> keys)
    : _keys(std::move(keys))
    , _encrypted(FrameCipher::BufferSize)
    , _gathered(FrameHeader::MaxPlainSize)
    , _compressed(FrameHeader::MaxPlainSize)
    , _lz4State((static_cast<std::size_t>(LZ4_sizeofState()) + sizeof(std::uint64_t) - 1) / sizeof(std::uint64_t))
{
}

template <class Add>
void Sealer::SplitIntoFrames(const PayloadParts& plain, std::span<const std::size_t> ends, const Add& add)
{
    std::size_t position = 0;
    std::size_t gathered = 0;
    const auto flush = [&](bool endsPacket) { add(Frame { .size = static_cast<std::uint32_t>(std::exchange(gathered, 0)), .endsPacket = endsPacket }); };
    for (const auto part : plain.Get()) {
        const bool whole = part.size() >= LeastWholePart;
        if (whole && gathered != 0) {
            flush(false);
        }
        position += part.size();
        gathered += part.size();
        while (gathered >= FrameHeader::MaxPlainSize) {
            add(Frame { .size = FrameHeader::MaxPlainSize, .endsPacket = false });
            gathered -= FrameHeader::MaxPlainSize;
        }
        // Several at one place: empty packets.
        for (; !ends.empty() && ends.front() <= position; ends = ends.subspan(1)) {
            flush(true);
        }
        if (whole && gathered != 0) {
            flush(false);
        }
    }
    // Data of no bytes has a frame too: that it is empty is protected like the rest.
    if (gathered != 0 || plain.Size() == 0) {
        flush(false);
    }
}

std::size_t Sealer::CountPackets(const PayloadParts& plain, std::span<const std::size_t> ends, std::size_t payloadSize, std::size_t reserved)
{
    std::size_t size = reserved + plain.Size();
    SplitIntoFrames(plain, ends, [&size](const Frame& /*frame*/) { size += FrameHeader::Overhead; });
    return Protocol::CountPackets(size, payloadSize);
}

std::optional<IPacket::List> Sealer::Seal(const PayloadParts& plain, std::span<const std::size_t> ends, const MessageContext& context, IPacket::List& free, Acceleration acceleration, std::size_t reserved)
{
    if (free.empty()) {
        return std::nullopt;
    }
    const std::size_t needed = CountPackets(plain, ends, free.front()->GetCapacity(), reserved);
    if (free.size() < needed) {
        return std::nullopt;
    }
    _frames.clear();
    SplitIntoFrames(plain, ends, [this](const Frame& frame) { _frames.push_back(frame); });

    const auto [first, keys] = _keys->Take(_frames.size());
    FrameCipher cipher(keys, _encrypted);
    PartsReader reader(plain);
    PacketFiller filler(free.TryGenerate(needed), reserved);
    for (std::uint32_t index = 0; index < _frames.size(); ++index) {
        const auto [size, endsPacket] = _frames[index];
        FrameHeader header { .number = first + index, .storedSize = size, .plainSize = size, .codec = Codec::None, .endsPacket = endsPacket };

        std::span<const std::byte> piece;
        if (acceleration != NoCompression && size >= LeastToCompress) {
            piece = Gather(reader, size);
            if (const auto compressed = Compress(piece, acceleration); !compressed.empty()) {
                piece = compressed;
                header.storedSize = static_cast<std::uint32_t>(compressed.size());
                header.codec = Codec::Lz4;
            } else {
                // The rest of the message is most likely the same kind of data.
                acceleration = NoCompression;
            }
        }

        filler.Write(header.ToBytes());
        cipher.Begin(header.number, header.Authenticate(context, index, index + 1 == _frames.size()));
        for (std::size_t left = header.storedSize; left != 0;) {
            const auto input = piece.empty() ? reader.GetNext() : piece;
            const auto output = filler.GetNext();
            const std::size_t taken = std::min({ left, input.size(), output.size() });
            cipher.UpdatePastCache(input.first(taken), output.first(taken));
            filler.Advance(taken);
            left -= taken;
            if (piece.empty()) {
                reader.Skip(taken);
            } else {
                piece = piece.subspan(taken);
            }
        }
        filler.Write(cipher.FinishSealed());
    }
    return filler.Finish(free);
}

std::span<const std::byte> Sealer::Gather(PartsReader& reader, std::size_t size)
{
    if (const auto next = reader.GetNext(); next.size() >= size) {
        reader.Skip(size);
        return next.first(size);
    }
    const auto gathered = std::span(_gathered).first(size);
    // There are as many: the frames were made from these parts.
    (void)reader.Read(gathered);
    return gathered;
}

std::span<const std::byte> Sealer::Compress(std::span<const std::byte> plain, Acceleration acceleration)
{
    // Less than a sixteenth is not worth the work of the other side.
    const std::size_t most = plain.size() - (plain.size() / 16);
    // NOLINTBEGIN(cppcoreguidelines-pro-type-reinterpret-cast)
    const int size = LZ4_compress_fast_extState(_lz4State.data(), reinterpret_cast<const char*>(plain.data()), reinterpret_cast<char*>(_compressed.data()),
        static_cast<int>(plain.size()), static_cast<int>(most), acceleration);
    // NOLINTEND(cppcoreguidelines-pro-type-reinterpret-cast)
    return std::span(_compressed).first(static_cast<std::size_t>(std::max(size, 0)));
}

} // namespace FastTransport::Protocol
