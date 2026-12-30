#include "JournalFormat.hpp"

#include <cstddef>
#include <cstdint>
#include <fstream>
#include <span>
#include <utility>
#include <vector>

#include "FileKind.hpp"
#include "JournalContext.hpp"
#include "RemoteFileHandle.hpp"

namespace FastTransport::TaskQueue::JournalFormat {

namespace {
    class Encoder {
    public:
        explicit Encoder(std::vector<std::byte>& bytes)
            : _bytes(bytes)
        {
        }
        template <class Value>
        void Put(const Value& value) { PutBytes(&value, sizeof(value)); }
        void PutBytes(const void* data, std::size_t size)
        {
            const std::span source(static_cast<const std::byte*>(data), size);
            _bytes.insert(_bytes.end(), source.begin(), source.end());
        }

    private:
        std::vector<std::byte>& _bytes; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    };
} // namespace

BootId ReadBootId()
{
    BootId boot {};
    std::ifstream("/proc/sys/kernel/random/boot_id").read(boot.data(), boot.size() - 1);
    return boot;
}

std::vector<std::byte> Encode(const JournalContext& context)
{
    std::vector<std::byte> bytes;
    Encoder encoder(bytes);
    encoder.Put(static_cast<std::uint32_t>(context.places.size()));
    for (const auto& place : context.places) {
        encoder.Put(place.inode);
        encoder.Put(place.parent);
        encoder.Put(place.kind);
        encoder.Put(static_cast<std::uint32_t>(place.name.size()));
        encoder.PutBytes(place.name.data(), place.name.size());
    }
    encoder.Put(context.file);
    encoder.Put(context.fileInode);
    encoder.Put(context.createdInode);
    encoder.Put(context.createdFile);
    encoder.Put(context.renamedParent);
    encoder.Put(static_cast<std::uint32_t>(context.renamedName.size()));
    encoder.PutBytes(context.renamedName.data(), context.renamedName.size());
    encoder.Put(static_cast<std::uint8_t>(context.renameWaits ? 1 : 0));
    return bytes;
}

bool Decode(std::span<const std::byte> bytes, JournalContext& context)
{
    Decoder decoder(bytes);
    const auto places = decoder.Get<std::uint32_t>();
    for (std::uint32_t i = 0; i < places && !decoder.Failed(); ++i) {
        JournalContext::Place place {};
        place.inode = decoder.Get<std::uint64_t>();
        place.parent = decoder.Get<std::uint64_t>();
        place.kind = decoder.Get<FileKind>();
        place.name = decoder.GetString(decoder.Get<std::uint32_t>());
        context.places.push_back(std::move(place));
    }
    context.file = decoder.Get<FileSystem::RemoteFileId>();
    context.fileInode = decoder.Get<std::uint64_t>();
    context.createdInode = decoder.Get<std::uint64_t>();
    context.createdFile = decoder.Get<FileSystem::RemoteFileId>();
    context.renamedParent = decoder.Get<std::uint64_t>();
    context.renamedName = decoder.GetString(decoder.Get<std::uint32_t>());
    context.renameWaits = decoder.Get<std::uint8_t>() != 0;
    return !decoder.Failed();
}

} // namespace FastTransport::TaskQueue::JournalFormat
