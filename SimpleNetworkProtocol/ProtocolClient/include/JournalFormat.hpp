#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <string>
#include <vector>

#include "JournalContext.hpp"

// The files of the journal: a SegmentHeader, and from FirstRecord on the records. A record is
// a RecordHeader, the context (Encode), the name of the cache file with the data if there is
// one, and the content. The next one begins at a multiple of 8.
namespace FastTransport::TaskQueue::JournalFormat {

// Raise it whenever the content of a journaled message changes: an old journal
// must not be sent as the new format.
constexpr std::uint64_t Magic = 0x344C4E524A504E53ULL; // "SNPJRNL4"
constexpr std::uint32_t Free = 0;
constexpr std::uint32_t Waiting = 1;
constexpr std::uint32_t Done = 2;
constexpr std::size_t FirstRecord = 128;

constexpr std::size_t Align(std::size_t size) { return (size + 7) & ~std::size_t { 7 }; }

using BootId = std::array<char, 40>;
[[nodiscard]] BootId ReadBootId();

struct SegmentHeader { // NOLINT(altera-struct-pack-align): the layout of the file
    std::uint64_t magic;
    std::uint64_t sequence;
    std::uint64_t client;
    std::uint64_t share;
    BootId boot;
    // Written to the disk in full: good after a reboot.
    std::uint64_t closed;
};

struct RecordHeader { // NOLINT(altera-struct-pack-align): the layout of the file
    // Free: the end of the records.
    std::uint32_t state;
    std::uint32_t contextSize;
    std::uint64_t contentSize;
    std::uint64_t request;
    // The rest of the message, if it is in a cache file.
    std::uint64_t dataOffset;
    std::uint64_t dataSize;
    // Of the cache file's name, which is between the context and the content; 0: none.
    std::uint64_t nameSize;
};

static_assert(sizeof(SegmentHeader) == 80 && sizeof(RecordHeader) == 48);

// Reads past the end give zeros and set Failed.
class Decoder {
public:
    explicit Decoder(std::span<const std::byte> bytes)
        : _bytes(bytes)
    {
    }
    template <class Value>
    Value Get()
    {
        Value value {};
        if (_bytes.size() < sizeof(value)) {
            _failed = true;
            return value;
        }
        std::memcpy(&value, _bytes.data(), sizeof(value));
        _bytes = _bytes.subspan(sizeof(value));
        return value;
    }
    std::string GetString(std::size_t size)
    {
        if (_bytes.size() < size) {
            _failed = true;
            return {};
        }
        std::string value(size, '\0');
        std::memcpy(value.data(), _bytes.data(), size);
        _bytes = _bytes.subspan(size);
        return value;
    }
    [[nodiscard]] bool Failed() const noexcept { return _failed; }

private:
    std::span<const std::byte> _bytes;
    bool _failed = false;
};

[[nodiscard]] std::vector<std::byte> Encode(const JournalContext& context);
// False if `bytes` is not a context.
[[nodiscard]] bool Decode(std::span<const std::byte> bytes, JournalContext& context);

} // namespace FastTransport::TaskQueue::JournalFormat
