#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <string>
#include <vector>

#include "Concepts.hpp"
#include "IPacket.hpp"
#include "MessageWriter.hpp"
#include "PayloadParts.hpp"

namespace FastTransport::Protocol {

// The other side wrote the message, so no length in it is trusted. A read past
// the end gives zeros, a string or vector longer than the rest of the message is
// empty, and the message is bad from then on: all later reads give zeros too. A
// job must ask IsBad after its last field and before it changes anything.
class MessageReader final {
public:
    MessageReader() = default;
    explicit MessageReader(IPacket::List&& packets);

    MessageReader& read(void* data, std::size_t size);

    template <trivial T>
    MessageReader& operator>>(T& trivial); // NOLINT(fuchsia-overloaded-operator)
    MessageReader& operator>>(IPacket::List& packets); // NOLINT(fuchsia-overloaded-operator)

    template <class T>
    MessageReader& operator>>(std::basic_string<T>& string); // NOLINT(fuchsia-overloaded-operator)
    MessageReader& operator>>(std::filesystem::path& path); // NOLINT(fuchsia-overloaded-operator)
                                                            //
    template <class T>
    MessageReader& operator>>(std::vector<T>& data); // NOLINT(fuchsia-overloaded-operator)

    // What `operator>>` of a vector would copy, where it lies: good as long as the
    // packets are here. Less than was written if packets are missing; the message
    // is bad then.
    [[nodiscard]] PayloadParts ReadParts();

    // Something was read that is not in the message.
    [[nodiscard]] bool IsBad() const noexcept { return _bad; }

    // Back to the first field, `offset` bytes after the header. The fields can be read again, up
    // to packets that were taken out, but the message is bad: a job that runs again refuses it.
    void Refuse(std::size_t offset) noexcept;

    // See MessageWriter::HeaderSize. 0 without a message.
    [[nodiscard]] std::uint64_t GetId() const noexcept { return _id & ~MessageWriter::FlagBits; }
    [[nodiscard]] bool Overtakes() const noexcept { return (_id & MessageWriter::OvertakesBit) != 0; }
    [[nodiscard]] bool IsHurried() const noexcept { return (_id & MessageWriter::HurriedBit) != 0; }
    [[nodiscard]] bool IsRepeated() const noexcept { return (_id & MessageWriter::RepeatedBit) != 0; }

    // Nothing can be read after it.
    [[nodiscard]] IPacket::List GetPackets();

private:
    IPacket& GetPacket();
    // Only if _ahead > 1.
    void GoToNextPacket();
    void ReadAcrossPackets(void* data, std::size_t size);
    // Whether so many elements are left. The message is bad if not.
    [[nodiscard]] bool CheckLeft(std::uint64_t count, std::size_t elementSize);
    void Fail() noexcept;

    IPacket::List _packets;
    IPacket::List::Iterator _packet;
    // Packets from _packet on that may be read. Counted, because an iterator does
    // not know the end of a list that was moved. 0 once the message is bad.
    std::size_t _ahead { 0 };
    std::uint64_t _id { 0 };
    std::size_t _offset { MessageWriter::HeaderSize };
    bool _bad { false };
};

template <trivial T>
MessageReader& MessageReader::operator>>(T& trivial) // NOLINT(fuchsia-overloaded-operator)
{
    return read(reinterpret_cast<std::byte*>(&trivial), sizeof(T)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, bugprone-sizeof-expression, bugprone-multi-level-implicit-pointer-conversion)
}

template <class T>
MessageReader& MessageReader::operator>>(std::basic_string<T>& string) // NOLINT(fuchsia-overloaded-operator)
{
    static_assert(sizeof(std::uint64_t) == sizeof(typename std::basic_string<T>::size_type));
    std::uint64_t size = 0;
    operator>>(size);
    if (!CheckLeft(size, sizeof(T))) {
        string.clear();
        return *this;
    }
    string.resize(size);
    read(string.data(), size * sizeof(T));

    return *this;
}

template <class T>
MessageReader& MessageReader::operator>>(std::vector<T>& data) // NOLINT(fuchsia-overloaded-operator)
{
    static_assert(sizeof(std::int64_t) == sizeof(typename std::basic_string<T>::size_type));
    std::uint64_t size = 0;
    operator>>(size);
    if (!CheckLeft(size, sizeof(T))) {
        data.clear();
        return *this;
    }
    data.resize(size);
    read(data.data(), size * sizeof(T));
    return *this;
}

} // namespace FastTransport::Protocol
