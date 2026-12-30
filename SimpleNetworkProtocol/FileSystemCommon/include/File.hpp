#pragma once

#include <cstddef>
#include <sys/types.h>

#include "IPacket.hpp"

struct stat;

namespace FastTransport::FileSystem {

class File {
private:
    using IPacket = FastTransport::Protocol::IPacket;

public:
    File() = default;
    File(const File& that) = delete;
    File(File&& that) noexcept = default;
    File& operator=(const File& that) = delete;
    File& operator=(File&& that) noexcept = default;
    virtual ~File();

    virtual void Open() = 0;
    virtual void Create() = 0;
    [[nodiscard]] virtual bool IsOpened() const = 0;
    virtual int Close() = 0;
    virtual int Stat(struct stat& stat) = 0;
    virtual IPacket::List Read(IPacket::List& packets, size_t size, off_t offset) = 0;
    // Writes the first `size` bytes of the packets' payloads at `offset`.
    // Returns false if the packets hold fewer than `size` bytes or the write failed.
    [[nodiscard]] virtual bool Write(IPacket::List& packets, size_t size, off_t offset) = 0;
    virtual void Write(IPacket::List&& packets, size_t size, off_t offset) = 0;
};

} // namespace FastTransport::FileSystem
