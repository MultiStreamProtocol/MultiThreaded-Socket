#pragma once

#include <cstddef>
#include <filesystem>
#include <memory>
#include <span>
#include <vector>

#include "File.hpp"
#include "IPacket.hpp"
#include "PayloadParts.hpp"

namespace FastTransport::FileSystem {

class NativeFile : public File {
    using IPacket = FastTransport::Protocol::IPacket;
    using PayloadParts = FastTransport::Protocol::PayloadParts;

public:
    using Ptr = std::shared_ptr<NativeFile>;

    explicit NativeFile(std::filesystem::path name);
    ~NativeFile() override;
    NativeFile(const NativeFile&) = delete;
    NativeFile(NativeFile&&) = default;
    NativeFile& operator=(const NativeFile&) = delete;
    NativeFile& operator=(NativeFile&&) = default;

    [[nodiscard]] int GetHandle() const;
    [[nodiscard]] const std::filesystem::path& GetPath() const noexcept { return _name; }
    void Open() override;
    // Opens with these open(2) flags (O_ACCMODE, O_TRUNC, ...); O_CLOEXEC is added.
    void Open(int flags);
    void Create() override;
    [[nodiscard]] bool IsOpened() const override;
    [[nodiscard]] bool IsOpenForWriting() const;
    int Close() override;
    int Stat(struct stat& stat) override;
    IPacket::List Read(IPacket::List& packets, std::size_t size, off_t offset) override;
    [[nodiscard]] bool Write(IPacket::List& packets, size_t size, off_t offset) override;
    void Write(IPacket::List&& packets, size_t size, off_t offset) override;
    // Writes all of `data` at `offset`. Returns 0 or an errno.
    [[nodiscard]] int Write(const PayloadParts& data, off_t offset) const;
    // The same for any open file.
    [[nodiscard]] static int Write(int file, const PayloadParts& data, off_t offset);
    // Fills `parts` with what is at `offset`. Returns 0 or an errno; ENODATA if the
    // file ends before.
    [[nodiscard]] int Read(const std::vector<std::span<std::byte>>& parts, off_t offset) const;
    // fsync, or fdatasync. Returns 0 or an errno.
    [[nodiscard]] int Sync(bool dataOnly) const;
    // Syncs the directory that holds the file's name now: without its entry a
    // new or renamed file is lost with the server's power, data and all. Returns
    // 0 or an errno; 0 also if there is no such directory (an unlinked file).
    [[nodiscard]] int SyncDirectoryEntry() const;
    // Frees the space of these bytes; they read as zeros, the size stays.
    // False (errno set) if the filesystem cannot.
    [[nodiscard]] bool PunchHole(off_t offset, off_t size) const;

private:
    std::filesystem::path _name;
    int _file { -1 };
};

} // namespace FastTransport::FileSystem
