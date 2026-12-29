#include "NativeFile.hpp"
#include <Tracy.hpp>
#include <cstddef>

#ifdef __linux__
#include <fcntl.h>
#include <string>
#include <sys/stat.h>
#include <sys/uio.h>
#include <system_error>
#include <unistd.h>
#endif

#include <algorithm>
#include <cassert>
#include <cerrno>
#include <climits>
#include <span>
#include <stdexcept>
#include <vector>

#include "IPacket.hpp"
#include "PayloadParts.hpp"

namespace FastTransport::FileSystem {

#ifdef __linux__
namespace {
    // preadv or pwritev, which may do less than asked: continues from where it
    // stopped. `atEnd` is the error if it does nothing.
    template <class Transfer>
    int TransferVectors(Transfer transfer, int atEnd, int file, std::span<iovec> pending, off_t offset)
    {
        while (!pending.empty()) {
            const auto count = static_cast<int>(std::min<size_t>(pending.size(), IOV_MAX));
            const ssize_t done = transfer(file, pending.data(), count, offset);
            if (done < 0) {
                if (errno == EINTR) {
                    continue;
                }
                return errno;
            }
            if (done == 0) {
                return atEnd;
            }
            offset += done;
            auto left = static_cast<size_t>(done);
            while (!pending.empty() && left >= pending.front().iov_len) {
                left -= pending.front().iov_len;
                pending = pending.subspan(1);
            }
            if (left != 0) {
                pending.front().iov_base = static_cast<std::byte*>(pending.front().iov_base) + left; // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
                pending.front().iov_len -= left;
            }
        }
        return 0;
    }

    int WriteVectors(int file, std::span<iovec> pending, off_t offset) { return TransferVectors(pwritev, EIO, file, pending, offset); }
} // namespace
#endif // __linux__

NativeFile::NativeFile(std::filesystem::path name)
    : _name(std::move(name))
{
}

NativeFile::~NativeFile()
{
    if (_file != -1) {
        NativeFile::Close();
    }
}

int NativeFile::GetHandle() const
{
    return _file;
}

void NativeFile::Open()
{
    // Failure (errno set) is reported through IsOpened().
    _file = open(_name.c_str(), O_CLOEXEC); // NOLINT(hicpp-vararg, cppcoreguidelines-pro-type-vararg)
}

void NativeFile::Open(int flags)
{
    // Failure (errno set) is reported through IsOpened().
    _file = open(_name.c_str(), flags | O_CLOEXEC); // NOLINT(hicpp-vararg, cppcoreguidelines-pro-type-vararg, bugprone-signed-bitwise)
}

NativeFile::Range NativeFile::GetFinishedParts(off_t offset, std::size_t size)
{
    const off_t first = offset / WritebackStep;
    const off_t end = (offset + static_cast<off_t>(size)) / WritebackStep;
    return { .offset = first * WritebackStep, .size = (end - first) * WritebackStep };
}

void NativeFile::StartWriteback(off_t offset, std::size_t size) const
{
#ifdef __linux__
    const auto parts = GetFinishedParts(offset, size);
    if (parts.size != 0) {
        const int error = errno;
        (void)sync_file_range(_file, parts.offset, parts.size, SYNC_FILE_RANGE_WRITE);
        errno = error;
    }
#else
    (void)offset;
    (void)size;
#endif // __linux__
}

int NativeFile::Sync(bool dataOnly) const
{
    return (dataOnly ? fdatasync(_file) : fsync(_file)) == 0 ? 0 : errno;
}

int NativeFile::Write(const PayloadParts& data, off_t offset) const
{
    return Write(_file, data, offset);
}

int NativeFile::Write(int file, const PayloadParts& data, off_t offset)
{
#ifdef __linux__
    std::vector<iovec> iovecs;
    iovecs.reserve(data.Get().size());
    for (const auto part : data.Get()) {
        iovecs.push_back({ .iov_base = const_cast<std::byte*>(part.data()), .iov_len = part.size() }); // NOLINT(cppcoreguidelines-pro-type-const-cast): it only reads them
    }
    return WriteVectors(file, iovecs, offset);
#else
    (void)file;
    (void)data;
    (void)offset;
    return ENOSYS;
#endif // __linux__
}

int NativeFile::Read(const std::vector<std::span<std::byte>>& parts, off_t offset) const
{
#ifdef __linux__
    std::vector<iovec> iovecs;
    iovecs.reserve(parts.size());
    for (const auto part : parts) {
        iovecs.push_back({ .iov_base = part.data(), .iov_len = part.size() });
    }
    return TransferVectors(preadv, ENODATA, _file, iovecs, offset);
#else
    (void)parts;
    (void)offset;
    return ENOSYS;
#endif // __linux__
}

int NativeFile::SyncDirectoryEntry() const
{
    struct stat status {};
    if (fstat(_file, &status) != 0) {
        return errno;
    }
    if (status.st_nlink == 0 || S_ISDIR(status.st_mode)) { // NOLINT(bugprone-signed-bitwise)
        return 0;
    }
    // _name is the name at the time of the open.
    std::error_code error;
    const auto path = std::filesystem::read_symlink("/proc/self/fd/" + std::to_string(_file), error);
    if (error) {
        return error.value();
    }
    const int directory = open(path.parent_path().c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC); // NOLINT(hicpp-vararg, cppcoreguidelines-pro-type-vararg, bugprone-signed-bitwise)
    if (directory < 0) {
        // Moved or removed meanwhile, or not readable by the server.
        return errno == ENOENT || errno == EACCES ? 0 : errno;
    }
    // EINVAL: a filesystem that cannot sync directories.
    const int result = fsync(directory) == 0 || errno == EINVAL ? 0 : errno;
    close(directory);
    return result;
}

bool NativeFile::PunchHole(off_t offset, off_t size) const
{
    return fallocate(_file, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, offset, size) == 0; // NOLINT(bugprone-signed-bitwise)
}

void NativeFile::Create()
{
    // Failure (errno set) is reported through IsOpened().
    _file = open(_name.c_str(), O_CREAT | O_RDWR | O_CLOEXEC, S_IRUSR | S_IWUSR); // NOLINT(hicpp-vararg, cppcoreguidelines-pro-type-vararg)
}

bool NativeFile::IsOpened() const
{
    return _file != -1;
}

bool NativeFile::IsOpenForWriting() const
{
    const int flags = fcntl(_file, F_GETFL); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg)
    return flags != -1 && (flags & O_ACCMODE) != O_RDONLY; // NOLINT(bugprone-signed-bitwise)
}

int NativeFile::Close()
{
    assert(_file != -1);
    int result = close(_file); // NOLINT (cppcoreguidelines-pro-type-cstyle-cas
    _file = -1;
    return result;
}

int NativeFile::Stat(struct stat& stat)
{
    assert(_file != -1);
    return fstat(_file, &stat);
}
NativeFile::IPacket::List NativeFile::Read(IPacket::List& packets, std::size_t size, off_t offset)
{
#ifdef __linux__
    if (packets.empty()) {
        throw std::runtime_error("No packets to read into");
    }

    const std::size_t blockSize = packets.front()->GetPayload().size();
    int blocks = static_cast<int>(size / blockSize);
    if (size % blockSize != 0) {
        blocks++;
    }

    std::vector<iovec> iovecs(blocks);
    auto packet = packets.begin();
    for (int i = 0; i < blocks; i++) {
        (*packet)->SetPayloadSize(blockSize);
        iovecs[i].iov_base = (*packet)->GetPayload().data();
        iovecs[i].iov_len = blockSize;
        ++packet;
    }

    ssize_t result = 0;
    {
        ZoneScopedN("NativeFile::preadv");
        result = preadv(_file, iovecs.data(), blocks, offset);
    }
    if (result <= 0) {
        // Error (errno set) or EOF: nothing was read, all packets stay with the caller.
        return {};
    }
    const auto readed = static_cast<std::size_t>(result);

    if (blockSize * packets.size() != readed) {
        auto readPackets = packets.TryGenerate((readed + blockSize - 1) / blockSize);
        if (!readPackets.empty()) {
            readPackets.back()->SetPayloadSize(readed - ((readPackets.size() - 1) * blockSize));
        }
        return readPackets;
    }

#endif // __linux__
    return std::move(packets);
}

bool NativeFile::Write(IPacket::List& packets, size_t size, off_t offset)
{
#ifdef __linux__
    // Each packet contributes its own payload (the last one usually only partly),
    // never more than `size` bytes in total.
    std::vector<iovec> iovecs;
    size_t remaining = size;
    for (auto packet = packets.begin(); packet != packets.end() && remaining != 0; ++packet) {
        const auto payload = (*packet)->GetPayload();
        const size_t length = std::min(payload.size(), remaining);
        iovecs.push_back({ .iov_base = payload.data(), .iov_len = length });
        remaining -= length;
    }
    if (remaining != 0) {
        return false;
    }

    if (const int error = WriteVectors(_file, iovecs, offset); error != 0) {
        errno = error;
        return false;
    }
    return true;
#else
    (void)packets;
    (void)size;
    (void)offset;
    return false;
#endif // __linux__
}

void NativeFile::Write(IPacket::List&& /*packets*/, size_t /*size*/, off_t /*offset*/) // NOLINT(cppcoreguidelines-rvalue-reference-param-not-moved)
{
    throw std::runtime_error("Not implemented");
}

} // namespace FastTransport::FileSystem
