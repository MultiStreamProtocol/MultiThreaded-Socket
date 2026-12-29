#pragma once

#include <climits>
#include <cstddef>
#include <cstring>
#include <optional>
#include <span>
#include <vector>

#include <sys/uio.h>

#include <fuse3/fuse_lowlevel.h>

namespace FastTransport::FileSystem::FileCache {

// fuse_reply_iov sends the reply header plus the data iovecs in a single writev,
// so the data may use at most IOV_MAX - 1 entries.
inline constexpr std::size_t MaxReplyIovCount = IOV_MAX - 1;

// Build iovecs that point straight at the memory buffers of `bufvec`, honouring its
// idx/off cursor. Returns nullopt when a buffer is fd-backed or the reply needs more
// than MaxReplyIovCount entries: such a bufvec has to go through fuse_reply_data.
[[nodiscard]] inline std::optional<std::vector<iovec>> BuildReplyIov(const fuse_bufvec* bufvec)
{
    std::vector<iovec> iov;
    if (bufvec == nullptr) {
        return iov;
    }

    std::size_t offset = bufvec->off;
    for (std::size_t i = bufvec->idx; i < bufvec->count; ++i) {
        const fuse_buf& buf = bufvec->buf[i]; // NOLINT(cppcoreguidelines-pro-bounds-constant-array-index)
        if ((static_cast<unsigned int>(buf.flags) & static_cast<unsigned int>(FUSE_BUF_IS_FD)) != 0U) {
            return std::nullopt;
        }
        if (buf.size > offset) {
            if (iov.size() == MaxReplyIovCount) {
                return std::nullopt;
            }
            iov.push_back(iovec {
                .iov_base = static_cast<std::byte*>(buf.mem) + offset, // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
                .iov_len = buf.size - offset,
            });
        }
        offset = 0;
    }
    return iov;
}

// Copies `pieces` one after another into a buffer of this thread, which the next call uses
// again: it stays in the CPU's cache.
[[nodiscard]] inline std::span<const std::byte> GatherPieces(std::span<const iovec> pieces)
{
    static thread_local std::vector<std::byte> buffer;
    std::size_t size = 0;
    for (const auto& piece : pieces) {
        size += piece.iov_len;
    }
    if (buffer.size() < size) {
        buffer.resize(size);
    }
    auto free = std::span(buffer);
    for (const auto& piece : pieces) {
        std::memcpy(free.data(), piece.iov_base, piece.iov_len);
        free = free.subspan(piece.iov_len);
    }
    return std::span<const std::byte>(buffer).first(size);
}

// Reply to a read with the contents of `bufvec`.
//
// Pieces are gathered first. The kernel looks up and pins the memory of each iovec
// separately, and with a hundred packets in a reply that takes longer than one more copy.
//
// Not with fuse_reply_data(FUSE_BUF_NO_SPLICE): it gathers them too, but in a buffer that it
// allocates and frees each time, so every page of it faults.
inline int ReplyBufVec(fuse_req_t request, fuse_bufvec* bufvec)
{
    if (auto iov = BuildReplyIov(bufvec)) {
        if (iov->empty()) {
            // fuse_reply_iov would memcpy from a null pointer (UB even for 0 bytes).
            return fuse_reply_buf(request, nullptr, 0);
        }
        if (iov->size() > 1) {
            const auto data = GatherPieces(*iov);
            return fuse_reply_buf(request, reinterpret_cast<const char*>(data.data()), data.size()); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
        }
        return fuse_reply_iov(request, iov->data(), static_cast<int>(iov->size()));
    }
    return fuse_reply_data(request, bufvec, fuse_buf_copy_flags::FUSE_BUF_NO_SPLICE);
}

} // namespace FastTransport::FileSystem::FileCache
