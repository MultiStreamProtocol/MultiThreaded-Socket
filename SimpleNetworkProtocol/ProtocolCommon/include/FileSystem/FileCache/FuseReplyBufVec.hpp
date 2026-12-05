#pragma once

#include <climits>
#include <cstddef>
#include <optional>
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

// Reply to a read with the contents of `bufvec`.
//
// fuse_reply_data(FUSE_BUF_NO_SPLICE) with more than one buffer makes libfuse
// posix_memalign a bounce buffer of the whole reply, memcpy every piece into it,
// writev and free it. With packet-sized pieces that is a fresh, page-faulting
// allocation plus a full copy per read. fuse_reply_iov writes the pieces
// directly, so use it whenever the bufvec is all memory.
inline int ReplyBufVec(fuse_req_t request, fuse_bufvec* bufvec)
{
    if (auto iov = BuildReplyIov(bufvec)) {
        if (iov->empty()) {
            // fuse_reply_iov would memcpy from a null pointer (UB even for 0 bytes).
            return fuse_reply_buf(request, nullptr, 0);
        }
        return fuse_reply_iov(request, iov->data(), static_cast<int>(iov->size()));
    }
    return fuse_reply_data(request, bufvec, fuse_buf_copy_flags::FUSE_BUF_NO_SPLICE);
}

} // namespace FastTransport::FileSystem::FileCache
