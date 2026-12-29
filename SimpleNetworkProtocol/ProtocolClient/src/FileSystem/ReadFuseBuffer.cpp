#include "ReadFuseBuffer.hpp"

#include <algorithm>
#include <cerrno>
#include <climits>
#include <cstddef>
#include <cstring>
#include <fuse3/fuse_lowlevel.h>
#include <span>
#include <sys/types.h>
#include <sys/uio.h>
#include <utility>
#include <vector>

#include "IPacket.hpp"

namespace FastTransport::TaskQueue {

namespace {

    std::size_t SizeOf(std::span<const iovec> places)
    {
        std::size_t size = 0;
        for (const auto& place : places) {
            size += place.iov_len;
        }
        return size;
    }

    // Of `places`, which go on after it.
    std::vector<iovec> TakeFront(std::span<iovec>& places, std::size_t size)
    {
        std::vector<iovec> front;
        while (size != 0) {
            auto& place = places.front();
            const std::size_t count = std::min(size, place.iov_len);
            front.push_back({ .iov_base = place.iov_base, .iov_len = count });
            size -= count;
            if (count == place.iov_len) {
                places = places.subspan(1);
            } else {
                place.iov_base = static_cast<std::byte*>(place.iov_base) + count; // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
                place.iov_len -= count;
            }
        }
        return front;
    }

    ssize_t ReadFile(const fuse_buf& source, std::vector<iovec> target)
    {
        const bool seeks = (static_cast<unsigned int>(source.flags) & static_cast<unsigned int>(FUSE_BUF_FD_SEEK)) != 0U;
        std::span<iovec> left(target);
        ssize_t total = 0;
        while (!left.empty()) {
            const auto count = static_cast<int>(std::min<std::size_t>(left.size(), IOV_MAX));
            const ssize_t size = seeks ? preadv(source.fd, left.data(), count, source.pos + total) : readv(source.fd, left.data(), count);
            if (size < 0 && errno == EINTR) {
                continue;
            }
            if (size < 0) {
                return -errno;
            }
            if (size == 0) {
                break;
            }
            total += size;
            (void)TakeFront(left, static_cast<std::size_t>(size));
        }
        return total;
    }

} // namespace

ssize_t ReadFuseBuffer(fuse_bufvec& source, const Protocol::IPacket::List& packets, std::size_t offset)
{
    std::vector<iovec> places;
    for (const auto& packet : packets) {
        const auto payload = packet->GetPayload().subspan(offset);
        if (!payload.empty()) {
            places.push_back({ .iov_base = payload.data(), .iov_len = payload.size() });
        }
        offset = 0;
    }
    std::span<iovec> left(places);
    ssize_t total = 0;
    std::size_t skip = source.off;
    for (const fuse_buf& buffer : std::span(static_cast<fuse_buf*>(source.buf), source.count).subspan(source.idx)) {
        const std::size_t size = std::min(buffer.size - skip, SizeOf(left));
        auto target = TakeFront(left, size);
        if ((static_cast<unsigned int>(buffer.flags) & static_cast<unsigned int>(FUSE_BUF_IS_FD)) != 0U) {
            const ssize_t count = ReadFile(buffer, std::move(target));
            if (count < 0) {
                return count;
            }
            total += count;
            if (std::cmp_not_equal(count, size)) {
                break;
            }
        } else {
            std::span<const std::byte> bytes(static_cast<const std::byte*>(buffer.mem) + skip, size); // NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
            for (const auto& place : target) {
                std::memcpy(place.iov_base, bytes.data(), place.iov_len);
                bytes = bytes.subspan(place.iov_len);
            }
            total += static_cast<ssize_t>(size);
        }
        skip = 0;
    }
    return total;
}

} // namespace FastTransport::TaskQueue
