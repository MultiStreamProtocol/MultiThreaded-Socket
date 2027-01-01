#include "StreamCopy.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#ifdef __SSE2__
#include <emmintrin.h>
#endif

namespace FastTransport::Protocol {

void StreamCopy(std::span<const std::byte> source, std::span<std::byte> target)
{
#ifdef __SSE2__
    constexpr std::size_t Line = 64;
    // NOLINTBEGIN(cppcoreguidelines-pro-type-reinterpret-cast)
    const std::size_t past = reinterpret_cast<std::uintptr_t>(target.data()) % Line;
    // Only whole lines go past the cache.
    const std::size_t head = std::min(past == 0 ? 0 : Line - past, source.size());
    std::memcpy(target.data(), source.data(), head);
    source = source.subspan(head);
    target = target.subspan(head);
    for (; source.size() >= Line; source = source.subspan(Line), target = target.subspan(Line)) {
        for (std::size_t part = 0; part < Line; part += sizeof(__m128i)) {
            _mm_stream_si128(reinterpret_cast<__m128i*>(&target[part]), _mm_loadu_si128(reinterpret_cast<const __m128i*>(&source[part])));
        }
    }
    // NOLINTEND(cppcoreguidelines-pro-type-reinterpret-cast)
    // Such writes have no order: another thread that is told of the data must see it.
    _mm_sfence();
#endif
    if (!source.empty()) {
        std::memcpy(target.data(), source.data(), source.size());
    }
}

} // namespace FastTransport::Protocol
