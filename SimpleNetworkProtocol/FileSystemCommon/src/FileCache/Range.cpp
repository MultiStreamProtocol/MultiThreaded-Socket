#include "Range.hpp"

#include <cstddef>
#include <sys/types.h>
#include <utility>

namespace FastTransport::FileSystem::FileCache {

Range::Range(off_t offset, size_t size, Data&& data)
    : _offset(offset)
    , _size(size)
    , _data(std::move(data))
{
}

Range::~Range() = default;

} // namespace FastTransport::FileSystem::FileCache
