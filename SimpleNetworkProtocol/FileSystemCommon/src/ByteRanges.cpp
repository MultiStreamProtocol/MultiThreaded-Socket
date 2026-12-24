#include "ByteRanges.hpp"

#include <algorithm>
#include <iterator>
#include <sys/types.h>
#include <vector>

namespace FastTransport::FileSystem {

void ByteRanges::Add(off_t begin, off_t end)
{
    if (begin >= end) {
        return;
    }
    auto next = _ranges.upper_bound(begin);
    if (next != _ranges.begin() && std::prev(next)->second >= begin) {
        --next;
        begin = next->first;
    }
    while (next != _ranges.end() && next->first <= end) {
        end = std::max(end, next->second);
        next = _ranges.erase(next);
    }
    _ranges.emplace_hint(next, begin, end);
}

void ByteRanges::Cut(off_t end)
{
    _ranges.erase(_ranges.lower_bound(end), _ranges.end());
    if (!_ranges.empty()) {
        auto& last = _ranges.rbegin()->second;
        last = std::min(last, end);
    }
}

bool ByteRanges::Contains(off_t begin, off_t end) const
{
    return begin >= end || GetRunEnd(begin) >= end;
}

std::vector<ByteRanges::Range> ByteRanges::GetGaps(off_t begin, off_t end) const
{
    std::vector<Range> gaps;
    begin = GetRunEnd(begin);
    for (auto next = _ranges.upper_bound(begin); begin < end; ++next) {
        if (next == _ranges.end() || next->first >= end) {
            gaps.emplace_back(begin, end);
            break;
        }
        gaps.emplace_back(begin, next->first);
        begin = next->second;
    }
    return gaps;
}

off_t ByteRanges::GetRunEnd(off_t begin) const
{
    const auto next = _ranges.upper_bound(begin);
    return next == _ranges.begin() ? begin : std::max(begin, std::prev(next)->second);
}

} // namespace FastTransport::FileSystem
