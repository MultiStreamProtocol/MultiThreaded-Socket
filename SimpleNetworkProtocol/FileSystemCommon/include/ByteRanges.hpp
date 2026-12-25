#pragma once

#include <cstddef>
#include <map>
#include <sys/types.h>
#include <utility>
#include <vector>

namespace FastTransport::FileSystem {

// A set of bytes of a file: ranges [begin, end) that neither overlap nor touch.
class ByteRanges {
public:
    using Range = std::pair<off_t, off_t>;

    void Add(off_t begin, off_t end);
    // Removes everything from `end` on.
    void Cut(off_t end);
    [[nodiscard]] bool Contains(off_t begin, off_t end) const;
    // The parts of [begin, end) that are not in the set.
    [[nodiscard]] std::vector<Range> GetGaps(off_t begin, off_t end) const;
    // The end of the range `begin` is in; `begin` if it is in none.
    [[nodiscard]] off_t GetRunEnd(off_t begin) const;
    // The end of the last range; 0 if empty.
    [[nodiscard]] off_t GetEnd() const { return _ranges.empty() ? 0 : _ranges.rbegin()->second; }
    [[nodiscard]] bool Empty() const noexcept { return _ranges.empty(); }
    [[nodiscard]] std::size_t Count() const noexcept { return _ranges.size(); }

private:
    // Begin -> end.
    std::map<off_t, off_t> _ranges;
};

} // namespace FastTransport::FileSystem
