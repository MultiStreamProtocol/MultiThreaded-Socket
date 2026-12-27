#include "PiecesStatus.hpp"

#include <algorithm>
#include <cstddef>
#include <iterator>
#include <vector>

#include "PieceStatus.hpp"

namespace FastTransport::FileSystem {
PiecesStatus::PiecesStatus(size_t size)
    : _size(size)
{
}

void PiecesStatus::SetStatus(size_t index, PieceStatus status)
{
    if (GetStatus(index) != status) {
        SetRange(index, index, status);
    }
}

void PiecesStatus::SetRange(size_t first, size_t last, PieceStatus status)
{
    size_t end = last + 1;
    Split(first);
    Split(end);
    auto next = _runs.erase(_runs.lower_bound(first), _runs.lower_bound(end));
    if (status == PieceStatus::NotFound) {
        return;
    }
    if (next != _runs.end() && next->first == end && next->second.status == status) {
        end = next->second.end;
        next = _runs.erase(next);
    }
    if (next != _runs.begin()) {
        auto& previous = std::prev(next)->second;
        if (previous.end == first && previous.status == status) {
            previous.end = end;
            return;
        }
    }
    _runs.emplace_hint(next, first, Run { .end = end, .status = status });
}

PieceStatus PiecesStatus::GetStatus(size_t index) const
{
    const auto next = _runs.upper_bound(index);
    if (next == _runs.begin()) {
        return PieceStatus::NotFound;
    }
    const auto& run = std::prev(next)->second;
    return index < run.end ? run.status : PieceStatus::NotFound;
}

std::vector<size_t> PiecesStatus::GetInFlight(size_t first, size_t last) const
{
    std::vector<size_t> blocks;
    auto run = _runs.upper_bound(first);
    if (run != _runs.begin()) {
        // It may go on into the range.
        --run;
    }
    for (; run != _runs.end() && run->first <= last; ++run) {
        if (run->second.status != PieceStatus::InFlight) {
            continue;
        }
        const size_t end = std::min(run->second.end, last + 1);
        for (size_t index = std::max(run->first, first); index < end; ++index) {
            blocks.push_back(index);
        }
    }
    return blocks;
}

void PiecesStatus::Grow(size_t size)
{
    _size = std::max(_size, size);
}

void PiecesStatus::Split(size_t index)
{
    const auto next = _runs.upper_bound(index);
    if (next == _runs.begin()) {
        return;
    }
    const auto run = std::prev(next);
    if (run->first == index || run->second.end <= index) {
        return;
    }
    _runs.emplace_hint(next, index, run->second);
    run->second.end = index;
}

} // namespace FastTransport::FileSystem
