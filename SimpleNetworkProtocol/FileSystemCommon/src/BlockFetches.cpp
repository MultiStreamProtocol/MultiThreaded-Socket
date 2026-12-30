#include "BlockFetches.hpp"

#include <algorithm>
#include <cstddef>
#include <iterator>
#include <memory>
#include <utility>

#include "IPendingJob.hpp"

namespace FastTransport::FileSystem {

BlockFetches::Reads BlockFetches::TakeAllReads(Finished& finished)
{
    auto all = std::exchange(finished.readsBefore, {});
    std::ranges::move(finished.reads, std::back_inserter(all));
    finished.reads.clear();
    return all;
}

void BlockFetches::Begin(const std::shared_ptr<Leaf>& leaf)
{
    if (++_count == 1) {
        _leaf = leaf;
    }
}

BlockFetches::Finished BlockFetches::Finish(std::size_t index)
{
    Finished finished { .leaf = _leaf, .reads = TakeReads(index) };
    finished.nextChanged = _nextChanged.erase(index) != 0;
    if (_count > 0) {
        --_count;
    }
    if (_count == 0) {
        _leaf.reset();
    }
    if (const auto stale = _stale.extract(index); !stale.empty()) {
        finished.stale = true;
        const auto end = finished.reads.begin() + static_cast<std::ptrdiff_t>(std::min(stale.mapped(), finished.reads.size()));
        finished.readsBefore.assign(std::move_iterator(finished.reads.begin()), std::move_iterator(end));
        finished.reads.erase(finished.reads.begin(), end);
    }
    return finished;
}

std::size_t BlockFetches::CountReads(std::size_t index) const
{
    const auto reads = _reads.find(index);
    return reads == _reads.end() ? 0 : reads->second.size();
}

const IPendingJob* BlockFetches::GetRead(std::size_t index) const
{
    const auto reads = _reads.find(index);
    return reads == _reads.end() || reads->second.empty() ? nullptr : reads->second.front().get();
}

BlockFetches::Reads BlockFetches::TakeReads(std::size_t index)
{
    const auto reads = _reads.find(index);
    if (reads == _reads.end()) {
        return {};
    }
    auto taken = std::move(reads->second);
    _reads.erase(reads);
    return taken;
}

void BlockFetches::CancelReads()
{
    for (const auto& [index, reads] : std::exchange(_reads, {})) {
        for (const auto& read : reads) {
            read->Cancel();
        }
    }
}

} // namespace FastTransport::FileSystem
