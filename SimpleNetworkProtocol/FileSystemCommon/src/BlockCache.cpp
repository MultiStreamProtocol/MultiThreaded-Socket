#include "BlockCache.hpp"

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

#include "FileCache/FileCache.hpp"
#include "FileTree.hpp"
#include "IPacket.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "NativeFile.hpp"
#include "PayloadParts.hpp"

#define TRACER() TRACE_LOGGER() << "[BlockCache] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::FileSystem {

namespace {
    std::atomic<std::uint64_t> nextCacheId { 0 }; // NOLINT(cppcoreguidelines-avoid-non-const-global-variables)
} // namespace

BlockCache::BlockCache(Leaf& leaf, std::atomic<std::uintmax_t>& size)
    : _leaf(leaf)
    , _size(size)
    , _cacheId(++nextCacheId)
    , _piecesStatus((size / BlockSize) + 1)
{
}

BlockCache::~BlockCache() = default;

void BlockCache::CancelPendingJobs()
{
    for (auto& [blockIndex, jobs] : _pendingJobs) {
        TRACER() << "Cancelling " << jobs.size() << " pending jobs for block index " << blockIndex << " of file " << _leaf.GetFullPath();
        for (auto& job : jobs) {
            job->Cancel();
        }
    }
    _pendingJobs.clear();
}

std::filesystem::path BlockCache::GetCachePath() const
{
    _hasCacheFile = true;
    return "leaf-" + std::to_string(_cacheId);
}

BlockCache::Data BlockCache::AddData(off_t offset, size_t size, Data&& data)
{
    auto freePackets = TakeReleasedRetiredPackets();
    const auto index = static_cast<std::size_t>(offset / BlockSize);
    if (offset % BlockSize != 0 || size == 0 || std::cmp_greater(size, BlockSize) || index >= _piecesStatus.Size()) {
        LOGGER() << "[BlockCache] " << "not a block, file: " << _leaf.GetName() << " offset: " << offset << " size: " << size;
        NoteNoData(index); // this was the answer
        freePackets.splice(std::move(data));
        return freePackets;
    }
    auto& range = _data[index];
    if (range != nullptr) {
        if (size <= range->GetSize()) {
            freePackets.splice(std::move(data));
            return freePackets;
        }
        freePackets.splice(DropRange(std::move(range)));
    }
    range = std::make_shared<FileCache::Range>(offset, size, std::move(data));
    _piecesStatus.SetStatus(index, PieceStatus::InCache);
    return freePackets;
}

BlockCache::Data BlockCache::DropRange(std::shared_ptr<FileCache::Range> range)
{
    if (range->IsPinned()) {
        _retiredRanges.push_back(std::move(range));
        return {};
    }
    return std::move(range->GetPackets());
}

BlockCache::Data BlockCache::TakeReleasedRetiredPackets()
{
    Data freePackets;
    std::erase_if(_retiredRanges, [&freePackets](const std::shared_ptr<FileCache::Range>& range) {
        if (range->IsPinned()) {
            return false;
        }
        freePackets.splice(std::move(range->GetPackets()));
        return true;
    });
    return freePackets;
}

BlockCache::ExtractedBlock BlockCache::ExtractBlock(size_t index)
{
    const auto block = _data.extract(index);
    if (block.empty()) {
        return { .offset = 0, .size = 0, .data = {}, .eviction = 0 };
    }

    _piecesStatus.SetStatus(index, PieceStatus::NotFound);
    _evicting[index] = ++_lastEviction;

    auto& range = *block.mapped();
    return { .offset = range.GetOffset(), .size = range.GetSize(), .data = std::move(range.GetPackets()), .eviction = _lastEviction };
}

bool BlockCache::FinishEviction(size_t index, std::uint64_t eviction)
{
    const auto last = _evicting.find(index);
    if (last == _evicting.end() || last->second != eviction) {
        return false;
    }
    _evicting.erase(last);
    return true;
}

bool BlockCache::BeginStore(size_t index, std::uint64_t eviction)
{
    if (_storing.contains(index)) {
        // An older copy.
        (void)FinishEviction(index, eviction);
        return false;
    }
    const auto last = _evicting.find(index);
    if (last == _evicting.end() || last->second != eviction) {
        return false;
    }
    _storing.insert(index);
    return true;
}

void BlockCache::FinishStore(size_t index, std::uint64_t eviction, bool written)
{
    _storing.erase(index);
    if (FinishEviction(index, eviction) && written) {
        _piecesStatus.SetStatus(index, PieceStatus::OnDisk);
    }
}

size_t BlockCache::GetFirstBlockIndex() const
{
    size_t minIndex = SIZE_MAX;
    for (const auto& [index, range] : _data) {
        if (index < minIndex && !range->IsPinned()) {
            minIndex = index;
        }
    }
    return minIndex;
}

FileCache::BufferView BlockCache::GetData(off_t offset, size_t size) const
{
    if (std::cmp_greater_equal(offset, _size.load())) {
        return {};
    }
    std::vector<FileCache::Span> spans;
    std::vector<std::shared_ptr<const FileCache::Range>> pinnedRanges;
    size_t left = std::min(size, _size - static_cast<size_t>(offset));

    while (left > 0) {
        const auto block = _data.find(offset / BlockSize);
        if (block == _data.end()) {
            break;
        }
        const auto& range = *block->second;
        auto skip = static_cast<size_t>(offset - range.GetOffset());
        if (skip >= range.GetSize()) {
            break;
        }
        // Pinned until the reply is sent: GetFirstBlockIndex skips it.
        range.Pin();
        pinnedRanges.push_back(block->second);

        size_t here = std::min(left, range.GetSize() - skip);
        for (const auto& packet : range.GetPackets()) {
            const auto payload = packet->GetPayload();
            if (skip >= payload.size()) {
                skip -= payload.size();
                continue;
            }
            const auto part = payload.subspan(skip, std::min(payload.size() - skip, here));
            skip = 0;
            spans.push_back({ .data = reinterpret_cast<const std::byte*>(part.data()), .size = part.size() }); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
            here -= part.size();
            left -= part.size();
            offset += static_cast<off_t>(part.size());
            if (here == 0) {
                break;
            }
        }
        if (here != 0) {
            break;
        }
    }

    return { .spans = std::move(spans), .pin = FileCache::RangePin(std::move(pinnedRanges)) };
}

void BlockCache::NoteNoData(std::size_t index)
{
    if (GetStatus(index) == PieceStatus::InFlight) {
        _piecesStatus.SetStatus(index, PieceStatus::NotFound);
    }
}

void BlockCache::ForgetZeros(std::size_t index)
{
    if (GetStatus(index) == PieceStatus::Zero) {
        _piecesStatus.SetStatus(index, PieceStatus::NotFound);
    }
}

void BlockCache::MarkFetchStale(std::size_t index)
{
    const auto pending = _pendingJobs.find(index);
    // Dropped twice: the reads after the first change need a new fetch.
    _staleFetches.try_emplace(index, pending == _pendingJobs.end() ? 0 : pending->second.size());
}

std::optional<std::size_t> BlockCache::TakeStaleFetch(std::size_t blockIndex)
{
    const auto node = _staleFetches.extract(blockIndex);
    if (node.empty()) {
        return std::nullopt;
    }
    _piecesStatus.SetStatus(blockIndex, PieceStatus::NotFound);
    return node.mapped();
}

bool BlockCache::SetInFlight(size_t blockIndex)
{
    if (GetStatus(blockIndex) == PieceStatus::NotFound && !_evicting.contains(blockIndex)) {
        _piecesStatus.SetStatus(blockIndex, PieceStatus::InFlight);
        if (++_fetches == 1) {
            _fetchPin = _leaf.shared_from_this();
        }
        if (_leaf.GetTree() != nullptr) {
            _leaf.GetTree()->GetCache().NoteFetches(1);
        }
        return true;
    }
    return false;
}

void BlockCache::AddPendingJob(size_t blockIndex, std::unique_ptr<IPendingJob> job)
{
    _pendingJobs[blockIndex].push_back(std::move(job));
}

std::vector<std::unique_ptr<IPendingJob>> BlockCache::TakePendingJobs(size_t blockIndex)
{
    const auto iter = _pendingJobs.find(blockIndex);
    if (iter == _pendingJobs.end()) {
        return {};
    }
    auto result = std::move(iter->second);
    _pendingJobs.erase(iter);
    return result;
}

BlockCache::Data BlockCache::Resize(std::uintmax_t size)
{
    if (size == _size) {
        return {};
    }
    const auto block = [](std::uintmax_t offset) { return static_cast<std::size_t>(offset / BlockSize); };
    // The block holding the old end has no data past it, and the block holding
    // the new end may have data past it: both are dropped, with the blocks in
    // between.
    const std::size_t first = block(std::min<std::uintmax_t>(size, _size));
    const std::size_t last = block(std::max<std::uintmax_t>(size, _size));
    _size = size;
    _piecesStatus.Grow(block(size) + 1);
    return DropBlocks(first, last);
}

BlockCache::Data BlockCache::Truncate(std::uintmax_t size)
{
    if (size == _size) {
        return {};
    }
    const auto block = [](std::uintmax_t offset) { return static_cast<std::size_t>(offset / BlockSize); };
    const std::uintmax_t low = std::min<std::uintmax_t>(size, _size);
    const std::uintmax_t high = std::max<std::uintmax_t>(size, _size);
    _size = size;
    _piecesStatus.Grow(block(high) + 1);

    Data freePackets;
    // The block holding the lower end keeps its bytes before that end.
    const std::size_t first = block(low);
    if (low % BlockSize == 0) {
        freePackets.splice(ZeroBlock(first));
    } else if (GetStatus(first) == PieceStatus::InFlight || HasPendingWrite(first)) {
        freePackets.splice(DropBlocks(first, first));
    } else if (GetStatus(first) != PieceStatus::Zero) {
        freePackets.splice(KeepOnDisk(first, low));
    }
    for (std::size_t index = first + 1; index <= block(high); ++index) {
        freePackets.splice(ZeroBlock(index));
    }
    return freePackets;
}

BlockCache::Data BlockCache::ZeroBlock(std::size_t index)
{
    const PieceStatus status = GetStatus(index);
    auto freePackets = DropBlocks(index, index);
    if (status != PieceStatus::InFlight && !HasPendingWrite(index)) {
        _piecesStatus.SetStatus(index, PieceStatus::Zero);
    }
    return freePackets;
}

BlockCache::Data BlockCache::ApplyWriteToCache(off_t offset, const Protocol::PayloadParts& data)
{
    Data freePackets;
    const std::size_t size = data.Size();
    if (const auto end = static_cast<std::uintmax_t>(offset) + size; size != 0 && end > _size) {
        freePackets.splice(Extend(offset, end));
    }
    for (std::size_t done = 0; done < size;) {
        const auto index = static_cast<std::size_t>(offset / BlockSize);
        const auto blockEnd = static_cast<off_t>((index + 1) * static_cast<std::size_t>(BlockSize));
        const std::size_t chunk = std::min(size - done, static_cast<std::size_t>(blockEnd - offset));
        _piecesStatus.Grow(index + 1);
        ++_pendingWrites[index];
        freePackets.splice(MoveToDisk(index));
        if (!WriteToDisk(index, offset, data.Sub(done, chunk))) {
            freePackets.splice(DropBlocks(index, index));
        }
        offset += static_cast<off_t>(chunk);
        done += chunk;
    }
    return freePackets;
}

BlockCache::Data BlockCache::Extend(off_t offset, std::uintmax_t size)
{
    const std::uintmax_t old = _size;
    const auto index = static_cast<std::size_t>(old / BlockSize);
    _size = size;
    _piecesStatus.Grow(static_cast<std::size_t>(size / BlockSize) + 1);
    if (old % BlockSize == 0) {
        return {};
    }
    // The block with the old end is no longer whole.
    if (GetStatus(index) == PieceStatus::InFlight) {
        if (std::cmp_greater(offset, old)) {
            // The answer may lack the zeros between the old end and the write.
            return DropBlocks(index, index);
        }
        return {};
    }
    return KeepOnDisk(index, old);
}

BlockCache::Data BlockCache::KeepOnDisk(std::size_t index, std::uintmax_t end)
{
    const auto begin = static_cast<off_t>(index) * BlockSize;
    _evicting.erase(index);
    auto freePackets = MoveToDisk(index);
    if (GetStatus(index) == PieceStatus::OnDisk) {
        _piecesStatus.SetStatus(index, PieceStatus::NotFound);
        (void)AddWritten(index, begin, static_cast<off_t>(end));
    }
    if (const auto written = _written.find(index); written != _written.end()) {
        written->second.ranges.Cut(static_cast<off_t>(end));
        if (written->second.ranges.Empty()) {
            _written.erase(written);
        }
    }
    return freePackets;
}

std::shared_ptr<NativeFile> BlockCache::OpenCacheFile()
{
    return _leaf.GetTree() == nullptr ? nullptr : _leaf.GetTree()->GetCache().OpenCacheFile(*this);
}

BlockCache::Data BlockCache::MoveToDisk(std::size_t index)
{
    const auto block = _data.find(index);
    if (block == _data.end()) {
        return {};
    }
    const auto begin = static_cast<off_t>(index) * BlockSize;
    off_t end = begin;
    if (const auto file = _storing.contains(index) ? nullptr : OpenCacheFile(); file != nullptr) {
        _leaf.GetTree()->GetCache().NoteBlockOnDisk(_leaf, index);
        if (auto& range = *block->second; file->Write(range.GetPackets(), range.GetSize(), begin)) {
            end += static_cast<off_t>(range.GetSize());
        }
    }
    auto freePackets = DropBlocks(index, index);
    (void)AddWritten(index, begin, end);
    return freePackets;
}

bool BlockCache::WriteToDisk(std::size_t index, off_t offset, const Protocol::PayloadParts& data)
{
    // The older bytes on their way to the cache file must not follow these.
    _evicting.erase(index);
    const auto file = _storing.contains(index) ? nullptr : OpenCacheFile();
    if (file == nullptr) {
        return false;
    }
    _leaf.GetTree()->GetCache().NoteBlockOnDisk(_leaf, index);
    if (const int error = file->Write(data, offset); error != 0) {
        LOGGER() << "[BlockCache] " << "cache write failed, file: " << _leaf.GetName() << " offset: " << offset << " error: " << error;
        return false;
    }
    if (GetStatus(index) == PieceStatus::OnDisk) {
        return true;
    }
    if (GetStatus(index) == PieceStatus::Zero) {
        _piecesStatus.SetStatus(index, PieceStatus::NotFound);
    }
    return AddWritten(index, offset, offset + static_cast<off_t>(data.Size()));
}

bool BlockCache::AddWritten(std::size_t index, off_t begin, off_t end)
{
    if (begin >= end) {
        return true;
    }
    const bool fetching = GetStatus(index) == PieceStatus::InFlight;
    const auto [entry, isNew] = _written.try_emplace(index);
    auto& written = entry->second;
    if (const auto pending = _pendingJobs.find(index); isNew && fetching && pending != _pendingJobs.end()) {
        written.readsBefore = pending->second.size();
    }
    written.ranges.Add(begin, end);
    const auto blockBegin = static_cast<off_t>(index) * BlockSize;
    if (!fetching && written.ranges.Contains(blockBegin, blockBegin + BlockSize)) {
        _written.erase(entry);
        _piecesStatus.SetStatus(index, PieceStatus::OnDisk);
        return true;
    }
    return written.ranges.Count() <= MaxWrittenRanges;
}

void BlockCache::DropWritten(std::size_t index)
{
    const auto written = _written.extract(index);
    if (!written.empty() && GetStatus(index) == PieceStatus::InFlight) {
        // The answer may be older than what is dropped.
        _staleFetches.try_emplace(index, written.mapped().readsBefore);
    }
}

bool BlockCache::IsOnDisk(off_t offset, std::size_t size) const
{
    const off_t end = offset + static_cast<off_t>(size);
    while (offset < end) {
        const auto index = static_cast<std::size_t>(offset / BlockSize);
        const off_t blockEnd = std::min(end, static_cast<off_t>(index + 1) * BlockSize);
        if (index >= _piecesStatus.Size()) {
            return false;
        }
        if (GetStatus(index) != PieceStatus::OnDisk) {
            const auto written = _written.find(index);
            if (written == _written.end() || !written->second.ranges.Contains(offset, blockEnd)) {
                return false;
            }
        }
        offset = blockEnd;
    }
    return true;
}

std::pair<off_t, off_t> BlockCache::GetMissing(std::size_t blockIndex) const
{
    const auto begin = static_cast<off_t>(blockIndex) * BlockSize;
    const auto written = _written.find(blockIndex);
    if (written == _written.end()) {
        return { begin, begin + BlockSize };
    }
    const auto gaps = written->second.ranges.GetGaps(begin, std::min(begin + BlockSize, static_cast<off_t>(_size.load())));
    return gaps.empty() ? std::pair { begin, begin } : std::pair { gaps.front().first, gaps.back().second };
}

std::pair<BlockCache::Merge, off_t> BlockCache::MergeBlock(std::size_t blockIndex, off_t offset, std::size_t size, Data& data)
{
    // The fetch is over, also if the block is dropped below.
    NoteNoData(blockIndex);
    const auto written = _written.find(blockIndex);
    const auto file = _storing.contains(blockIndex) ? nullptr : OpenCacheFile();
    if (written == _written.end() || file == nullptr) {
        (void)DropBlocks(blockIndex, blockIndex);
        return { Merge::FetchAgain, 0 };
    }
    const off_t end = offset + static_cast<off_t>(size);
    const Protocol::PayloadParts fetched(data, 0, size);
    for (const auto& [gapBegin, gapEnd] : written->second.ranges.GetGaps(offset, end)) {
        if (file->Write(fetched.Sub(static_cast<std::size_t>(gapBegin - offset), static_cast<std::size_t>(gapEnd - gapBegin)), gapBegin) != 0) {
            (void)DropBlocks(blockIndex, blockIndex);
            return { Merge::FetchAgain, 0 };
        }
    }
    _leaf.GetTree()->GetCache().NoteBlockOnDisk(_leaf, blockIndex);
    const auto blockBegin = static_cast<off_t>(blockIndex) * BlockSize;
    const off_t blockEnd = std::min(blockBegin + BlockSize, static_cast<off_t>(_size.load()));
    (void)AddWritten(blockIndex, offset, end);
    if (IsOnDisk(blockBegin, static_cast<std::size_t>(std::max<off_t>(blockEnd - blockBegin, 0)))) {
        return { Merge::Done, 0 };
    }
    const auto& ranges = _written.at(blockIndex).ranges;
    const off_t runEnd = ranges.GetRunEnd(blockBegin);
    // Something after the gap: the server had not got that write yet.
    return ranges.GetEnd() > runEnd ? std::pair { Merge::FetchAgain, off_t { 0 } } : std::pair { Merge::EndsEarly, runEnd };
}

BlockCache::Data BlockCache::FinishWrite(off_t offset, std::size_t length, bool failed, std::uintmax_t size)
{
    Data freePackets;
    if (!failed) {
        freePackets.splice(Resize(size));
    }
    if (length > 0) {
        const auto first = static_cast<std::size_t>(offset / BlockSize);
        const auto last = static_cast<std::size_t>((offset + static_cast<off_t>(length) - 1) / BlockSize);
        for (std::size_t index = first; index <= last; ++index) {
            if (const auto pending = _pendingWrites.find(index); pending != _pendingWrites.end() && --pending->second == 0) {
                _pendingWrites.erase(pending);
            }
        }
        if (failed) {
            freePackets.splice(DropBlocks(first, last));
        }
    }
    return freePackets;
}

BlockCache::Data BlockCache::ReplaceRange(off_t offset, std::size_t length, std::uintmax_t size)
{
    auto freePackets = Resize(size);
    if (length > 0) {
        freePackets.splice(DropBlocks(static_cast<std::size_t>(offset / BlockSize), static_cast<std::size_t>((offset + static_cast<off_t>(length) - 1) / BlockSize)));
    }
    return freePackets;
}

bool BlockCache::HasPendingWrite(std::size_t blockIndex) const
{
    return _pendingWrites.contains(blockIndex);
}

bool BlockCache::NoteRead(off_t offset, std::size_t size)
{
    const bool sequential = offset == 0 || (offset >= _readEnd && offset - _readEnd <= BlockSize);
    // The kernel sends the reads of its own read-ahead together, and they may
    // come in another order: only a jump past those is another place to read.
    constexpr off_t Jump = static_cast<off_t>(MinReadAhead) * BlockSize;
    if (!sequential && std::abs(offset - _readEnd) > Jump) {
        _readAhead = MinReadAhead;
        _widenFrom = static_cast<std::size_t>(offset / BlockSize) + MinReadAhead;
    }
    _readEnd = offset + static_cast<off_t>(size);
    return sequential;
}

void BlockCache::NoteReaderWaits(std::size_t blockIndex) noexcept
{
    if (blockIndex >= _widenFrom) {
        _readAhead = std::min(2 * _readAhead, MaxReadAhead);
        _widenFrom = blockIndex + _readAhead;
    }
}

BlockCache::Data BlockCache::DropBlocks(std::size_t first, std::size_t last)
{
    Data freePackets;
    for (std::size_t index = first; index <= last && index < _piecesStatus.Size(); ++index) {
        if (const auto block = _data.extract(index); !block.empty()) {
            freePackets.splice(DropRange(std::move(block.mapped())));
        }
        // A block on disk, in flight or on its way to disk is stale as well:
        // fetch it again.
        DropWritten(index);
        if (GetStatus(index) == PieceStatus::InFlight) {
            MarkFetchStale(index);
        } else {
            _piecesStatus.SetStatus(index, PieceStatus::NotFound);
        }
        _evicting.erase(index);
    }
    return freePackets;
}

BlockCache::Data BlockCache::InvalidateDataCache()
{
    Data freePackets;
    for (auto& [blockIndex, range] : _data) {
        freePackets.splice(DropRange(std::move(range)));
    }
    _data.clear();
    _evicting.clear();
    while (!_written.empty()) {
        DropWritten(_written.begin()->first);
    }
    const auto old = std::exchange(_piecesStatus, PiecesStatus((_size / BlockSize) + 1));
    for (std::size_t index = 0; index < old.Size(); ++index) {
        if (old.GetStatus(index) == PieceStatus::InFlight) {
            _piecesStatus.Grow(index + 1);
            _piecesStatus.SetStatus(index, PieceStatus::InFlight);
            MarkFetchStale(index);
        }
    }
    return freePackets;
}

std::shared_ptr<const void> BlockCache::PinDisk(off_t offset, std::size_t size)
{
    std::erase_if(_diskReads, [](const auto& read) { return read.expired(); });
    const auto first = static_cast<std::size_t>(offset / BlockSize);
    const auto last = (static_cast<std::size_t>(offset) + std::max<std::size_t>(size, 1) - 1) / static_cast<std::size_t>(BlockSize);
    auto read = std::make_shared<const DiskRead>(first, last);
    _diskReads.push_back(read);
    return read;
}

std::optional<std::size_t> BlockCache::GetFirstFreeableDiskBlock()
{
    std::erase_if(_diskReads, [](const auto& read) { return read.expired(); });
    std::set<std::size_t> beingRead;
    for (const auto& pin : _diskReads) {
        if (const auto read = pin.lock(); read != nullptr) {
            for (std::size_t index = read->first; index <= read->second; ++index) {
                beingRead.insert(index);
            }
        }
    }
    const auto block = std::ranges::find_if(_diskBlocks, [&](std::size_t index) { return !beingRead.contains(index) && !_storing.contains(index); });
    return block == _diskBlocks.end() ? std::nullopt : std::optional(*block);
}

std::pair<off_t, off_t> BlockCache::GetDiskBlockHole(std::size_t index) const
{
    constexpr off_t Page = 4096;
    auto begin = static_cast<off_t>(index) * BlockSize;
    auto end = begin + BlockSize;
    if (index > 0 && !_diskBlocks.contains(index - 1)) {
        begin -= begin % Page;
    }
    if (!_diskBlocks.contains(index + 1)) {
        end += (Page - (end % Page)) % Page;
    }
    return { begin, end - begin };
}

void BlockCache::RemoveDiskBlock(std::size_t index)
{
    _diskBlocks.erase(index);
    DropWritten(index);
    if (index < _piecesStatus.Size() && GetStatus(index) == PieceStatus::OnDisk) {
        _piecesStatus.SetStatus(index, PieceStatus::NotFound);
    }
}

void BlockCache::RemoveCacheFile()
{
    if (!_hasCacheFile || _leaf.GetTree() == nullptr) {
        return;
    }
    const auto path = _leaf.GetTree()->GetCache().GetCacheFolder() / GetCachePath();
    // Closed too: the space is freed when nobody has the file open.
    _leaf.GetTree()->GetCache().GetFileCache().Remove(path);
    std::error_code errCode;
    std::filesystem::remove(path, errCode);
    _hasCacheFile = false;
    for (const auto index : _storing) {
        // It goes to the deleted file.
        _evicting.erase(index);
    }
    _leaf.GetTree()->GetCache().NoteCacheFileRemoved(_diskBlocks.size());
    while (!_diskBlocks.empty()) {
        RemoveDiskBlock(*_diskBlocks.begin());
    }
}

std::shared_ptr<Leaf> BlockCache::FinishFetch()
{
    if (_fetches > 0) {
        --_fetches;
        if (_leaf.GetTree() != nullptr) {
            _leaf.GetTree()->GetCache().NoteFetches(-1);
        }
        if (_fetches == 0) {
            return std::move(_fetchPin);
        }
    }
    return _leaf.shared_from_this();
}

} // namespace FastTransport::FileSystem
