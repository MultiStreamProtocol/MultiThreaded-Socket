#include "BlockCache.hpp"

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <iterator>
#include <stdexcept>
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
    , _piecesStatus(std::make_shared<PiecesStatus>((size / BlockSize) + 1))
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
    auto freePackets = AddRange(offset, size, std::move(data));
    freePackets.splice(TakeReleasedRetiredPackets());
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

BlockCache::Data BlockCache::AddRange(off_t offset, size_t size, Data&& data)
{
    const auto block = _data.find(offset / BlockSize);
    if (block == _data.end()) {
        std::set<std::shared_ptr<FileCache::Range>, FileCache::RangePtrLess> blocks;
        blocks.insert(std::make_shared<FileCache::Range>(offset, size, std::move(data)));
        _data.insert({ offset / BlockSize, std::move(blocks) });
        _piecesStatus->SetStatus(offset / BlockSize, PieceStatus::InCache);
        return {};
    }

    auto& blocks = block->second;
    auto oldData = blocks.upper_bound(FileCache::Range(offset, size, Data {}));

    // A pinned Range (see GetData) has a reply pointing into its packets: they
    // must stay in that Range object, which keeps the block from being evicted
    // and the packets from being reused until the pin is released.
    if (oldData != blocks.end() && (*oldData)->GetOffset() == offset + size) {
        auto& nextRange = **oldData;
        Data replaced;
        bool canPrepend = true;
        if (oldData != blocks.begin()) {
            const auto prevIt = std::prev(oldData);
            auto& prevRange = **prevIt;
            if (prevRange.GetOffset() + prevRange.GetSize() == offset) {
                prevRange.GetPackets().splice(std::move(data));
                prevRange.SetSize(prevRange.GetSize() + size);
                if (!nextRange.IsPinned()) {
                    prevRange.GetPackets().splice(std::move(nextRange.GetPackets()));
                    prevRange.SetSize(prevRange.GetSize() + nextRange.GetSize());
                    blocks.erase(oldData);
                }
                return {};
            }
            if (prevRange.GetOffset() == offset) {
                // Moving the following range to `offset` would give two ranges
                // the same key. If the previous range lies within the new data,
                // drop it; otherwise it already holds all of the new data.
                canPrepend = prevRange.GetOffset() + prevRange.GetSize() <= nextRange.GetOffset() + nextRange.GetSize();
                if (canPrepend) {
                    replaced = DropRange(std::move(blocks.extract(prevIt).value()));
                }
            }
        }
        if (canPrepend) {
            // Prepend to the following range: its packets stay in the same Range.
            data.splice(std::move(nextRange.GetPackets()));
            nextRange.GetPackets() = std::move(data);
            nextRange.SetSize(nextRange.GetSize() + size);
            nextRange.SetOffset(offset);
            return replaced;
        }
    }

    if (oldData == blocks.begin()) {
        blocks.insert(std::make_shared<FileCache::Range>(offset, size, std::move(data)));
        if (!(*oldData)->IsPinned() && (*oldData)->GetOffset() >= offset && (*oldData)->GetOffset() + (*oldData)->GetSize() <= offset + size) {
            const auto removedNode = blocks.extract(oldData);
            return std::move(removedNode.value()->GetPackets());
        }
        return {};
    }

    --oldData;
    if ((*oldData)->GetOffset() <= offset && offset <= (*oldData)->GetOffset() + (*oldData)->GetSize()) {
        auto& prevRange = **oldData;

        if (prevRange.GetOffset() + prevRange.GetSize() == offset) {
            prevRange.GetPackets().splice(std::move(data));
            prevRange.SetSize(prevRange.GetSize() + size);
            return {};
        }

        assert(prevRange.GetOffset() + prevRange.GetSize() > offset);

        const size_t skipSize = prevRange.GetOffset() + prevRange.GetSize() - offset;
        if (skipSize >= size) {
            // Already cached in full.
            return std::move(data);
        }

        // Drop the overlapping packets and append the rest, but only when the
        // overlap ends on a packet boundary: a packet cannot be cut at the front
        // without copying. Otherwise keep the new data as its own, overlapping
        // range; GetData reads every offset from the range that starts last
        // before it, which holds the right bytes either way.
        const size_t packetSize = data.front()->GetPayload().size();
        if (skipSize % packetSize == 0) {
            auto skipData = data.TryGenerate(skipSize / packetSize);
            prevRange.GetPackets().splice(std::move(data));
            prevRange.SetSize(prevRange.GetSize() + size - skipSize);
            return skipData;
        }
    }

    auto range = std::make_shared<FileCache::Range>(offset, size, std::move(data));
    auto [existing, inserted] = blocks.insert(range);
    if (!inserted) {
        // A range already starts at `offset` and is shorter than the new data
        // by a partial packet. Replace it, or the bytes past its end are lost
        // while the block counts as cached.
        auto replaced = DropRange(std::move(blocks.extract(existing).value()));
        blocks.insert(std::move(range));
        return replaced;
    }
    return {};
}

BlockCache::ExtractedBlock BlockCache::ExtractBlock(size_t index)
{
    BlockCache::Data extractedData;
    const auto block = _data.find(index);

    if (block == _data.end()) {
        return { .offset = 0, .contiguousSize = 0, .data = {}, .eviction = 0 };
    }

    _piecesStatus->SetStatus(index, PieceStatus::NotFound);
    _evicting[index] = ++_lastEviction;

    const auto& ranges = block->second;

    const off_t offset = (*ranges.begin())->GetOffset();
    off_t end = offset;
    bool contiguous = true;
    for (const auto& range : ranges) {
        contiguous = contiguous && range->GetOffset() == end;
        end = range->GetOffset() + static_cast<off_t>(range->GetSize());
        extractedData.splice(std::move(range->GetPackets()));
    }

    _data.erase(block);
    return { .offset = offset, .contiguousSize = contiguous ? static_cast<size_t>(end - offset) : 0, .data = std::move(extractedData), .eviction = _lastEviction };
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

bool BlockCache::FinishStore(size_t index, std::uint64_t eviction)
{
    _storing.erase(index);
    return FinishEviction(index, eviction);
}

size_t BlockCache::GetFirstBlockIndex() const
{
    if (_data.empty()) {
        return SIZE_MAX;
    }
    size_t minIndex = SIZE_MAX;
    for (const auto& [index, ranges] : _data) {
        const bool anyPinned = std::ranges::any_of(ranges,
            [](const std::shared_ptr<FileCache::Range>& range) { return range->IsPinned(); });
        if (!anyPinned) {
            minIndex = std::min(minIndex, index);
        }
    }
    return minIndex;
}

FileCache::BufferView BlockCache::GetData(off_t offset, size_t size) const
{
    std::vector<FileCache::Span> spans;
    std::vector<std::shared_ptr<const FileCache::Range>> pinnedRanges;

    if (std::cmp_greater_equal(offset, _size.load())) {
        return {};
    }
    size_t readed = std::min(size, _size - static_cast<size_t>(offset));

    while (readed > 0) {
        const auto block = _data.find(offset / BlockSize);
        if (block == _data.end()) {
            return { .spans = std::move(spans), .pin = FileCache::RangePin(std::move(pinnedRanges)) };
        }

        const auto& blocks = block->second;
        auto dataIt = blocks.upper_bound(FileCache::Range(offset, size, Data {}));
        if (dataIt == blocks.begin()) {
            return { .spans = std::move(spans), .pin = FileCache::RangePin(std::move(pinnedRanges)) };
        }

        --dataIt;

        const auto& dataRange = **dataIt;
        if (offset >= dataRange.GetOffset() && offset <= dataRange.GetOffset() + dataRange.GetSize()) {
            // Pin this range so GetFirstBlockIndex skips it until the job is done.
            dataRange.Pin();
            pinnedRanges.push_back(*dataIt);

            const auto& packets = dataRange.GetPackets();

            if (packets.empty()) {
                throw std::runtime_error("Data not found");
            }

            size_t start = offset - dataRange.GetOffset();

            auto packet = packets.begin();
            while (start >= (*packet)->GetPayload().size()) {
                start -= (*packet)->GetPayload().size();
                packet++;
                if (packet == packets.end()) {
                    return { .spans = std::move(spans), .pin = FileCache::RangePin(std::move(pinnedRanges)) };
                }
            }

            const auto firstPayload = (*packet)->GetPayload().subspan(start);
            const size_t firstSize = std::min(firstPayload.size(), readed);
            spans.push_back({ .data = reinterpret_cast<const std::byte*>(firstPayload.data()), .size = firstSize }); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
            readed -= firstSize;
            offset += static_cast<off_t>(firstSize);
            packet++;

            for (; packet != packets.end() && readed != 0; packet++) {
                const auto payload = (*packet)->GetPayload();
                const size_t spanSize = std::min(payload.size(), readed);
                spans.push_back({ .data = reinterpret_cast<const std::byte*>(payload.data()), .size = spanSize }); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
                readed -= spanSize;
                offset += static_cast<off_t>(spanSize);
            }
        } else {
            return { .spans = std::move(spans), .pin = FileCache::RangePin(std::move(pinnedRanges)) };
        }
    }

    return { .spans = std::move(spans), .pin = FileCache::RangePin(std::move(pinnedRanges)) };
}

std::shared_ptr<PiecesStatus> BlockCache::GetPiecesStatus()
{
    return _piecesStatus;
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
    _piecesStatus->SetStatus(blockIndex, PieceStatus::NotFound);
    return node.mapped();
}

bool BlockCache::SetInFlight(size_t blockIndex)
{
    if (_piecesStatus->GetStatus(blockIndex) == PieceStatus::NotFound && !_evicting.contains(blockIndex)) {
        _piecesStatus->SetStatus(blockIndex, PieceStatus::InFlight);
        if (++_fetches == 1) {
            _fetchPin = _leaf.shared_from_this();
        }
        if (_leaf.GetTree() != nullptr) {
            _leaf.GetTree()->NoteFetches(1);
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
    _piecesStatus->Grow(block(size) + 1);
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
    _piecesStatus->Grow(block(high) + 1);

    Data freePackets;
    // The block holding the lower end keeps its bytes before that end.
    const std::size_t first = block(low);
    if (low % BlockSize == 0) {
        freePackets.splice(ZeroBlock(first));
    } else if (_piecesStatus->GetStatus(first) == PieceStatus::InFlight || HasPendingWrite(first)) {
        freePackets.splice(DropBlocks(first, first));
    } else if (_piecesStatus->GetStatus(first) != PieceStatus::Zero) {
        freePackets.splice(KeepOnDisk(first, low));
    }
    for (std::size_t index = first + 1; index <= block(high); ++index) {
        freePackets.splice(ZeroBlock(index));
    }
    return freePackets;
}

BlockCache::Data BlockCache::ZeroBlock(std::size_t index)
{
    const PieceStatus status = _piecesStatus->GetStatus(index);
    auto freePackets = DropBlocks(index, index);
    if (status != PieceStatus::InFlight && !HasPendingWrite(index)) {
        _piecesStatus->SetStatus(index, PieceStatus::Zero);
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
        _piecesStatus->Grow(index + 1);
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
    _piecesStatus->Grow(static_cast<std::size_t>(size / BlockSize) + 1);
    if (old % BlockSize == 0) {
        return {};
    }
    // The block with the old end is no longer whole.
    if (_piecesStatus->GetStatus(index) == PieceStatus::InFlight) {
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
    if (_piecesStatus->GetStatus(index) == PieceStatus::OnDisk) {
        _piecesStatus->SetStatus(index, PieceStatus::NotFound);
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
    return _leaf.GetTree() == nullptr ? nullptr : _leaf.GetTree()->GetFileCache().GetFile(_leaf.GetTree()->GetCacheFolder() / GetCachePath());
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
        _leaf.GetTree()->NoteBlockOnDisk(_leaf, index);
        for (const auto& range : block->second) {
            if (range->GetOffset() != end || !file->Write(range->GetPackets(), range->GetSize(), range->GetOffset())) {
                break;
            }
            end += static_cast<off_t>(range->GetSize());
        }
    }
    auto freePackets = DropBlocks(index, index);
    (void)AddWritten(index, begin, std::min(end, begin + BlockSize));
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
    _leaf.GetTree()->NoteBlockOnDisk(_leaf, index);
    if (const int error = file->Write(data, offset); error != 0) {
        LOGGER() << "[BlockCache] " << "cache write failed, file: " << _leaf.GetName() << " offset: " << offset << " error: " << error;
        return false;
    }
    if (_piecesStatus->GetStatus(index) == PieceStatus::OnDisk) {
        return true;
    }
    if (_piecesStatus->GetStatus(index) == PieceStatus::Zero) {
        _piecesStatus->SetStatus(index, PieceStatus::NotFound);
    }
    return AddWritten(index, offset, offset + static_cast<off_t>(data.Size()));
}

bool BlockCache::AddWritten(std::size_t index, off_t begin, off_t end)
{
    if (begin >= end) {
        return true;
    }
    const bool fetching = _piecesStatus->GetStatus(index) == PieceStatus::InFlight;
    const auto [entry, isNew] = _written.try_emplace(index);
    auto& written = entry->second;
    if (const auto pending = _pendingJobs.find(index); isNew && fetching && pending != _pendingJobs.end()) {
        written.readsBefore = pending->second.size();
    }
    written.ranges.Add(begin, end);
    const auto blockBegin = static_cast<off_t>(index) * BlockSize;
    if (!fetching && written.ranges.Contains(blockBegin, blockBegin + BlockSize)) {
        _written.erase(entry);
        _piecesStatus->SetStatus(index, PieceStatus::OnDisk);
        return true;
    }
    return written.ranges.Count() <= MaxWrittenRanges;
}

void BlockCache::DropWritten(std::size_t index)
{
    const auto written = _written.extract(index);
    if (!written.empty() && _piecesStatus->GetStatus(index) == PieceStatus::InFlight) {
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
        if (index >= _piecesStatus->Size()) {
            return false;
        }
        if (_piecesStatus->GetStatus(index) != PieceStatus::OnDisk) {
            const auto written = _written.find(index);
            if (written == _written.end() || !written->second.ranges.Contains(offset, blockEnd)) {
                return false;
            }
        }
        offset = blockEnd;
    }
    return true;
}

std::pair<BlockCache::Merge, off_t> BlockCache::MergeBlock(std::size_t blockIndex, off_t offset, std::size_t size, Data& data)
{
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
    _leaf.GetTree()->NoteBlockOnDisk(_leaf, blockIndex);
    if (_piecesStatus->GetStatus(blockIndex) == PieceStatus::InFlight) {
        _piecesStatus->SetStatus(blockIndex, PieceStatus::NotFound);
    }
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
    for (std::size_t index = first; index <= last && index < _piecesStatus->Size(); ++index) {
        if (const auto block = _data.find(index); block != _data.end()) {
            for (const auto& range : block->second) {
                freePackets.splice(DropRange(range));
            }
            _data.erase(block);
        }
        // A block on disk, in flight or on its way to disk is stale as well:
        // fetch it again.
        DropWritten(index);
        if (_piecesStatus->GetStatus(index) == PieceStatus::InFlight) {
            MarkFetchStale(index);
        } else {
            _piecesStatus->SetStatus(index, PieceStatus::NotFound);
        }
        _evicting.erase(index);
    }
    return freePackets;
}

BlockCache::Data BlockCache::InvalidateDataCache()
{
    Data freePackets;
    for (auto& [blockIndex, ranges] : _data) {
        for (const auto& range : ranges) {
            freePackets.splice(DropRange(range));
        }
    }
    _data.clear();
    _evicting.clear();
    while (!_written.empty()) {
        DropWritten(_written.begin()->first);
    }
    const auto old = std::exchange(_piecesStatus, std::make_shared<PiecesStatus>((_size / BlockSize) + 1));
    for (std::size_t index = 0; index < old->Size(); ++index) {
        if (old->GetStatus(index) == PieceStatus::InFlight) {
            _piecesStatus->Grow(index + 1);
            _piecesStatus->SetStatus(index, PieceStatus::InFlight);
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
    if (index < _piecesStatus->Size() && _piecesStatus->GetStatus(index) == PieceStatus::OnDisk) {
        _piecesStatus->SetStatus(index, PieceStatus::NotFound);
    }
}

void BlockCache::RemoveCacheFile()
{
    if (!_hasCacheFile || _leaf.GetTree() == nullptr) {
        return;
    }
    const auto path = _leaf.GetTree()->GetCacheFolder() / GetCachePath();
    // Closed too: the space is freed when nobody has the file open.
    _leaf.GetTree()->GetFileCache().Remove(path);
    std::error_code errCode;
    std::filesystem::remove(path, errCode);
    _hasCacheFile = false;
    for (const auto index : _storing) {
        // It goes to the deleted file.
        _evicting.erase(index);
    }
    _leaf.GetTree()->NoteCacheFileRemoved(_diskBlocks.size());
    while (!_diskBlocks.empty()) {
        RemoveDiskBlock(*_diskBlocks.begin());
    }
}

std::shared_ptr<Leaf> BlockCache::FinishFetch()
{
    if (_fetches > 0) {
        --_fetches;
        if (_leaf.GetTree() != nullptr) {
            _leaf.GetTree()->NoteFetches(-1);
        }
        if (_fetches == 0) {
            return std::move(_fetchPin);
        }
    }
    return _leaf.shared_from_this();
}

} // namespace FastTransport::FileSystem
