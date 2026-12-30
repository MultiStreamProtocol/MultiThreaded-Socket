#include "BlockCache.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <sys/types.h>
#include <utility>
#include <vector>

#include "BlockSize.hpp"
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
    // The block with the largest offset goes on past it: it ends there.
    off_t EndOfBlock(std::size_t index)
    {
        constexpr auto Largest = static_cast<std::uint64_t>(std::numeric_limits<off_t>::max());
        return static_cast<off_t>(std::min((static_cast<std::uint64_t>(index) + 1) * static_cast<std::uint64_t>(CacheBlockSize), Largest));
    }

    Protocol::PayloadParts MakeZeros(std::size_t size)
    {
        static constexpr std::array<std::byte, 4096> Zeros {};
        Protocol::PayloadParts parts;
        while (size != 0) {
            const std::size_t part = std::min(size, Zeros.size());
            parts.Add(std::span(Zeros).first(part));
            size -= part;
        }
        return parts;
    }
} // namespace

BlockCache::BlockCache(Leaf& leaf, std::atomic<std::uintmax_t>& size)
    : _leaf(leaf)
    , _size(size)
    , _piecesStatus((size / BlockSize) + 1)
{
}

BlockCache::~BlockCache() = default;

std::filesystem::path BlockCache::GetCachePath() const
{
    if (_cacheFile == nullptr) {
        auto name = FileCache::CacheFile::MakeName();
        _cacheFile = std::make_shared<const FileCache::CacheFile>(_leaf.GetTree() == nullptr ? std::move(name) : _leaf.GetTree()->GetCache().GetCacheFolder() / name);
    }
    return _cacheFile->GetPath().filename();
}

BlockCache::Data BlockCache::AddData(off_t offset, size_t size, Data&& data)
{
    auto freePackets = TakeReleasedRetiredPackets();
    const auto index = static_cast<std::size_t>(offset / BlockSize);
    if (offset % BlockSize != 0 || size == 0 || std::cmp_greater(size, BlockSize) || index >= _piecesStatus.Size()) {
        LOGGER() << "[BlockCache] " << "not a block, file: " << _leaf.GetName() << " offset: " << offset << " size: " << size;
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
    if (_disk.IsStoring(index) || !MayStoreFetched(index)) {
        // An older copy, or it would go over the client's own bytes.
        (void)FinishEviction(index, eviction);
        return false;
    }
    const auto last = _evicting.find(index);
    if (last == _evicting.end() || last->second != eviction) {
        return false;
    }
    _disk.BeginStore(index);
    return true;
}

void BlockCache::FinishStore(size_t index, std::uint64_t eviction, bool written)
{
    _disk.FinishStore(index);
    if (FinishEviction(index, eviction) && written) {
        _piecesStatus.SetStatus(index, PieceStatus::OnDisk);
    }
}

size_t BlockCache::GetFirstBlockIndex() const
{
    const auto first = std::ranges::find_if(_data, [](const auto& block) { return !block.second->IsPinned(); });
    return first == _data.end() ? SIZE_MAX : first->first;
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

void BlockCache::ForgetZeros(std::size_t index)
{
    if (GetStatus(index) == PieceStatus::Zero) {
        _piecesStatus.SetStatus(index, PieceStatus::NotFound);
        NoteZeros(index, static_cast<off_t>(index) * BlockSize);
    }
}

void BlockCache::NoteZeros(std::size_t index, off_t begin)
{
    auto& zerosFrom = _written[index].zerosFrom;
    zerosFrom = std::min(zerosFrom, begin);
}

off_t BlockCache::GetZerosFrom(std::size_t index) const
{
    const auto written = _written.find(index);
    return written == _written.end() ? EndOfBlock(index) : std::min(written->second.zerosFrom, EndOfBlock(index));
}

void BlockCache::StoreZeros(off_t offset, std::size_t size)
{
    if (size == 0) {
        return;
    }
    const off_t end = offset + static_cast<off_t>(size);
    const auto last = static_cast<std::size_t>((end - 1) / BlockSize);
    for (auto next = _written.lower_bound(static_cast<std::size_t>(offset / BlockSize)); next != _written.end() && next->first <= last;) {
        const std::size_t index = next->first;
        const auto& written = next->second;
        ++next; // AddWritten and DropBlocks may remove the entry
        for (const auto& [begin, gapEnd] : written.ranges.GetGaps(std::max(offset, written.zerosFrom), std::min(end, EndOfBlock(index)))) {
            const auto zeros = static_cast<std::size_t>(gapEnd - begin);
            if (!WriteToDisk(index, begin, MakeZeros(zeros)) || !AddWritten(index, begin, gapEnd)) {
                (void)DropBlocks(index, index); // nothing of it is in memory
                break;
            }
        }
    }
}

bool BlockCache::SetInFlight(size_t blockIndex)
{
    if (GetStatus(blockIndex) == PieceStatus::NotFound && !_evicting.contains(blockIndex)) {
        _piecesStatus.SetStatus(blockIndex, PieceStatus::InFlight);
        _fetches.Begin(_leaf.shared_from_this());
        _readAhead.NoteFetch(blockIndex, ReadAhead::clock::now());
        if (_leaf.GetTree() != nullptr) {
            _leaf.GetTree()->GetCache().NoteFetches(1);
        }
        return true;
    }
    return false;
}

BlockFetches::Finished BlockCache::FinishFetch(std::size_t blockIndex)
{
    if (_fetches.Any() && _leaf.GetTree() != nullptr) {
        _leaf.GetTree()->GetCache().NoteFetches(-1);
    }
    if (GetStatus(blockIndex) == PieceStatus::InFlight) {
        _piecesStatus.SetStatus(blockIndex, PieceStatus::NotFound);
    }
    _readAhead.NoteArrival(blockIndex, ReadAhead::clock::now());
    auto fetch = _fetches.Finish(blockIndex);
    if (fetch.leaf == nullptr) {
        fetch.leaf = _leaf.weak_from_this().lock();
    }
    return fetch;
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
    const bool keepsFirst = low % BlockSize != 0;
    if (keepsFirst) {
        if (GetStatus(first) == PieceStatus::InFlight) {
            freePackets.splice(DropBlocks(first, first));
        } else if (GetStatus(first) != PieceStatus::Zero) {
            freePackets.splice(KeepOnDisk(first, low));
            NoteZeros(first, static_cast<off_t>(low));
        }
    }
    const std::size_t firstZero = keepsFirst ? first + 1 : first;
    if (const std::size_t last = block(high); firstZero <= last) {
        freePackets.splice(ZeroBlocks(firstZero, last));
    }
    return freePackets;
}

BlockCache::Data BlockCache::ZeroBlocks(std::size_t first, std::size_t last)
{
    auto freePackets = DropBlocks(first, last);
    const auto inFlight = _piecesStatus.GetInFlight(first, last);
    _piecesStatus.SetRange(first, last, PieceStatus::Zero);
    for (const auto index : inFlight) {
        _piecesStatus.SetStatus(index, PieceStatus::InFlight);
    }
    return freePackets;
}

BlockCache::AppliedWrite BlockCache::ApplyWriteToCache(off_t offset, const Protocol::PayloadParts& data)
{
    Data freePackets;
    bool isOnDisk = true;
    const std::size_t size = data.Size();
    if (const auto end = static_cast<std::uintmax_t>(offset) + size; size != 0 && end > _size) {
        freePackets.splice(Extend(offset, end));
    }
    for (std::size_t done = 0; done < size;) {
        const auto index = static_cast<std::size_t>(offset / BlockSize);
        const std::size_t chunk = std::min(size - done, static_cast<std::size_t>(EndOfBlock(index) - offset));
        _piecesStatus.Grow(index + 1);
        ++_pendingWrites[index].count;
        freePackets.splice(MoveToDisk(index));
        const bool written = WriteToDisk(index, offset, data.Sub(done, chunk));
        if (!written || !NoteWritten(index, offset, chunk)) {
            freePackets.splice(DropBlocks(index, index));
        }
        isOnDisk = isOnDisk && written;
        offset += static_cast<off_t>(chunk);
        done += chunk;
    }
    return { .freePackets = std::move(freePackets), .file = isOnDisk && size != 0 ? _cacheFile : nullptr };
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
    NoteForgotten(index);
    _evicting.erase(index);
    auto freePackets = MoveToDisk(index);
    if (GetStatus(index) == PieceStatus::OnDisk) {
        _piecesStatus.SetStatus(index, PieceStatus::NotFound);
        (void)AddWritten(index, begin, static_cast<off_t>(end));
    }
    if (const auto written = _written.find(index); written != _written.end()) {
        written->second.ranges.Cut(static_cast<off_t>(end));
        if (written->second.ranges.Empty() && GetZerosFrom(index) == EndOfBlock(index)) {
            _written.erase(written);
        }
    }
    return freePackets;
}

bool BlockCache::MayStoreFetched(std::size_t index) const
{
    const auto pending = _pendingWrites.find(index);
    return pending == _pendingWrites.end() || !pending->second.rangesForgotten;
}

void BlockCache::ForgetPendingRanges(std::size_t first, std::size_t last)
{
    for (auto pending = _pendingWrites.lower_bound(first); pending != _pendingWrites.end() && pending->first <= last; ++pending) {
        pending->second.rangesForgotten = true;
    }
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
    if (const auto file = _disk.IsStoring(index) || !MayStoreFetched(index) ? nullptr : OpenCacheFile(); file != nullptr) {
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
    const auto file = _disk.IsStoring(index) ? nullptr : OpenCacheFile();
    if (file == nullptr) {
        return false;
    }
    _leaf.GetTree()->GetCache().NoteBlockOnDisk(_leaf, index);
    if (const int error = file->Write(data, offset); error != 0) {
        LOGGER() << "[BlockCache] " << "cache write failed, file: " << _leaf.GetName() << " offset: " << offset << " error: " << error;
        return false;
    }
    return true;
}

bool BlockCache::NoteWritten(std::size_t index, off_t offset, std::size_t size)
{
    if (GetStatus(index) == PieceStatus::OnDisk) {
        return true;
    }
    ForgetZeros(index);
    return AddWritten(index, offset, offset + static_cast<off_t>(size));
}

bool BlockCache::AddWritten(std::size_t index, off_t begin, off_t end)
{
    if (begin >= end) {
        return true;
    }
    const bool fetching = GetStatus(index) == PieceStatus::InFlight;
    const auto [entry, isNew] = _written.try_emplace(index);
    auto& written = entry->second;
    if (isNew && fetching) {
        written.readsBefore = _fetches.CountReads(index);
    }
    written.ranges.Add(begin, end);
    const auto blockBegin = static_cast<off_t>(index) * BlockSize;
    if (!fetching && written.ranges.Contains(blockBegin, EndOfBlock(index))) {
        _written.erase(entry);
        _piecesStatus.SetStatus(index, PieceStatus::OnDisk);
        return true;
    }
    return written.ranges.Count() <= MaxWrittenRanges;
}

void BlockCache::NoteForgotten(std::size_t index)
{
    if (index > 0 && GetStatus(index - 1) == PieceStatus::InFlight) {
        _fetches.MarkNextChanged(index - 1);
    }
}

void BlockCache::DropWritten(std::size_t index)
{
    const auto written = _written.extract(index);
    if (!written.empty() && GetStatus(index) == PieceStatus::InFlight) {
        // The answer may be older than what is dropped.
        _fetches.MarkStale(index, written.mapped().readsBefore);
    }
}

bool BlockCache::IsOnDisk(off_t offset, std::size_t size) const
{
    const off_t end = offset + static_cast<off_t>(size);
    while (offset < end) {
        const auto index = static_cast<std::size_t>(offset / BlockSize);
        const off_t blockEnd = std::min(end, EndOfBlock(index));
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
        return { begin, EndOfBlock(blockIndex) };
    }
    const auto gaps = written->second.ranges.GetGaps(begin, std::min(GetZerosFrom(blockIndex), static_cast<off_t>(_size.load())));
    return gaps.empty() ? std::pair { begin, begin } : std::pair { gaps.front().first, gaps.back().second };
}

bool BlockCache::HasMoreThanATail(std::size_t blockIndex) const
{
    const auto written = _written.find(blockIndex);
    if (written == _written.end()) {
        return false;
    }
    if (GetZerosFrom(blockIndex) != EndOfBlock(blockIndex)) {
        return true;
    }
    const auto begin = static_cast<off_t>(blockIndex) * BlockSize;
    const auto gaps = written->second.ranges.GetGaps(begin, EndOfBlock(blockIndex));
    return gaps.size() != 1 || gaps.front().second != EndOfBlock(blockIndex) || gaps.front().first - begin >= MaxTail;
}

std::pair<off_t, off_t> BlockCache::GetNeeded(std::size_t blockIndex, off_t offset, std::size_t size) const
{
    const auto blockBegin = static_cast<off_t>(blockIndex) * BlockSize;
    const off_t blockEnd = EndOfBlock(blockIndex);
    const auto fileEnd = static_cast<off_t>(_size.load());
    if (size > MaxPartialRead || HasMoreThanATail(blockIndex) || std::min(blockEnd, fileEnd) - blockBegin <= static_cast<off_t>(MaxPartialRead)) {
        return GetMissing(blockIndex);
    }
    const off_t readEnd = offset + std::min(static_cast<off_t>(std::max(size, PartialReadSize)), fileEnd - offset);
    const bool withNext = readEnd > blockEnd && GetStatus(blockIndex + 1) == PieceStatus::NotFound;
    return { std::max(offset, blockBegin), withNext ? readEnd : std::min(readEnd, blockEnd) };
}

std::pair<BlockCache::Merge, off_t> BlockCache::MergeBlock(std::size_t blockIndex, off_t offset, std::size_t size, off_t wanted, Data& data)
{
    const auto known = _written.find(blockIndex);
    const auto file = _disk.IsStoring(blockIndex) || !MayStoreFetched(blockIndex) ? nullptr : OpenCacheFile();
    if (file == nullptr) {
        (void)DropBlocks(blockIndex, blockIndex);
        return { Merge::FetchAgain, 0 };
    }
    // The next block can have newer bytes in the cache file. Those a truncate made zero
    // were not asked for.
    const off_t zerosFrom = std::max(offset, GetZerosFrom(blockIndex));
    const off_t end = std::min(offset + static_cast<off_t>(size), zerosFrom);
    const Protocol::PayloadParts fetched(data, 0, size);
    const auto gaps = (known == _written.end() ? ByteRanges() : known->second.ranges).GetGaps(offset, end);
    for (const auto& [gapBegin, gapEnd] : gaps) {
        if (file->Write(fetched.Sub(static_cast<std::size_t>(gapBegin - offset), static_cast<std::size_t>(gapEnd - gapBegin)), gapBegin) != 0) {
            (void)DropBlocks(blockIndex, blockIndex);
            return { Merge::FetchAgain, 0 };
        }
    }
    _leaf.GetTree()->GetCache().NoteBlockOnDisk(_leaf, blockIndex);
    (void)AddWritten(blockIndex, offset, end);
    wanted = std::min({ wanted, zerosFrom, static_cast<off_t>(_size.load()) });
    if (IsOnDisk(offset, static_cast<std::size_t>(std::max<off_t>(wanted - offset, 0)))) {
        return { Merge::Done, 0 };
    }
    const auto written = _written.find(blockIndex);
    if (written == _written.end()) {
        return { Merge::EndsEarly, offset };
    }
    const off_t runEnd = written->second.ranges.GetRunEnd(offset);
    if (written->second.ranges.GetEnd() <= runEnd) {
        return { Merge::EndsEarly, runEnd };
    }
    if (!HasPendingWrite(blockIndex)) {
        // The server has had all writes: its file got shorter, and what is known after
        // this end is old. Asked again with it, the same answer would come.
        (void)DropBlocks(blockIndex, blockIndex);
    }
    return { Merge::FetchAgain, 0 };
}

void BlockCache::KeepTail(std::size_t blockIndex, off_t offset, std::size_t size, Data& data)
{
    const std::size_t next = blockIndex + 1;
    const off_t begin = EndOfBlock(blockIndex);
    const off_t end = std::min({ offset + static_cast<off_t>(size), static_cast<off_t>(_size.load()), GetZerosFrom(next) });
    // Otherwise the block is here, or its own answer or copy is on its way.
    if (begin >= end || GetStatus(next) != PieceStatus::NotFound || _evicting.contains(next) || _disk.IsStoring(next) || !MayStoreFetched(next)) {
        return;
    }
    const auto file = OpenCacheFile();
    if (file == nullptr) {
        return;
    }
    const auto written = _written.find(next);
    const auto gaps = written == _written.end() ? std::vector { ByteRanges::Range { begin, end } } : written->second.ranges.GetGaps(begin, end);
    const Protocol::PayloadParts fetched(data, 0, size);
    for (const auto& [gapBegin, gapEnd] : gaps) {
        _leaf.GetTree()->GetCache().NoteBlockOnDisk(_leaf, next);
        if (file->Write(fetched.Sub(static_cast<std::size_t>(gapBegin - offset), static_cast<std::size_t>(gapEnd - gapBegin)), gapBegin) != 0) {
            return;
        }
        _piecesStatus.Grow(next + 1);
        (void)AddWritten(next, gapBegin, gapEnd);
    }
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
            if (const auto pending = _pendingWrites.find(index); pending != _pendingWrites.end() && --pending->second.count == 0) {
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

BlockCache::Data BlockCache::DropBlocks(std::size_t first, std::size_t last)
{
    // Not a step per block: the range may be a whole file of 8 EiB.
    Data freePackets;
    last = std::min(last, _piecesStatus.Size() - 1);
    if (first > last) {
        return freePackets;
    }
    for (auto block = _data.lower_bound(first); block != _data.end() && block->first <= last;) {
        freePackets.splice(DropRange(std::move(block->second)));
        block = _data.erase(block);
    }
    // NoteForgotten for each of them.
    if (last > 0) {
        for (const auto index : _piecesStatus.GetInFlight(first > 0 ? first - 1 : 0, last - 1)) {
            _fetches.MarkNextChanged(index);
        }
    }
    ForgetPendingRanges(first, last);
    // A block on disk, in flight or on its way to disk is stale as well:
    // fetch it again.
    for (auto written = _written.lower_bound(first); written != _written.end() && written->first <= last;) {
        const std::size_t index = written->first;
        ++written; // DropWritten removes the entry
        DropWritten(index);
    }
    // After DropWritten: the first MarkStale of a block counts.
    const auto inFlight = _piecesStatus.GetInFlight(first, last);
    _piecesStatus.SetRange(first, last, PieceStatus::NotFound);
    for (const auto index : inFlight) {
        _fetches.MarkStale(index, _fetches.CountReads(index));
        _piecesStatus.SetStatus(index, PieceStatus::InFlight);
    }
    _evicting.erase(_evicting.lower_bound(first), _evicting.upper_bound(last));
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
    ForgetPendingRanges(0, std::numeric_limits<std::size_t>::max());
    while (!_written.empty()) {
        DropWritten(_written.begin()->first);
    }
    const auto inFlight = _piecesStatus.GetInFlight(0, _piecesStatus.Size() - 1);
    _piecesStatus = PiecesStatus((_size / BlockSize) + 1);
    for (const auto index : inFlight) {
        _piecesStatus.Grow(index + 1);
        _piecesStatus.SetStatus(index, PieceStatus::InFlight);
        _fetches.MarkStale(index, _fetches.CountReads(index));
    }
    return freePackets;
}

std::optional<std::size_t> BlockCache::GetFirstFreeable() const
{
    return _disk.GetFirstFreeable([this](std::size_t index) { return HasPendingWrite(index); });
}

void BlockCache::RemoveDiskBlock(std::size_t index)
{
    _disk.Remove(index);
    NoteForgotten(index);
    DropWritten(index);
    if (index < _piecesStatus.Size() && GetStatus(index) == PieceStatus::OnDisk) {
        _piecesStatus.SetStatus(index, PieceStatus::NotFound);
    }
}

void BlockCache::RemoveCacheFile()
{
    for (auto& [index, pending] : _pendingWrites) {
        // Their bytes are in the file that is given up, if anywhere.
        pending.rangesForgotten = false;
    }
    if (_cacheFile == nullptr || _leaf.GetTree() == nullptr) {
        return;
    }
    // Closed too: the space is freed when nobody has the file open.
    _leaf.GetTree()->GetCache().GetFileCache().Remove(_cacheFile->GetPath());
    _cacheFile.reset();
    for (const auto index : _disk.GetStoring()) {
        // It goes to the deleted file.
        _evicting.erase(index);
    }
    _leaf.GetTree()->GetCache().NoteCacheFileRemoved(_disk.Count());
    while (const auto index = _disk.GetFirst()) {
        RemoveDiskBlock(*index);
    }
}

} // namespace FastTransport::FileSystem
