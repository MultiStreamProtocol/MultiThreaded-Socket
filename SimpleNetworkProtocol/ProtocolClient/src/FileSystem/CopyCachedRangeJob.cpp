#include "CopyCachedRangeJob.hpp"

#include <Tracy.hpp>
#include <algorithm>
#include <bit>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <stop_token>
#include <sys/types.h>
#include <utility>

#include "DiskJob.hpp"
#include "FileCache/BufferView.hpp"
#include "FileCache/PinnedFuseBufVec.hpp"
#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "Leaf.hpp"
#include "NativeFile.hpp"
#include "ReadFuseBuffer.hpp"
#include "ReadPlan.hpp"
#include "RequestWriteJob.hpp"

namespace FastTransport::TaskQueue {

using FileCache::ReadPlan;
using FileSystem::FileCache::BufferView;

RangeCopy::RangeCopy(fuse_req_t request, const Place& from, const Place& destination, std::size_t length, std::shared_ptr<Protocol::SendPool> pool, Protocol::IPacket::List&& packets)
    : _request(request)
    , _from(from)
    , _to(destination)
    , _length(length)
    , _pool(std::move(pool))
    , _packets(std::move(packets))
{
}

RangeCopy::~RangeCopy() // NOLINT(bugprone-exception-escape)
{
    if (_request != nullptr) {
        // The client ends.
        FUSE_REPLY_SHUTDOWN(fuse_reply_err(FUSE_UNTRACK(_request), EIO));
    }
    _pool->GiveBack(std::move(_packets));
}

void RangeCopy::AskServer(ITaskScheduler& scheduler)
{
    scheduler.Schedule(std::make_unique<RequestCopyRangeJob>(std::exchange(_request, nullptr), _from, _to, _length));
}

void RangeCopy::Write(ITaskScheduler& scheduler, fuse_bufvec& source, std::size_t size)
{
    RequestWriteJob::LayOut(_packets, size);
    if (std::cmp_not_equal(ReadFuseBuffer(source, _packets, RequestWriteJob::DataOffset), size)) {
        AskServer(scheduler);
        return;
    }
    scheduler.Schedule(std::make_unique<RequestWriteJob>(scheduler, std::exchange(_request, nullptr), _to.inode, _to.file, _to.offset,
        RequestWriteJob::Prepare(*_pool, std::move(_packets), size)));
}

namespace {

    // The bytes are in the cache file, in memory, or both: read there.
    struct Source {
        BufferView memory;
        // Null if all are in memory.
        FileSystem::NativeFile::Ptr file;
        std::shared_ptr<const void> diskPin;
        std::size_t size;
        off_t offset;
        bool diskFirst;
    } __attribute__((aligned(128)));

    class ReadCopiedRangeJob : public DiskJob {
    public:
        ReadCopiedRangeJob(std::unique_ptr<RangeCopy> copy, Source source)
            : _copy(std::move(copy))
            , _source(std::move(source))
        {
        }

        Data ExecuteDisk(ITaskScheduler& scheduler, Data&& free) override
        {
            ZoneScopedN("ReadCopiedRangeJob::ExecuteDisk");
            const bool hasDisk = _source.file != nullptr;
            const std::size_t inMemory = _source.memory.spans.size();
            const auto buffers = FileSystem::FileCache::AllocateFuseBufVec(inMemory + (hasDisk ? 1 : 0));
            buffers->count = 0;
            buffers->idx = 0;
            buffers->off = 0;
            // NOLINTBEGIN(cppcoreguidelines-pro-bounds-constant-array-index, bugprone-invalid-enum-default-initialization)
            const auto addDisk = [&] {
                auto& buffer = buffers->buf[buffers->count++];
                buffer = {};
                buffer.size = _source.size - _source.memory.TotalSize();
                buffer.flags = std::bit_cast<fuse_buf_flags>(static_cast<unsigned int>(FUSE_BUF_IS_FD) | static_cast<unsigned int>(FUSE_BUF_FD_SEEK));
                buffer.fd = _source.file->GetHandle();
                buffer.pos = _source.diskFirst ? _source.offset : _source.offset + static_cast<off_t>(_source.memory.TotalSize());
            };
            if (hasDisk && _source.diskFirst) {
                addDisk();
            }
            for (const auto& span : _source.memory.spans) {
                auto& buffer = buffers->buf[buffers->count++];
                buffer = {};
                buffer.mem = const_cast<std::byte*>(span.data); // NOLINT(cppcoreguidelines-pro-type-const-cast)
                buffer.size = span.size;
            }
            // NOLINTEND(cppcoreguidelines-pro-bounds-constant-array-index, bugprone-invalid-enum-default-initialization)
            if (hasDisk && !_source.diskFirst) {
                addDisk();
            }
            _copy->Write(scheduler, *buffers, _source.size);
            return std::move(free);
        }

    private:
        std::unique_ptr<RangeCopy> _copy;
        Source _source;
    };

} // namespace

CopyCachedRangeJob::CopyCachedRangeJob(std::unique_ptr<RangeCopy> copy)
    : _copy(std::move(copy))
    , _inode(_copy->From().inode)
{
}

void CopyCachedRangeJob::ExecuteCachedTree(ITaskScheduler& scheduler, std::stop_token stop, FileTree& tree)
{
    ZoneScopedN("CopyCachedRangeJob::ExecuteCachedTree");
    if (stop.stop_requested()) {
        return;
    }
    auto& leaf = GetLeaf(_inode, tree);
    const off_t offset = _copy->From().offset;
    if (std::cmp_less_equal(leaf.GetSize(), offset)) {
        // The kernel thinks there is something.
        _copy->AskServer(scheduler);
        return;
    }
    auto& blocks = leaf.Blocks();
    const std::size_t size = std::min<std::uintmax_t>(_copy->GetLength(), leaf.GetSize() - static_cast<std::uintmax_t>(offset));
    // Zeros are read from the cache file here, like all that is not in memory.
    constexpr auto BlockSize = static_cast<std::size_t>(Leaf::BlockSize);
    for (std::size_t index = static_cast<std::size_t>(offset) / BlockSize; index <= (static_cast<std::size_t>(offset) + size - 1) / BlockSize; ++index) {
        blocks.ForgetZeros(index);
    }
    blocks.StoreZeros(offset, size);

    auto plan = FileCache::PlanRead(blocks, offset, size);
    Source source { .memory = std::move(plan.memory), .file = nullptr, .diskPin = nullptr, .size = size, .offset = offset, .diskFirst = plan.kind != ReadPlan::Kind::MemoryThenDisk };
    switch (plan.kind) {
    case ReadPlan::Kind::Memory:
        break;
    case ReadPlan::Kind::Disk:
    case ReadPlan::Kind::DiskThenMemory:
    case ReadPlan::Kind::MemoryThenDisk:
        source.file = tree.GetCache().OpenCacheFile(blocks);
        source.diskPin = blocks.PinDisk(offset, size);
        if (source.file != nullptr) {
            break;
        }
        [[fallthrough]];
    default:
        _copy->AskServer(scheduler);
        return;
    }
    tree.GetCache().NoteDataUsed(leaf, std::chrono::steady_clock::now());
    scheduler.Schedule(std::make_unique<ReadCopiedRangeJob>(std::move(_copy), std::move(source)));
}

} // namespace FastTransport::TaskQueue
