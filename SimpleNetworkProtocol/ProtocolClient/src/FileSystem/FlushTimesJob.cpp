#include "FlushTimesJob.hpp"
#include <Tracy.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <memory>
#include <stop_token>
#include <vector>

#include "FileAttributes.hpp"
#include "FileTree.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "PayloadSize.hpp"

#define TRACER() TRACE_LOGGER() << "[FlushTimesJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

namespace {
    struct Entry {
        std::uint64_t serverInode;
        FileSystem::PendingTimes times;
    } __attribute__((aligned(64)));
} // namespace

FlushTimesJob::FlushTimesJob(FileSystem::FileTree& tree)
    : _tree(tree)
{
}

std::size_t FlushTimesJob::GetWriterPacketsNeeded() const
{
    // Inode, two times and a flag for each (see ExecuteMain), and a packet
    // for the header.
    static constexpr std::size_t EntrySize = sizeof(std::uint64_t) + (2 * (sizeof(bool) + sizeof(timespec)));
    return (std::min(_tree.GetClientSession().PendingTimesCount(), MaxFiles) * EntrySize / Protocol::DefaultPayloadSize) + 2;
}

FuseNetworkJob::Message FlushTimesJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("FlushTimesJob::ExecuteMain");
    if (!_tree.GetClientSession().HasPendingTimes()) {
        return {};
    }

    std::vector<Entry> entries;
    for (const auto& leaf : _tree.GetClientSession().TakePendingTimes()) {
        if (entries.size() == MaxFiles) {
            _tree.GetClientSession().AddPendingTimes(leaf);
            continue;
        }
        // Without lookups there the server inode may be gone: the times are
        // dropped.
        const FileSystem::PendingTimes times = leaf->Client().TakePendingTimes();
        // A file unlinked meanwhile has no name left on the server.
        if (times.Empty() || !leaf->HasServerLookups() || !leaf->HasServerInode() || leaf->IsDetached()) {
            continue;
        }
        if (times.hasMtime) {
            leaf->Client().NoteMtimeSent(times.mtime);
        }
        GetContext().Need(*leaf);
        KeepOrder(leaf.get());
        entries.push_back({ .serverInode = leaf->GetServerInode(), .times = times });
    }
    TRACER() << "files: " << entries.size();
    if (entries.empty()) {
        return {};
    }

    writer << MessageType::RequestSetTimes;
    writer << entries.size();
    for (const auto& entry : entries) {
        writer << entry.serverInode;
        writer << entry.times.hasAtime;
        writer << entry.times.atime;
        writer << entry.times.hasMtime;
        writer << entry.times.mtime;
    }
    return {};
}

} // namespace FastTransport::TaskQueue
