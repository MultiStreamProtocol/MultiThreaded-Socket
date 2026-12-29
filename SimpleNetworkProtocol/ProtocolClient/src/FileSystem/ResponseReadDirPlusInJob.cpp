#include "ResponseReadDirPlusInJob.hpp"
#include <Tracy.hpp>

#include <bit>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <functional>
#include <fuse3/fuse_lowlevel.h>
#include <linux/fuse.h>
#include <stop_token>
#include <string>
#include <sys/stat.h>
#include <unordered_map>
#include <utility>

#include "FileCache/PinnedFuseBufVec.hpp"
#include "FileKind.hpp"
#include "FileTree.hpp"
#include "FuseRequestTracker.hpp"
#include "ITaskScheduler.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "Xattr.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseReadDirPlusJobIn] " // NOLINT(cppcoreguidelines-macro-usage)

namespace {

using CheckEntry = std::function<void(FastTransport::FileSystem::Leaf&, fuse_ino_t, const struct stat&, bool noXattrs)>;
// Whether the entry may say less than the client knows of its file. Then the
// kernel gets the name only; the second argument is the server's inode.
using SkipEntry = std::function<bool(const FastTransport::FileSystem::Leaf&, std::uint64_t)>;

fuse_ino_t ResolveClientInode(std::string_view name, fuse_ino_t parentInode, FastTransport::FileSystem::Leaf& parentLeaf, const ::fuse_direntplus& entry, const CheckEntry& checkData)
{
    if (name == ".") {
        return parentInode;
    }
    if (name == "..") {
        const FastTransport::FileSystem::Leaf* grandparent = parentLeaf.GetParent();
        return (grandparent == nullptr)
            ? FUSE_ROOT_ID
            : reinterpret_cast<fuse_ino_t>(grandparent); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast, performance-no-int-to-ptr)
    }
    // readdirplus may be issued repeatedly for the same directory. Reuse the
    // existing Leaf while the name still refers to the same server Leaf —
    // otherwise the kernel-visible inode (= Leaf*) would change between
    // readdirplus calls and invalidate previously handed-out references. If
    // the server Leaf changed (file deleted and recreated), a new client Leaf
    // is created; see Leaf::AddOrReplaceChild.
    const auto type = FastTransport::TaskQueue::ToFileType(FastTransport::TaskQueue::ToFileKind(static_cast<mode_t>(entry.entry_out.attr.mode)));
    auto& child = parentLeaf.AddOrReplaceChild(
        std::filesystem::path(name), type, entry.entry_out.attr.size, entry.entry_out.nodeid);
    // Each direntplus entry given to the kernel increments its nlookup; track
    // that locally so the Leaf survives until the matching forget arrives.
    child.AddServerLookup();
    const auto inode = static_cast<fuse_ino_t>(reinterpret_cast<std::uintptr_t>(&child)); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    struct stat attr {};
    attr.st_mode = entry.entry_out.attr.mode;
    attr.st_size = static_cast<off_t>(entry.entry_out.attr.size);
    attr.st_mtim = { .tv_sec = static_cast<time_t>(entry.entry_out.attr.mtime), .tv_nsec = static_cast<long>(entry.entry_out.attr.mtimensec) }; // NOLINT(google-runtime-int)
    attr.st_nlink = entry.entry_out.attr.nlink;
    attr.st_uid = entry.entry_out.attr.uid;
    attr.st_gid = entry.entry_out.attr.gid;
    attr.st_rdev = entry.entry_out.attr.rdev;
    attr.st_atim = { .tv_sec = static_cast<time_t>(entry.entry_out.attr.atime), .tv_nsec = static_cast<long>(entry.entry_out.attr.atimensec) }; // NOLINT(google-runtime-int)
    attr.st_ctim = { .tv_sec = static_cast<time_t>(entry.entry_out.attr.ctime), .tv_nsec = static_cast<long>(entry.entry_out.attr.ctimensec) }; // NOLINT(google-runtime-int)
    child.Client().NoteLastAttributes(attr);
    checkData(child, inode, attr, (entry.entry_out.attr.flags & FastTransport::TaskQueue::NoXattrsFlag) != 0);
    return inode;
}

// WARNING: This walker decodes the kernel FUSE wire layout (struct fuse_direntplus
// from <linux/fuse.h>). The server constructs these buffers via fuse_add_direntry_plus
// from libfuse, which encodes the same layout. The two sides therefore stay in
// sync only as long as both are built against compatible libfuse/kernel headers.
// If libfuse ever switches to a non-public encoding, this code will silently
// produce garbage. Keep this parser the only place that touches the raw layout.
// Returns the offset after the last entry, or `next` without any.
off_t PopulateTreeAndPatchInodes(off_t next, fuse_ino_t parentInode, FastTransport::FileSystem::Leaf& parentLeaf, std::span<std::byte> payload, const SkipEntry& skip, const CheckEntry& checkData)
{
    constexpr size_t kNameOff = offsetof(::fuse_direntplus, dirent.name);
    size_t pos = 0;
    while (pos < payload.size()) {
        const auto entrySpan = payload.subspan(pos);
        if (entrySpan.size() < sizeof(::fuse_direntplus)) {
            break;
        }
        // The payload buffer has only byte alignment, so direct field access
        // through a fuse_direntplus* would be UB. Memcpy through an aligned
        // local copy to read namelen / patch inode fields.
        ::fuse_direntplus entry {};
        std::memcpy(&entry, entrySpan.data(), sizeof(entry));
        const uint32_t namelen = entry.dirent.namelen;
        if (namelen == 0 || entrySpan.size() < kNameOff + namelen) {
            break;
        }
        const auto nameSpan = entrySpan.subspan(kNameOff, namelen);
        const std::string_view name(reinterpret_cast<const char*>(nameSpan.data()), nameSpan.size()); // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)

        const auto known = parentLeaf.FindChild(std::string(name));
        const bool nameOnly = known != nullptr && skip(*known, entry.entry_out.nodeid);
        const fuse_ino_t localIno = nameOnly
            ? reinterpret_cast<fuse_ino_t>(known.get()) // NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
            : ResolveClientInode(name, parentInode, parentLeaf, entry, checkData);
        // Without a node the kernel ignores the attributes, and holds no reference.
        entry.entry_out.nodeid = nameOnly ? 0 : localIno;
        entry.entry_out.attr.ino = localIno;
        entry.entry_out.attr.flags &= ~FastTransport::TaskQueue::NoXattrsFlag;
        entry.dirent.ino = localIno;
        std::memcpy(entrySpan.data(), &entry, sizeof(entry));
        next = static_cast<off_t>(entry.dirent.off);

        pos += (kNameOff + namelen + (sizeof(uint64_t) - 1)) & ~(sizeof(uint64_t) - 1);
    }
    return next;
}

} // namespace

namespace FastTransport::TaskQueue {

ResponseInFuseNetworkJob::Message ResponseReadDirPlusInJob::ExecuteResponse(ITaskScheduler& scheduler, std::stop_token /*stop*/, FileTree& fileTree)
{
    ZoneScopedN("ResponseReadDirPlusInJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = 0;
    fuse_ino_t clientInode = 0;
    Message data;

    reader >> requestId;
    reader >> clientInode;

    TRACER() << "Execute"
             << " request: " << requestId;

    auto* const request = TakeRequest(scheduler, requestId);
    if (request == nullptr) {
        return {};
    }
    const auto sent = fileTree.GetClientSession().TakeSentRequest(requestId);

    std::uint32_t linkCount = 0;
    reader >> linkCount;
    // By the server's inode.
    std::unordered_map<std::uint64_t, std::string> linkTargets;
    for (std::uint32_t index = 0; index < linkCount && !reader.IsBad(); ++index) {
        std::uint64_t link = 0;
        std::string target;
        reader >> link >> target;
        linkTargets.insert_or_assign(link, std::move(target));
    }
    reader >> data;
    if (reader.IsBad()) {
        // Empty would mean the end of the directory.
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), EIO));
        return data;
    }

    auto buffVector = FileSystem::FileCache::AllocateFuseBufVec(data.size());
    buffVector->off = 0;
    buffVector->idx = 0;
    buffVector->count = data.size();

    Leaf& parentLeaf = GetLeaf(clientInode, fileTree);

    // A file whose data is not what the client knew. Every read the kernel
    // sends after this reply runs after the update, on the same shard; the
    // attributes the client keeps are as old as the data.
    const auto checkData = [&scheduler, &sent, &linkTargets](Leaf& leaf, fuse_ino_t inode, const struct stat& attr, bool noXattrs) {
        if (leaf.Client().ChangedSince(sent.changes)) {
            return;
        }
        const DataChange change = CheckData(leaf, attr);
        if (change != DataChange::None) {
            leaf.Client().InvalidateAttributes();
        }
        // The server watches the listed directory, so it tells of changes of the files in it, but
        // not of what happens in the directories.
        if (leaf.GetType() != std::filesystem::file_type::directory) {
            struct stat known = attr;
            leaf.Client().UpdateAttributes(known);
        }
        if (const auto target = linkTargets.find(leaf.GetServerInode()); target != linkTargets.end()) {
            leaf.Client().SetLinkTarget(target->second);
        }
        leaf.Client().SetNoXattrs(noXattrs);
        if (change == DataChange::None) {
            return;
        }
        UpdateData(scheduler, leaf, inode, static_cast<std::uintmax_t>(attr.st_size), change, nullptr, [](fuse_req_t) { return 0; });
    };

    // The listing overtook a change of the file.
    const auto skip = [&fileTree, &sent](const Leaf& leaf, std::uint64_t serverInode) {
        if (leaf.Client().GetLastRequest() <= sent.done) {
            return false;
        }
        // The server counted a lookup.
        fileTree.QueueServerForget(serverInode, 1);
        return true;
    };

    off_t next = sent.offset;
    int index = 0;
    for (auto& packet : data) {
        const auto payload = packet->GetPayload();

        auto& buffer = buffVector->buf[index++]; // NOLINT(cppcoreguidelines-pro-bounds-constant-array-index)
        buffer.mem = payload.data();
        buffer.size = payload.size();
        buffer.flags = std::bit_cast<fuse_buf_flags>(0);
        buffer.pos = 0;

        next = PopulateTreeAndPatchInodes(next, clientInode, parentLeaf, payload, skip, checkData);
    }

    if (sent.offset >= 0) {
        parentLeaf.NoteListed(sent.offset, next, sent.changes);
    }

    FUSE_ASSERT_REPLY(fuse_reply_data(FUSE_UNTRACK(request), buffVector.get(), fuse_buf_copy_flags::FUSE_BUF_SPLICE_MOVE));

    return data;
}

} // namespace FastTransport::TaskQueue
