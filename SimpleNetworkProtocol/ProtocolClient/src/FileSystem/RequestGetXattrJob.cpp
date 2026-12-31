#include "RequestGetXattrJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <fuse3/fuse_lowlevel.h>
#include <stop_token>
#include <string>
#include <utility>

#include "ClientLeaf.hpp"
#include "FuseRequestTracker.hpp"
#include "Leaf.hpp"
#include "LocalChanges.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "ServerInode.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestGetXattrJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestGetXattrJob::RequestGetXattrJob(FileSystem::WaitingRequest request, fuse_ino_t inode, std::string name, std::size_t size, bool listTrusted)
    : _request(std::move(request))
    , _inode(inode)
    , _name(std::move(name))
    , _size(size)
    , _listTrusted(listTrusted)
{
    TRACER() << "Create";
}

bool RequestGetXattrJob::ReplyIfNone(FileSystem::WaitingRequest& request, fuse_ino_t inode, const std::string& name, std::size_t size)
{
    // The kernel holds the inode for the whole request.
    const auto* const leaf = ToClientLeaf(inode);
    if (leaf == nullptr || !leaf->Client().HasNoXattrs()) {
        return false;
    }
    if (!name.empty()) {
        FUSE_ASSERT_REPLY(fuse_reply_err(FUSE_UNTRACK(request), ENODATA));
    } else if (size == 0) {
        FUSE_ASSERT_REPLY(fuse_reply_xattr(FUSE_UNTRACK(request), 0));
    } else {
        FUSE_ASSERT_REPLY(fuse_reply_buf(FUSE_UNTRACK(request), nullptr, 0));
    }
    return true;
}

FuseNetworkJob::Message RequestGetXattrJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestGetXattrJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request
             << " name: " << _name;
    NoteUsed(_inode);
    // It may have become known since.
    if (ReplyIfNone(_request, _inode, _name, _size)) {
        return {};
    }

    OvertakeOthers(LocalChanges::ToLeaf(GetTree(), _inode));

    writer << MessageType::RequestGetXattr;
    writer << WaitForAnswer(std::move(_request));
    writer << ToServerInode(_inode);
    writer << _name;
    writer << static_cast<std::uint64_t>(_size);
    writer << static_cast<std::uint8_t>(_listTrusted ? 1 : 0);

    return {};
}

} // namespace FastTransport::TaskQueue
