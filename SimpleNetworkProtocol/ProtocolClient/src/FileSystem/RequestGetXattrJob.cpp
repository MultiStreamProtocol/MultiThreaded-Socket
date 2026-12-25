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

RequestGetXattrJob::RequestGetXattrJob(fuse_req_t request, fuse_ino_t inode, std::string name, std::size_t size, bool listTrusted)
    : _request(request)
    , _inode(inode)
    , _name(std::move(name))
    , _size(size)
    , _listTrusted(listTrusted)
{
    TRACER() << "Create";
}

FuseNetworkJob::Message RequestGetXattrJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestGetXattrJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request
             << " name: " << _name;
    NoteUsed(_inode);
    if (const auto* leaf = ToClientLeaf(_inode); leaf != nullptr && leaf->HasNoXattrs()) {
        auto* const request = FUSE_UNTRACK(_request);
        if (!_name.empty()) {
            FUSE_ASSERT_REPLY(fuse_reply_err(request, ENODATA));
        } else if (_size == 0) {
            FUSE_ASSERT_REPLY(fuse_reply_xattr(request, 0));
        } else {
            FUSE_ASSERT_REPLY(fuse_reply_buf(request, nullptr, 0));
        }
        return {};
    }

    OvertakeOthers(LocalChanges::ToLeaf(GetTree(), _inode));

    writer << MessageType::RequestGetXattr;
    writer << _request;
    writer << ToServerInode(_inode);
    writer << _name;
    writer << static_cast<std::uint64_t>(_size);
    writer << static_cast<std::uint8_t>(_listTrusted ? 1 : 0);

    return {};
}

} // namespace FastTransport::TaskQueue
