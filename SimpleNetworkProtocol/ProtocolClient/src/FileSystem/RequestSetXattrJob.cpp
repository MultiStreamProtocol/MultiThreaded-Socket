#include "RequestSetXattrJob.hpp"
#include <Tracy.hpp>

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <optional>
#include <stop_token>
#include <string>
#include <utility>

#include "ClientLeaf.hpp"
#include "Leaf.hpp"
#include "LocalChanges.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "PayloadSize.hpp"
#include "ServerInode.hpp"

#define TRACER() TRACE_LOGGER() << "[RequestSetXattrJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

RequestSetXattrJob::RequestSetXattrJob(FileSystem::WaitingRequest request, fuse_ino_t inode, std::string name, std::optional<std::string> value, int flags)
    : _request(std::move(request))
    , _inode(inode)
    , _name(std::move(name))
    , _value(std::move(value))
    , _flags(flags)
{
    TRACER() << "Create";
}

std::size_t RequestSetXattrJob::GetWriterPacketsNeeded() const
{
    // The header of the message and the fields around the two strings.
    constexpr std::size_t Fields = 256;
    return ((_name.size() + (_value ? _value->size() : 0) + Fields) / Protocol::DefaultPayloadSize) + 1;
}

FuseNetworkJob::Message RequestSetXattrJob::ExecuteMain(std::stop_token /*stop*/, Writer& writer)
{
    ZoneScopedN("RequestSetXattrJob::ExecuteMain");
    TRACER() << "Execute"
             << " request: " << _request
             << " name: " << _name;
    NoteUsed(_inode);
    // It changes the ctime.
    InvalidateAttributes(GetTree(), _inode);

    auto* const leaf = LocalChanges::ToLeaf(GetTree(), _inode);
    if (leaf != nullptr && leaf->GetType() == std::filesystem::file_type::regular) {
        KeepFileOrder(*leaf);
    } else {
        KeepOrder(leaf);
    }
    NoteRequestSent();
    NoteInodeSent(_inode);
    writer << MessageType::RequestSetXattr;
    writer << WaitForAnswer(std::move(_request));
    writer << ToServerInode(_inode);
    writer << _name;
    writer << static_cast<std::uint8_t>(_value ? 1 : 0);
    writer << _flags;
    writer << _value.value_or(std::string());

    return {};
}

} // namespace FastTransport::TaskQueue
