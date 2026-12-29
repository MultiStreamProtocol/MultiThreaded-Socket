#include "SendNotifyInvalEntryJob.hpp"

#include <cstdint>
#include <memory>
#include <stop_token>
#include <string>
#include <sys/stat.h>
#include <utility>

#include "FileTree.hpp"
#include "Inode.hpp"
#include "Leaf.hpp"
#include "MessageType.hpp"
#include "ResponseFuseNetworkJob.hpp"

namespace FastTransport::TaskQueue {

SendNotifyInvalEntryJob::SendNotifyInvalEntryJob(std::uint64_t parentServerInode, std::string name)
    : _parentServerInode(parentServerInode)
    , _name(std::move(name))
{
}

ResponseFuseNetworkJob::Message SendNotifyInvalEntryJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    writer << MessageType::NotifyInvalEntry;
    writer << _parentServerInode;
    writer << _name;

    const auto parent = _parentServerInode == FileSystem::RootInode ? fileTree.GetRoot().shared_from_this() : fileTree.GetServerFiles().FindIssuedLeaf(_parentServerInode);
    if (parent != nullptr && !parent->IsDetached()) {
        const auto path = parent->GetFullPath() / _name;
        struct stat status {};
        if (lstat(path.c_str(), &status) == 0) {
            Leaf& leaf = fileTree.GetServerFiles().BindEntry(*parent, _name, status, FileTypeFromMode(status.st_mode), false);
            // The client gives it back like that of a lookup.
            leaf.AddRef();
            writer << true;
            WriteStatus(writer, GetINode(leaf), status, path);
            return {};
        }
    }
    writer << false;
    return {};
}

} // namespace FastTransport::TaskQueue
