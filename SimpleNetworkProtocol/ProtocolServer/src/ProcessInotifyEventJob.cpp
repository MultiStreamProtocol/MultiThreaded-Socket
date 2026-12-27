#include "ProcessInotifyEventJob.hpp"

#include <cstdint>
#include <filesystem>
#include <memory>
#include <stop_token>
#include <sys/stat.h>
#include <system_error>
#include <utility>

#include "FileKind.hpp"
#include "FileSystem/SendNotifyInvalAllJob.hpp"
#include "FileSystem/SendNotifyInvalEntryJob.hpp"
#include "FileSystem/SendNotifyInvalInodeJob.hpp"
#include "FileTree.hpp"
#include "ITaskScheduler.hpp"
#include "Inode.hpp"
#include "InotifyWatcher.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"

#define TRACER() TRACE_LOGGER() << "[ProcessInotifyEventJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

namespace {

    // Walk path components from root downwards. O(depth * log(width)) instead of
    // the O(tree size) DFS that the previous FindLeafByPath did.
    // The paths are compared as text: a symbolic link is an entry of its own,
    // wherever it leads. That needs the watcher and the tree to be given the
    // same path of the root, which both then begin their paths with.
    FileSystem::Leaf* ResolvePath(FileSystem::FileTree& fileTree, const std::filesystem::path& target)
    {
        const std::filesystem::path rootPath = fileTree.GetRoot().GetFullPath();
        const std::filesystem::path rel = target.lexically_relative(rootPath);
        if (rel.empty() || *rel.begin() == "..") {
            return nullptr;
        }
        FileSystem::Leaf* node = &fileTree.GetRoot();
        if (rel == ".") {
            return node;
        }
        for (const auto& part : rel) {
            const auto child = node->FindChild(part.string());
            if (child == nullptr) {
                return nullptr;
            }
            node = child.get();
        }
        return node;
    }

    // inotify events arrive after the fact: by the time one is processed the
    // name may have changed again, e.g. a file the client unlinked and then
    // created anew. The request handlers already updated the tree, so an
    // event that contradicts the disk is stale and must not undo that.
    bool ExistsOnDisk(const std::filesystem::path& path)
    {
        std::error_code errCode;
        return std::filesystem::symlink_status(path, errCode).type() != std::filesystem::file_type::not_found;
    }

    // The client knows the root as RootInode, the other Leaves by their
    // server inode.
    std::uint64_t WireInode(FileSystem::FileTree& fileTree, const FileSystem::Leaf& leaf)
    {
        return &leaf == &fileTree.GetRoot() ? FileSystem::RootInode : leaf.GetServerInode();
    }

} // namespace

ProcessInotifyEventJob::ProcessInotifyEventJob(FileSystem::WatchEvent event, FileSystem::FileTree& fileTree)
    : _event(std::move(event))
    , _fileTree(fileTree)
{
}

void ProcessInotifyEventJob::ExecuteMainRead(std::stop_token /*stop*/, ITaskScheduler& scheduler)
{
    FileSystem::FileTree& fileTree = _fileTree.get();
    if (_event.type == FileSystem::WatchEventType::Overflow) {
        scheduler.Schedule(std::make_unique<SendNotifyInvalAllJob>());
        return;
    }
    // The echo of a change the client made: its tree and its kernel already
    // have it (see FileSystem::OwnChanges).
    if (fileTree.GetServerFiles().GetOwnChanges().IsOwnChange(_event.path)) {
        TRACER() << "Own change, ignored: " << _event.path;
        return;
    }
    switch (_event.type) {
    case FileSystem::WatchEventType::Overflow:
        break; // above
    case FileSystem::WatchEventType::Modified: {
        const FileSystem::Leaf* const leaf = ResolvePath(fileTree, _event.path);
        if (leaf != nullptr) {
            TRACER() << "Modified: " << _event.path;
            scheduler.Schedule(std::make_unique<SendNotifyInvalInodeJob>(WireInode(fileTree, *leaf)));
        }
        break;
    }
    case FileSystem::WatchEventType::Created:
    case FileSystem::WatchEventType::MovedTo: {
        FileSystem::Leaf* const parentLeaf = ResolvePath(fileTree, _event.path.parent_path());
        if (parentLeaf == nullptr) {
            break;
        }
        if (!ExistsOnDisk(_event.path)) {
            TRACER() << "Stale create event, ignored: " << _event.path;
            break;
        }
        TRACER() << "Created: " << _event.path;
        std::error_code errCode;
        const auto fileType = std::filesystem::symlink_status(_event.path, errCode).type();
        struct stat status {};
        if (errCode || lstat(_event.path.c_str(), &status) != 0) {
            break;
        }
        const std::uintmax_t resolvedSize = S_ISREG(status.st_mode) ? static_cast<std::uintmax_t>(status.st_size) : 0; // NOLINT(bugprone-signed-bitwise)
        FileSystem::Leaf& newLeaf = fileTree.GetServerFiles().BindEntry(*parentLeaf, _event.name.string(), status, fileType, false);
        const std::uint64_t newServerInode = fileTree.GetServerFiles().IssueServerInode(newLeaf);
        const std::uint64_t parentServerInode = WireInode(fileTree, *parentLeaf);
        scheduler.Schedule(std::make_unique<SendNotifyInvalEntryJob>(
            _event.type, parentServerInode, _event.name.string(), newServerInode, resolvedSize, ToFileKind(fileType)));
        scheduler.Schedule(std::make_unique<SendNotifyInvalInodeJob>(parentServerInode));
        break;
    }
    case FileSystem::WatchEventType::Deleted:
    case FileSystem::WatchEventType::MovedFrom: {
        FileSystem::Leaf* const parentLeaf = ResolvePath(fileTree, _event.path.parent_path());
        if (parentLeaf == nullptr) {
            break;
        }
        if (ExistsOnDisk(_event.path)) {
            TRACER() << "Stale delete event, ignored: " << _event.path;
            break;
        }
        TRACER() << "Deleted: " << _event.path;
        const std::uint64_t parentServerInode = WireInode(fileTree, *parentLeaf);
        auto nameStr = _event.name.string();
        parentLeaf->RemoveChild(nameStr);
        scheduler.Schedule(std::make_unique<SendNotifyInvalEntryJob>(
            _event.type, parentServerInode, std::move(nameStr), 0, 0, FileKind::Regular));
        scheduler.Schedule(std::make_unique<SendNotifyInvalInodeJob>(parentServerInode));
        break;
    }
    }
}

} // namespace FastTransport::TaskQueue
