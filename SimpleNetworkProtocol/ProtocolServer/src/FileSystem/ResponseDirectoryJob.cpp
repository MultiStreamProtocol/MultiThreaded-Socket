#include "ResponseDirectoryJob.hpp"
#include <Tracy.hpp>

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <fcntl.h>
#include <filesystem>
#include <linux/openat2.h>
#include <stop_token>
#include <string>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <system_error>
#include <unistd.h>
#include <utility>
#include <vector>

#include "FileTree.hpp"
#include "IDirectoryWatcher.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "NativeFile.hpp"
#include "ServerXattr.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseDirectoryJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

namespace {
    struct Entry {
        std::string name;
        struct stat status;
        std::string linkTarget;
    } __attribute__((aligned(128)));

    struct Content {
        std::vector<Entry> entries;
        // Whether these are all.
        bool complete = false;
    } __attribute__((aligned(32)));

    // Something else is mounted on the entry. It may be the client of this very server: then
    // asking for its attributes would wait for the client, which waits for this answer.
    bool IsMountPoint(const FileSystem::NativeFile& directory, const std::string& name)
    {
        open_how how {};
        how.flags = O_PATH | O_NOFOLLOW | O_CLOEXEC; // NOLINT(bugprone-signed-bitwise)
        how.resolve = RESOLVE_NO_XDEV;
        const auto file = static_cast<int>(syscall(SYS_openat2, directory.GetHandle(), name.c_str(), &how, sizeof(how))); // NOLINT(cppcoreguidelines-pro-type-vararg,hicpp-vararg)
        if (file >= 0) {
            close(file);
            return false;
        }
        return errno == EXDEV;
    }

    // The same for a directory itself, by its name in the parent.
    bool IsMountPoint(const FileSystem::Leaf& directory)
    {
        if (directory.GetParent() == nullptr) {
            return false;
        }
        const auto path = directory.GetFullPath();
        FileSystem::NativeFile parent(path.parent_path());
        parent.Open();
        return !parent.IsOpened() || IsMountPoint(parent, path.filename().native());
    }

    // Nothing if the directory cannot be read or has too much in it.
    Content ReadContent(const std::filesystem::path& path)
    {
        FileSystem::NativeFile directory(path);
        directory.Open();
        if (!directory.IsOpened()) {
            return {};
        }
        Content content { .entries = {}, .complete = true };
        std::size_t size = 0;
        std::error_code error;
        for (std::filesystem::directory_iterator item(path, error); !error && item != std::filesystem::directory_iterator(); item.increment(error)) {
            Entry entry { .name = item->path().filename().native(), .status = {}, .linkTarget = {} };
            std::error_code ignored;
            // The type comes with the name.
            if (item->symlink_status(ignored).type() == std::filesystem::file_type::directory && IsMountPoint(directory, entry.name)) {
                content.complete = false;
                continue;
            }
            if (lstat(item->path().c_str(), &entry.status) != 0) {
                if (errno != ENOENT) {
                    content.complete = false;
                }
                continue;
            }
            if (S_ISLNK(entry.status.st_mode)) { // NOLINT(bugprone-signed-bitwise)
                entry.linkTarget = std::filesystem::read_symlink(item->path(), ignored).native();
            }
            size += sizeof(entry.status) + entry.name.size() + entry.linkTarget.size();
            if (content.entries.size() == ResponseDirectoryJob::MaxEntries || size > ResponseDirectoryJob::MaxSize) {
                return {};
            }
            content.entries.push_back(std::move(entry));
        }
        return error ? Content {} : content;
    }
} // namespace

ResponseFuseNetworkJob::Message ResponseDirectoryJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseDirectoryJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = 0;
    std::uint64_t inode = 0;
    reader >> requestId;
    reader >> inode;
    // The application has not asked for anything in it.
    bool ahead = false;
    reader >> ahead;

    writer << MessageType::ResponseDirectory;
    writer << requestId;
    writer << inode;

    Content content;
    Leaf* const directory = reader.IsBad() ? nullptr : &GetLeaf(inode, fileTree);
    if (directory == nullptr || (ahead && IsMountPoint(*directory))) {
        writer << false;
    } else {
        // Before it is read: what changes later is told.
        fileTree.GetServerFiles().WatchDirectory(*directory);
        const auto path = directory->GetFullPath();
        struct stat own {};
        const bool hasStatus = directory->Server().GetWatch() != FileSystem::IDirectoryWatcher::NotWatched && lstat(path.c_str(), &own) == 0;
        writer << hasStatus;
        if (hasStatus) {
            WriteStatus(writer, inode, own, path);
        }
        content = ReadContent(path);
        for (const auto& [name, status, linkTarget] : content.entries) {
            Leaf& leaf = fileTree.GetServerFiles().BindEntry(*directory, name, status, FileTypeFromMode(status.st_mode), false);
            leaf.AddRef();
            writer << true;
            writer << name;
            WriteAttributes(writer, GetINode(leaf), status);
            writer << HasNoXattrs(path / name);
            writer << linkTarget;
        }
    }
    writer << false;
    writer << content.complete;
    TRACER() << "Execute"
             << " request: " << requestId
             << " inode: " << inode
             << " entries: " << content.entries.size();
    return {};
}

} // namespace FastTransport::TaskQueue
