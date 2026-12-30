#include "ResponseDirectoryJob.hpp"
#include <Tracy.hpp>

#include <algorithm>
#include <array>
#include <cerrno>
#include <climits>
#include <cstddef>
#include <cstdint>
#include <dirent.h>
#include <fcntl.h>
#include <filesystem>
#include <iterator>
#include <linux/openat2.h>
#include <memory>
#include <optional>
#include <stop_token>
#include <string>
#include <string_view>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/types.h>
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
#include "UnsentNames.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseDirectoryJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

using FileSystem::UnsentNames;

namespace {
    struct Entry {
        std::string name;
        struct stat status;
        std::string linkTarget;
        bool noXattrs = false;
    } __attribute__((aligned(128)));

    struct Content {
        std::vector<Entry> entries;
        // Whether none was left out.
        bool all = false;
        // Whether there are others after them.
        bool more = false;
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

    // All after `after`, sorted. Nothing if the directory cannot be read or has too many.
    // Not with std::filesystem: that makes a path of each name, and this is the main queue.
    std::optional<UnsentNames::Names> ReadNames(const std::filesystem::path& path, const std::string& after)
    {
        const std::unique_ptr<DIR, decltype([](DIR* open) { closedir(open); })> directory(opendir(path.c_str()));
        if (directory == nullptr) {
            return std::nullopt;
        }
        UnsentNames::Names names;
        std::size_t count = 0;
        errno = 0;
        while (const auto* const item = readdir(directory.get())) { // NOLINT(concurrency-mt-unsafe)
            const std::string_view name(std::data(item->d_name));
            if (name == "." || name == "..") {
                continue;
            }
            if (++count > ResponseDirectoryJob::MaxNames) {
                return std::nullopt;
            }
            if (name > after) {
                names.push_back({ .name = std::string(name), .mayBeDirectory = item->d_type == DT_DIR || item->d_type == DT_UNKNOWN });
            }
        }
        if (errno != 0) {
            return std::nullopt;
        }
        std::ranges::sort(names, {}, &UnsentNames::Name::name);
        return names;
    }

    Content ReadContent(const FileSystem::Leaf& leaf, const std::string& after, bool inParts, std::optional<UnsentNames::Names> names, UnsentNames& unsent)
    {
        const auto path = leaf.GetFullPath();
        FileSystem::NativeFile directory(path);
        directory.Open();
        if (!names) {
            names = unsent.Take(leaf, after);
        }
        if (!directory.IsOpened()) {
            return {};
        }
        // By their names in the open directory: with a path the kernel walks all of it for each call.
        const int handle = directory.GetHandle();
        if (!names) {
            names = ReadNames(path, after);
        }
        if (!names) {
            return {};
        }
        // The client may ask again, for parts.
        Content tooMuch { .entries = {}, .all = true, .more = true };
        if (!inParts && names->size() > ResponseDirectoryJob::MaxEntries) {
            return tooMuch;
        }
        Content content { .entries = {}, .all = true, .more = false };
        std::size_t size = 0;
        for (auto item = names->begin(); item != names->end(); ++item) {
            const auto& name = item->name;
            if (item->mayBeDirectory && IsMountPoint(directory, name)) {
                content.all = false;
                continue;
            }
            Entry entry { .name = name, .status = {}, .linkTarget = {}, .noXattrs = false };
            if (fstatat(handle, name.c_str(), &entry.status, AT_SYMLINK_NOFOLLOW) != 0) {
                if (errno != ENOENT) {
                    content.all = false;
                }
                continue;
            }
            if (S_ISLNK(entry.status.st_mode)) { // NOLINT(bugprone-signed-bitwise)
                std::array<char, PATH_MAX> target; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
                const ssize_t length = readlinkat(handle, name.c_str(), target.data(), target.size());
                entry.linkTarget.assign(target.data(), static_cast<std::size_t>(std::max<ssize_t>(length, 0)));
            }
            size += sizeof(entry.status) + entry.name.size() + entry.linkTarget.size();
            if (content.entries.size() == ResponseDirectoryJob::MaxEntries || size > ResponseDirectoryJob::MaxSize) {
                if (!inParts) {
                    return tooMuch;
                }
                content.more = true;
                names->erase(names->begin(), item);
                unsent.Keep(leaf, content.entries.back().name, std::move(*names));
                break;
            }
            entry.noXattrs = HasNoXattrs(handle, name);
            content.entries.push_back(std::move(entry));
        }
        return content;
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
    // Whether a part is of use, and the last name the client has.
    bool inParts = false;
    // Or where the part before ended, which the client does not have yet.
    bool goesOn = false;
    std::string after;
    reader >> inParts;
    reader >> goesOn;
    reader >> after;

    writer << MessageType::ResponseDirectory;
    writer << requestId;
    writer << inode;
    Leaf* const directory = reader.IsBad() ? nullptr : &GetLeaf(inode, fileTree);
    auto& unsent = fileTree.GetServerFiles().GetUnsentNames();
    std::optional<UnsentNames::Names> names;
    if (directory != nullptr && goesOn) {
        if (auto rest = unsent.TakeRest(*directory); rest) {
            after = std::move(rest->after);
            names = std::move(rest->names);
        }
    }
    writer << after;

    Content content;
    if (directory == nullptr || (goesOn && !names) || (ahead && IsMountPoint(*directory))) {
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
        content = ReadContent(*directory, after, inParts, std::move(names), unsent);
        for (const auto& [name, status, linkTarget, noXattrs] : content.entries) {
            Leaf& leaf = fileTree.GetServerFiles().BindEntry(*directory, name, status, FileTypeFromMode(status.st_mode), false);
            leaf.AddRef();
            writer << true;
            writer << name;
            WriteAttributes(writer, GetINode(leaf), status);
            writer << noXattrs;
            writer << linkTarget;
        }
    }
    writer << false;
    writer << content.all;
    writer << content.more;
    writer << (content.more && !content.entries.empty() ? content.entries.back().name : after);
    TRACER() << "Execute"
             << " request: " << requestId
             << " inode: " << inode
             << " after: " << after
             << " entries: " << content.entries.size();
    return {};
}

} // namespace FastTransport::TaskQueue
