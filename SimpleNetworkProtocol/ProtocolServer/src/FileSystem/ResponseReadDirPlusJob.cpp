#include "ResponseReadDirPlusJob.hpp"
#include <Tracy.hpp>

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <stop_token>
#include <string>
#include <sys/stat.h>
#include <system_error>
#include <utility>
#include <vector>

#include "DirectoryEntryWriter.hpp"
#include "Leaf.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "RemoteFileHandle.hpp"
#include "ResponseFuseNetworkJob.hpp"
#include "ServerXattr.hpp"
#include "Xattr.hpp"

#define TRACER() TRACE_LOGGER() << "[ResponseReadDirPlusJob] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

namespace {
    // Of one page. The client asks for the others when it needs them.
    constexpr std::size_t MaxLinkTargets = std::size_t { 64 } * 1024;

    // Sorted, so that an offset the client has from the last run of the server
    // still fits if nothing changed. After an error: what was read so far.
    std::vector<std::string> ReadNames(const FileSystem::Leaf& directory)
    {
        std::vector<std::string> names;
        std::error_code error;
        for (std::filesystem::directory_iterator entry(directory.GetFullPath(), error); !error && entry != std::filesystem::directory_iterator(); entry.increment(error)) {
            std::string name = entry->path().filename().native();
            // One entry that fails does not end the reading.
            std::error_code ignored;
            const auto type = entry->symlink_status(ignored).type();
            if (type == std::filesystem::file_type::regular || type == std::filesystem::file_type::directory || type == std::filesystem::file_type::symlink
                || directory.Find(name).has_value()) {
                names.push_back(std::move(name));
            }
        }
        if (error) {
            LOGGER() << "[ResponseReadDirPlusJob] " << "cannot read " << directory.GetFullPath() << ": " << error.message();
        }
        std::ranges::sort(names);
        return names;
    }

    // The names the page at `offset` is taken from. The directory is read when a
    // listing begins, or if the names are not `kept`: the server was started anew.
    const std::vector<std::string>& GetNames(std::optional<std::vector<std::string>>& kept, const FileSystem::Leaf& directory, off_t offset)
    {
        if (offset <= 0 || !kept.has_value()) {
            return kept.emplace(ReadNames(directory));
        }
        return *kept;
    }
} // namespace

ResponseFuseNetworkJob::Message ResponseReadDirPlusJob::ExecuteResponse(std::stop_token /*stop*/, Writer& writer, FileTree& fileTree)
{
    ZoneScopedN("ResponseReadDirPlusJob::ExecuteResponse");
    auto& reader = GetReader();
    std::uint64_t requestId = NoWaitingRequest;
    std::uint64_t clientInode = 0;
    std::uint64_t inode = 0;
    size_t size = 0;
    off_t offset = 0;
    FileSystem::RemoteFileId remoteFile = FileSystem::RemoteFileId::Invalid;
    reader >> requestId;
    reader >> clientInode;
    reader >> inode;
    reader >> size;
    reader >> offset;
    reader >> remoteFile;

    TRACER() << "Execute"
             << " request: " << requestId
             << " inode: " << inode
             << " size: " << size
             << " offset: " << offset
             << " file: " << remoteFile;

    if (reader.IsBad()) {
        // The answer to a readdir has no error, and an empty one would mean an empty
        // directory. The client fails any request with the error of this message.
        writer << MessageType::ResponseGetAttr;
        writer << requestId;
        writer << EIO;
        return {};
    }

    writer << MessageType::ResponseReadDirPlus;
    writer << requestId;
    writer << clientInode;

    Protocol::DirectoryEntryWriter direcotoryWriter(writer.GetDataPackets(99));

    auto& parent = GetLeaf(inode, fileTree);
    // Not the listed directories: the kernel keeps their entries for a second
    // only, and asks again when they are used.
    fileTree.GetServerFiles().WatchDirectory(parent);
    size_t writedSize = 0;
    if (offset < 1) {
        struct stat stbuf {};
        memset(&stbuf, 0, sizeof(stbuf));
        stat(parent.GetFullPath().c_str(), &stbuf);
        stbuf.st_ino = inode;
        writedSize += direcotoryWriter.AddDirectoryEntryPlus(".", &stbuf, 1, 0);
    }

    if (offset < 2) {
        struct stat stbuf {};
        memset(&stbuf, 0, sizeof(stbuf));
        stbuf.st_ino = 1;
        writedSize += direcotoryWriter.AddDirectoryEntryPlus("..", &stbuf, 2, 0);
    }

    const auto handle = fileTree.GetServerFiles().GetRemoteFileHandleRegistry().Acquire(remoteFile);
    // Without a handle the names are for this page only.
    std::optional<std::vector<std::string>> pageNames;
    auto* kept = &pageNames;
    if (auto* const openDirectory = handle.get(); openDirectory != nullptr) {
        kept = &openDirectory->names;
    }
    const auto& names = GetNames(*kept, parent, offset);
    const auto directory = parent.GetFullPath();
    std::vector<std::pair<std::uint64_t, std::string>> linkTargets;
    std::size_t linkTargetsSize = 0;

    // "." has the offset 1, ".." 2, and the first name 3.
    for (auto index = static_cast<std::size_t>(offset <= 2 ? 0 : offset - 2); index < names.size() && writedSize + direcotoryWriter.GetEntryPlusSize(names[index]) < size; ++index) {
        const std::string& name = names[index];
        struct stat stbuf {};
        const auto path = directory / name;
        if (lstat(path.c_str(), &stbuf) != 0 && (errno == ENOENT || errno == ENOTDIR)) {
            // Gone since the names were read. The offsets of the others stay.
            continue;
        }
        Leaf& child = fileTree.GetServerFiles().BindEntry(parent, name, stbuf, FileTypeFromMode(stbuf.st_mode), false);
        stbuf.st_ino = GetINode(child);
        writedSize += direcotoryWriter.AddDirectoryEntryPlus(name, &stbuf, static_cast<off_t>(index) + 3, HasNoXattrs(path) ? NoXattrsFlag : 0);
        child.AddRef();
        if (S_ISLNK(stbuf.st_mode) && linkTargetsSize < MaxLinkTargets) { // NOLINT(bugprone-signed-bitwise)
            std::error_code error;
            auto target = std::filesystem::read_symlink(path, error).native();
            if (!error) {
                linkTargetsSize += target.size();
                linkTargets.emplace_back(GetINode(child), std::move(target));
            }
        }
    }

    auto entries = direcotoryWriter.GetWritedPackets();
    writer.AddFreePackets(direcotoryWriter.GetPackets());
    // Not in the entries: the kernel gets those as they are.
    writer << static_cast<std::uint32_t>(linkTargets.size());
    for (const auto& [link, target] : linkTargets) {
        writer << link << target;
    }
    writer << std::move(entries);

    return {};
}

} // namespace FastTransport::TaskQueue
