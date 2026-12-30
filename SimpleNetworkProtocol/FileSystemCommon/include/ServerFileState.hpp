#pragma once

#include <memory>
#include <optional>
#include <sys/types.h>
#include <utility>
#include <vector>

#include "IDirectoryWatcher.hpp"
#include "RemoteFileHandle.hpp"

namespace FastTransport::FileSystem {

// What the server keeps for a file or directory of the tree: which file on the disk it is,
// who has it open, and its watch. Main queue only.
class ServerFileState {
public:
    // The device and the inode, to find the Leaf by when the file turns up under
    // another name (ServerFiles::NoteFileId).
    using FileId = std::pair<dev_t, ino_t>;
    [[nodiscard]] const std::optional<FileId>& GetFileId() const noexcept { return _fileId; }
    void SetFileId(const std::optional<FileId>& fileId) noexcept { _fileId = fileId; }

    // The open handles of the file or directory. An unlinked one is reached through
    // them, its name is gone or another file's.
    void NoteOpened(const std::shared_ptr<RemoteFileHandle>& handle);
    [[nodiscard]] std::shared_ptr<RemoteFileHandle> GetOpenHandle() const;

    // opendir and releasedir. While a directory is listed its entries keep their
    // Leaves. The offsets in the listing do not depend on it (RemoteFileHandle::names).
    void NoteListing(int change) noexcept { _listings += change; }
    [[nodiscard]] bool IsListed() const noexcept { return _listings > 0; }

    // The directory's watch (ServerFiles::WatchDirectory).
    [[nodiscard]] int GetWatch() const noexcept { return _watch; }
    void SetWatch(int watch) noexcept { _watch = watch; }

private:
    std::optional<FileId> _fileId;
    std::vector<std::weak_ptr<RemoteFileHandle>> _openHandles;
    int _watch = IDirectoryWatcher::NotWatched;
    int _listings = 0;
};

} // namespace FastTransport::FileSystem
