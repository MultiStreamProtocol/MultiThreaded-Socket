#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <sys/types.h>
#include <unordered_map>
#include <utility>

#include "IDirectoryWatcher.hpp"
#include "OwnChanges.hpp"
#include "RemoteFileHandleRegistry.hpp"
#include "UnsentNames.hpp"

struct stat;

namespace FastTransport::FileSystem {

class FileTree;
class Leaf;

// The server's side of a FileTree: which file each Leaf is, the IDs the client
// knows them by, what the client holds (references, open files, watched
// directories) and what the server changed itself. Main queue only, except
// OwnChanges and RemoteFileHandleRegistry, which lock.
class ServerFiles {
public:
    explicit ServerFiles(FileTree& tree);
    ServerFiles(const ServerFiles& that) = delete;
    ServerFiles(ServerFiles&& that) = delete;
    ServerFiles& operator=(const ServerFiles& that) = delete;
    ServerFiles& operator=(ServerFiles&& that) = delete;
    ~ServerFiles() = default;

    // Shutdown: see ~FileTree.
    void DropPins();

    // The ID the client knows the Leaf by. Never used again, also not by the
    // next run of the server.
    std::uint64_t IssueServerInode(Leaf& leaf);
    // What `status` says is at `name`, as lstat did just now. Another name of a
    // file the tree knows gets its Leaf. `replace`: whatever the tree has there
    // is gone.
    Leaf& BindEntry(Leaf& parent, const std::string& name, const struct stat& status, std::filesystem::file_type type, bool replace);
    // So that BindEntry finds the Leaf.
    void NoteFileId(Leaf& leaf, const struct stat& status);
    void ForgetFileId(Leaf& leaf);
    // Takes over the ID the client had from the last run.
    void ReclaimServerInode(Leaf& leaf, std::uint64_t serverInode);
    // The client calls the Leaf by another ID too.
    void AddServerInodeAlias(Leaf& leaf, std::uint64_t serverInode);
    // The Leaf with this ID, also when its file is unlinked and the client still
    // refers to it.
    [[nodiscard]] std::shared_ptr<Leaf> FindIssuedLeaf(std::uint64_t serverInode) const;
    // Stands for a file whose ID nobody knows, such as one unlinked before the
    // server was started anew. Its path does not exist.
    Leaf& GetStaleLeaf();

    // Releases references of the client. Without any left the Leaf leaves the
    // tree, and then its parents. May destroy it.
    void ReleaseReferences(Leaf& leaf, std::uint64_t nlookup);
    // The directory's listing is closed (ServerFileState::NoteListing).
    static void DropUnreferencedChildren(Leaf& directory);

    // The files the client has open.
    RemoteFileHandleRegistry& GetRemoteFileHandleRegistry() noexcept { return _remoteFileHandleRegistry; }

    // Large writes bypass the page cache where they can (DirectWrites). Any thread.
    void SetDirectWrites(bool enabled) noexcept { _directWrites = enabled; }
    [[nodiscard]] bool HasDirectWrites() const noexcept { return _directWrites; }

    // See OwnChanges.
    OwnChanges& GetOwnChanges() noexcept { return _ownChanges; }

    // Set before the first request.
    void SetDirectoryWatcher(std::shared_ptr<IDirectoryWatcher> watcher) noexcept { _directoryWatcher = std::move(watcher); }
    // The client is about to learn something about `leaf` or its entries: if
    // it is a directory, watches it until the client forgets it. Call before
    // reading what is sent, so no change falls in between. Returns whether
    // the watch is new.
    bool WatchDirectory(const Leaf& leaf);
    // The client has forgotten `leaf`.
    void UnwatchDirectory(const Leaf& leaf);

    // Of the directories that are watched.
    UnsentNames& GetUnsentNames() noexcept { return _unsentNames; }

    // Another client begins. Closes the files and forgets the Leaves of the last
    // one.
    void ForgetClient();

private:
    std::reference_wrapper<FileTree> _tree;
    std::uint64_t _nextServerInode = 0;
    // FileTree::FindLeafByServerInode loses a Leaf when its file is unlinked.
    std::unordered_map<std::uint64_t, std::weak_ptr<Leaf>> _issuedLeaves;
    std::size_t _issuedLeavesToSweep = MinIssuedLeavesToSweep;
    static constexpr std::size_t MinIssuedLeavesToSweep = 1000;
    // The files in the tree by device and inode (NoteFileId).
    std::map<std::pair<dev_t, ino_t>, std::weak_ptr<Leaf>> _files;
    // The Leaf in the tree that still is this file.
    [[nodiscard]] std::shared_ptr<Leaf> FindFile(const std::pair<dev_t, ino_t>& fileId, std::filesystem::file_type type) const;
    std::shared_ptr<Leaf> _staleLeaf;
    OwnChanges _ownChanges;
    std::shared_ptr<IDirectoryWatcher> _directoryWatcher;
    RemoteFileHandleRegistry _remoteFileHandleRegistry;
    UnsentNames _unsentNames;
    std::atomic<bool> _directWrites { false };
};

} // namespace FastTransport::FileSystem
