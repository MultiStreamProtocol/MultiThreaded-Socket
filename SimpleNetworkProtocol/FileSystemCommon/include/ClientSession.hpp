#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <sys/types.h>
#include <unordered_map>
#include <utility>
#include <vector>

#include "DirectoryReadAhead.hpp"
#include "FileHandle.hpp"
#include "FileReadAhead.hpp"
#include "RequestOrder.hpp"
#include "UnsyncedChanges.hpp"

namespace FastTransport::FileSystem {

class Leaf;

// The client's exchange with the server: what it asked and has not been
// answered, what it has open, what the server is, and which changes the server
// has not confirmed. It outlives a connection. Main queue only, except where
// noted.
class ClientSession {
public:
    // What was true when a request was sent, for its reply. Changes of files are
    // numbered (NextChange); a reply to a request sent before a file's last
    // change must not be kept (ClientMetadata::ChangedSince).
    static constexpr std::uint64_t NotOvertaking = std::numeric_limits<std::uint64_t>::max();
    struct SentRequest {
        // A request nobody noted is as good as sent just now.
        std::uint64_t changes = std::numeric_limits<std::uint64_t>::max();
        // setattr: the size it truncates the file to.
        std::optional<std::uintmax_t> truncate;
        // setattr: it changes the file's mtime.
        bool setsMtime = false;
        // create, open, opendir: how the application opens it.
        int flags = 0;
        // open: ClientMetadata::GetFailedWrites.
        std::uint64_t failedWrites = 0;
        // readdirplus: where the page begins.
        off_t offset = -1;
        // open, opendir.
        std::uint64_t serverInode = 0;
        // The FUSE inode of the file, or of the directory with the name: the server does not
        // send it back. The kernel holds it until the answer. 0: the request has none.
        std::uint64_t inode = 0;
        // rename: that of the directory with the new name.
        std::uint64_t newParent = 0;
        // Set if it went ahead of other requests: only those up to this one
        // were done by then (RequestOrder).
        std::uint64_t done = NotOvertaking;
    } __attribute__((aligned(128)));
    void NoteRequestSent(std::uint64_t requestId);
    // After NoteRequestSent.
    void NoteOvertakes(std::uint64_t requestId) { _sentRequests[requestId].done = _requestOrder.GetDone(); }
    void NoteInodeSent(std::uint64_t requestId, std::uint64_t inode) { _sentRequests[requestId].inode = inode; }
    void NoteNewParentSent(std::uint64_t requestId, std::uint64_t newParent) { _sentRequests[requestId].newParent = newParent; }
    void NoteListingSent(std::uint64_t requestId, off_t offset) { _sentRequests[requestId].offset = offset; }
    void NoteSetAttrSent(std::uint64_t requestId, std::optional<std::uintmax_t> truncate, bool setsMtime);
    void NoteOpenSent(std::uint64_t requestId, std::uint64_t failedWrites, std::uint64_t serverInode);
    // After NoteOpenSent, if that is called.
    void NoteOpenFlags(std::uint64_t requestId, int flags) { _sentRequests[requestId].flags = flags; }
    // Called by every reply to a noted request, errors included.
    SentRequest TakeSentRequest(std::uint64_t requestId);

    std::uint64_t NextChange() noexcept { return ++_changes; }
    // Any file may have changed: no attributes, names or replies from before
    // now are trusted.
    void InvalidateMetadata() noexcept;
    [[nodiscard]] std::uint64_t GetAllChangedAt() const noexcept { return _allChangedAt; }
    // Any thread.
    [[nodiscard]] std::chrono::steady_clock::time_point GetMetadataInvalidatedAt() const noexcept { return _metadataInvalidatedAt; }

    // What the application was told is done and the server has not confirmed.
    [[nodiscard]] UnsyncedChanges& GetUnsyncedChanges() noexcept { return _unsyncedChanges; }
    [[nodiscard]] const UnsyncedChanges& GetUnsyncedChanges() const noexcept { return _unsyncedChanges; }

    [[nodiscard]] RequestOrder& GetRequestOrder() noexcept { return _requestOrder; }
    [[nodiscard]] DirectoryReadAhead& GetDirectoryReadAhead() noexcept { return _directoryReadAhead; }

    // The ID of a file the client opens without waiting for the server
    // (RequestOpenJob).
    [[nodiscard]] RemoteFileId NewClientFileId() noexcept { return static_cast<RemoteFileId>(ClientFileIdBit | ++_lastClientFile); } // NOLINT(clang-analyzer-optin.core.EnumCastOutOfRange)

    [[nodiscard]] RemoteFileId NewAheadFileId() noexcept { return static_cast<RemoteFileId>(ClientFileIdBit | AheadFileIdBit | ++_lastClientFile); } // NOLINT(clang-analyzer-optin.core.EnumCastOutOfRange)
    [[nodiscard]] FileReadAhead& GetFileReadAhead() noexcept { return _fileReadAhead; }

    // Leaves with times set on the client only (ClientMetadata::SetTimesLocally).
    // HasPendingTimes may be asked from any thread.
    void AddPendingTimes(const std::shared_ptr<Leaf>& leaf);
    // Leaves still alive whose times were not sent yet; the list is empty after.
    std::vector<std::shared_ptr<Leaf>> TakePendingTimes();
    // How many leaves TakePendingTimes would return at most.
    [[nodiscard]] std::size_t PendingTimesCount() const noexcept { return _pendingTimes.size(); }
    [[nodiscard]] bool HasPendingTimes() const noexcept { return _hasPendingTimes.load(std::memory_order_relaxed); }

    // The files and directories the client holds open, by the ID the server
    // knows them by. A server started anew opens them again.
    struct OpenFile {
        std::uint64_t serverInode;
        int flags;
        bool directory;
        // The request that opens it, if nobody waited for the answer; or 0.
        std::uint64_t request = 0;
    } __attribute__((aligned(32)));
    void NoteFileOpened(RemoteFileId remoteFile, OpenFile file) { _openFiles.insert_or_assign(remoteFile, file); }
    // The kernel has closed it, the server not yet. The handle lives until then: requests
    // that were made before may use it.
    void NoteFileClosing(const FileHandle& handle);
    // The server's answer. It may name anything: only a file that is being closed counts.
    void NoteFileReleased(RemoteFileId remoteFile);
    [[nodiscard]] const std::unordered_map<RemoteFileId, OpenFile>& GetOpenFiles() const noexcept { return _openFiles; }

    // The server told its boot ID. Returns whether its system was started anew
    // since the last time.
    bool NoteServerBoot(std::string&& boot);
    // Whose files the server makes. Unknown until it answers the client's
    // hello; then the client can make files itself.
    struct ServerIdentity {
        uid_t uid;
        gid_t gid;
        mode_t rootMode;
        // Of the root: 1 if the file system does not count subdirectories (btrfs).
        std::uint64_t rootLinks;
        // Tells the exported directory from others. 0: the server does not know
        // the earlier client it was asked about.
        std::uint64_t share;
    } __attribute__((aligned(32)));
    void SetServerIdentity(const ServerIdentity& identity) noexcept { _serverIdentity = identity; }
    [[nodiscard]] const std::optional<ServerIdentity>& GetServerIdentity() const noexcept { return _serverIdentity; }

    // The server inode of a file the client creates without waiting for the
    // server. Apart from the server's (ServerFiles::IssueServerInode) and from
    // those of another run of the client.
    [[nodiscard]] std::uint64_t NewClientInode() noexcept { return _nextClientInode++; }
    // The server calls the new file by another ID, because it knew it
    // already.
    void ReplaceServerInode(Leaf& leaf, std::uint64_t serverInode);
    // A change of the entry `name` of the directory is on its way to the
    // server. What the server tells of the name until then is older.
    void NoteNameChanging(const Leaf& directory, const std::string& name) { ++_changingNames[{ &directory, name }]; }
    void NoteNameChanged(const Leaf& directory, const std::string& name);
    [[nodiscard]] bool IsNameChanging(const Leaf& directory, const std::string& name) const { return _changingNames.contains({ &directory, name }); }

    // The handles the kernel holds (its file handle). The session owns them:
    // the answer to a release, which deletes one, may never come.
    // A page of a listing that waits for the next part of its directory (RequestReadDirPlusJob).
    // The application's request is in PendingRequests.
    struct ListingWait {
        std::uint64_t request;
        std::uint64_t inode;
        std::size_t size;
        off_t offset;
        FileHandle* handle;
    } __attribute__((aligned(64)));
    void AddListingWait(const ListingWait& wait) { _listingWaits.push_back(wait); }
    [[nodiscard]] std::vector<ListingWait> TakeListingWaits() noexcept { return std::exchange(_listingWaits, {}); }
    // Of this listing only.
    [[nodiscard]] std::vector<ListingWait> TakeListingWaits(const FileHandle* handle);

    [[nodiscard]] FileHandle* NewFileHandle(RemoteFileId remoteFile, std::uint64_t failedWritesSeen);

    // How long the server may be silent before fsync gives up. Any thread.
    void SetServerTimeout(std::chrono::steady_clock::duration timeout) noexcept { _serverTimeout = timeout; }
    [[nodiscard]] std::chrono::steady_clock::duration GetServerTimeout() const noexcept { return _serverTimeout; }

private:
    std::optional<ServerIdentity> _serverIdentity;
    std::atomic<std::chrono::steady_clock::duration> _serverTimeout { std::chrono::seconds(30) };
    std::uint64_t _changes = 0;
    std::uint64_t _lastClientFile = 0;
    std::uint64_t _allChangedAt = 0;
    std::atomic<std::chrono::steady_clock::time_point> _metadataInvalidatedAt;
    std::unordered_map<std::uint64_t, SentRequest> _sentRequests;
    std::unordered_map<RemoteFileId, OpenFile> _openFiles;
    std::string _serverBoot;
    std::uint64_t _nextClientInode = FirstClientInode();
    static std::uint64_t FirstClientInode();
    std::map<std::pair<const Leaf*, std::string>, int> _changingNames;
    std::unordered_map<const FileHandle*, std::unique_ptr<FileHandle>> _fileHandles;
    std::unordered_map<RemoteFileId, std::unique_ptr<FileHandle>> _closingFiles;
    std::vector<std::weak_ptr<Leaf>> _pendingTimes;
    std::vector<ListingWait> _listingWaits;
    RequestOrder _requestOrder;
    DirectoryReadAhead _directoryReadAhead;
    FileReadAhead _fileReadAhead;
    UnsyncedChanges _unsyncedChanges;
    std::atomic<bool> _hasPendingTimes { false };
};

} // namespace FastTransport::FileSystem
