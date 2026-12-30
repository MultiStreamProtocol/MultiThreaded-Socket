#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <ctime>
#include <deque>
#include <memory>
#include <optional>
#include <string>
#include <sys/stat.h>
#include <utility>
#include <vector>

#include "FileAttributes.hpp"

namespace FastTransport::FileSystem {

class Leaf;

// What the client knows of a file or directory besides its names and data: the
// attributes, its own changes the server has not confirmed, and the requests
// about it. Main queue only, unless said otherwise.
class ClientMetadata {
public:
    explicit ClientMetadata(Leaf& leaf);
    ClientMetadata(const ClientMetadata& that) = delete;
    ClientMetadata(ClientMetadata&& that) = delete;
    ClientMetadata& operator=(const ClientMetadata& that) = delete;
    ClientMetadata& operator=(ClientMetadata&& that) = delete;
    ~ClientMetadata();

    // The server sent the file's attributes in `attr`: keep them, and put the
    // times not sent to the server yet into `attr`, so the reply shows them.
    void UpdateAttributes(struct stat& attr);
    // Puts the times not sent to the server yet into `attr`.
    void ShowPendingTimes(struct stat& attr) const noexcept;
    // `attr` came with a reply that may be older than the client's own changes:
    // puts them into it, the times and the size.
    void ShowOwnChanges(struct stat& attr) const noexcept;
    // The file changed on the server: the kept attributes may be stale, and so
    // are replies to requests sent before now (ChangedSince).
    void InvalidateAttributes() noexcept;
    // The same if only names in the directory changed: its times and links do, but not its mode.
    void InvalidateTimes() noexcept;
    // `mode` came with a reply, `changes` being ClientSession::SentRequest::changes. For a
    // directory whose times changed meanwhile, so that its attributes are not kept.
    void NoteMode(mode_t mode, std::uint64_t changes) noexcept;
    // Whatever is known of the times.
    [[nodiscard]] std::optional<mode_t> GetMode() const noexcept;
    // The server said whether the file has extended attributes the client may see.
    // Kept as long as the attributes are, and dropped with them. Set on the main
    // queue; HasNoXattrs is for any thread.
    void SetNoXattrs(bool none) noexcept;
    [[nodiscard]] bool HasNoXattrs() const noexcept;
    // Where a symbolic link leads; main queue only. Kept and dropped like that.
    void SetLinkTarget(std::string target);
    // nullptr if the client has to ask.
    [[nodiscard]] const std::string* GetLinkTarget() const noexcept;
    // Whether the file changed after a request was sent, `changes` being
    // ClientSession::SentRequest::changes: the reply may predate the change.
    [[nodiscard]] bool ChangedSince(std::uint64_t changes) const noexcept;
    // The server's mtime tells whether someone else changed the file, even if
    // the notification was lost. The client follows it through its own
    // changes, so only the others' show as a difference.
    // `mtime` came with a reply: whether it is not the one the client knew,
    // i.e. the cached data is stale. The client knows it from now on.
    [[nodiscard]] bool NoteServerMtime(const timespec& mtime) noexcept;
    // `mtime` is the result of the client's own setattr.
    void SetServerMtime(const timespec& mtime) noexcept { _serverMtime = mtime; }
    [[nodiscard]] const std::optional<timespec>& GetServerMtime() const noexcept { return _serverMtime; }
    // The client is sending `mtime` without waiting for a reply.
    void NoteMtimeSent(const timespec& mtime) noexcept;
    // Client, main queue: someone else changed the file's data. The kernel is
    // told to drop its pages (FuseNotifier), but an open may be faster.
    void NoteForeignChange() noexcept { _kernelPagesStale = true; }
    // For an open: whether the kernel must drop the pages it kept. The open
    // makes it do so.
    [[nodiscard]] bool TakeKernelPagesStale() noexcept { return std::exchange(_kernelPagesStale, false); }
    // Client, main queue: the server refused an open the application was told
    // succeeded. Later ones wait for the server, so they fail themselves.
    void NoteOpenRefused() noexcept { _openRefused = true; }
    [[nodiscard]] bool IsOpenRefused() const noexcept { return _openRefused; }
    // Writes sent to the server and not answered, oldest first (main queue).
    // `end`: the offset after the written bytes. `now`: the file's times from now
    // on, on the server too. Replies to requests sent before now are out of
    // date. Requests sent later reach the server after the write.
    void NoteWriteSent(std::uintmax_t end, const timespec& now);
    // The number of the last one (UnsyncedChanges), for GetSizeAfter.
    void NoteNewestWrite(std::uint64_t writeId) noexcept { _newestWrite = writeId; }
    // After NoteWriteAnswered: the size of the file, if the server found `size`
    // after this write. An fsync has later changes done and answered ahead of
    // earlier answers, so only the answer to the newest change tells the size.
    [[nodiscard]] std::uintmax_t GetSizeAfter(std::uint64_t writeId, std::uintmax_t size) const noexcept;
    // One was answered. `mtime`: the file's after the write; nullptr
    // if the write failed.
    void NoteWriteAnswered(const timespec* mtime) noexcept;
    [[nodiscard]] bool HasWritesInFlight() const noexcept { return _writesInFlight > 0; }
    // The same for a truncate the application need not wait for.
    void NoteTruncateSent(std::uintmax_t size);
    void NoteTruncateAnswered() noexcept { NoteSizeAnswered(); }
    // A truncate the application does wait for was sent, and later done.
    void NoteTruncateAsked() noexcept { _newestWrite = 0; }
    void NoteTruncated(std::uintmax_t size) noexcept;
    // The size the file has with the writes and truncates on their way; nullopt
    // if there are none: then the server's size counts.
    [[nodiscard]] const std::optional<std::uintmax_t>& GetLocalSize() const noexcept { return _localSize; }
    // The size the file has for the client. The Leaf's is that of the shard, which
    // may still have resizes to do.
    [[nodiscard]] std::uintmax_t GetSize() const noexcept;
    // The shard is told to make this the size.
    void NoteSize(std::uintmax_t size) noexcept { _size = size; }
    // A write failed: whatever the shard has, until the server tells.
    void ForgetSize() noexcept { _size.reset(); }
    // The client changed the file, or the entries of the directory, itself: the
    // kept attributes follow it, and older replies are not kept.
    void NoteOwnChange(const timespec& now, bool data, int links);
    // The client changed the attributes itself (setattr).
    void SetAttributesLocally(struct stat& attr);
    // A write failed after the application was told it succeeded. Every handle
    // open at the time reports it once: `seen` is the handle's, and starts as
    // GetFailedWrites.
    void NoteWriteFailed(int error) noexcept;
    [[nodiscard]] std::uint64_t GetFailedWrites() const noexcept { return _failedWrites; }
    // Client, main queue: the last request about the file that kept the common
    // order (RequestOrder). What is asked of it later must not overtake it.
    void NoteRequest(std::uint64_t request) noexcept { _lastRequest = request; }
    [[nodiscard]] std::uint64_t GetLastRequest() const noexcept { return _lastRequest; }
    // Of those requests, the changes of the file itself: an fsync may have them
    // done ahead of what is about other files.
    void NoteChange(std::uint64_t request) { GetChanges().push_back(request); }
    [[nodiscard]] std::deque<std::uint64_t>& GetChanges()
    {
        if (_changes == nullptr) {
            _changes = std::make_unique<std::deque<std::uint64_t>>();
        }
        return *_changes;
    }
    // One that must keep its place, as it is about names or other files too.
    void NoteFixedRequest(std::uint64_t request) noexcept { _lastFixedRequest = request; }
    [[nodiscard]] std::uint64_t GetLastFixedRequest() const noexcept { return _lastFixedRequest; }
    // The one that makes the file, if the client did not wait for it.
    void NoteCreateRequest(std::uint64_t request) noexcept { _createRequest = request; }
    [[nodiscard]] std::uint64_t GetCreateRequest() const noexcept { return _createRequest; }
    // Lookups in the directory must not overtake this one: it makes the
    // directory, or changes names in it that ClientSession::IsNameChanging does not
    // know of.
    void NoteNamesRequest(std::uint64_t request) noexcept { _lastNamesRequest = request; }
    [[nodiscard]] std::uint64_t GetLastNamesRequest() const noexcept { return _lastNamesRequest; }

    // An fsync was sent: it covers the writes sent before it.
    void NoteSyncSent(std::uint64_t syncId) { _syncs.emplace_back(syncId, _writesDone + _writesInFlight); }
    // It succeeded.
    void NoteSynced(std::uint64_t syncId);
    void NoteAllSynced() noexcept { _writesSynced = _writesDone; }
    // The server has answered writes that may not be on its disk.
    [[nodiscard]] bool HasUnsyncedWrites() const noexcept { return _writesDone > _writesSynced; }
    [[nodiscard]] int TakeWriteError(std::uint64_t& seen) const noexcept;
    [[nodiscard]] const std::optional<FileAttributes>& GetAttributes() const noexcept { return _attributes; }
    // The kept attributes as a getattr reply for `inode`, the file's FUSE
    // inode; nullopt when the client must ask the server: it has none, or they
    // are older than FileTree::GetMetadataLifetime.
    [[nodiscard]] std::optional<struct stat> GetCachedStat(std::uint64_t inode) const;
    // The client removed the directory. A process may still be in it, and the
    // kernel asks for its attributes then, which the server cannot tell anymore.
    // `removed` is false if the server refused that.
    void NoteRemoved(bool removed) noexcept { _removed = removed; }
    [[nodiscard]] bool IsRemoved() const noexcept { return _removed; }
    // The server sent `attr`, and the client does not keep them for its answers.
    // Those of a directory may be needed for GetRemovedStat.
    void NoteLastAttributes(const struct stat& attr);
    // A listing told the attributes of a directory. Nobody tells of its changes if it was not
    // used itself, so they are good for a moment only, as the kernel keeps them too.
    void NoteListedAttributes(const struct stat& attr);
    static constexpr std::chrono::seconds ListedLifetime { 1 };
    // Those, or nullopt. The kernel may keep them for ListedLifetime.
    [[nodiscard]] std::optional<struct stat> GetListedStat(std::uint64_t inode) const;
    // For a directory that is gone: the last attributes the client knew, however
    // old, without links. nullopt if it never knew any.
    [[nodiscard]] std::optional<struct stat> GetRemovedStat(std::uint64_t inode) const;
    // Sets times on the client only; ClientSession::TakePendingTimes hands them
    // out to be sent to the server. Needs GetAttributes().
    void SetTimesLocally(const timespec* atime, const timespec* mtime, const timespec& ctime);
    [[nodiscard]] bool HasPendingTimes() const noexcept { return !_pendingTimes.Empty(); }
    PendingTimes TakePendingTimes() noexcept;

private:
    void NoteSizeSent(std::uintmax_t size);
    void NoteSizeAnswered() noexcept;
    [[nodiscard]] struct stat ToStat(const FileAttributes& attributes, std::uint64_t inode) const;

    Leaf& _leaf; // NOLINT(cppcoreguidelines-avoid-const-or-ref-data-members)
    std::optional<FileAttributes> _attributes;
    std::chrono::steady_clock::time_point _attributesReceived;
    // While there are no _attributes (GetMode).
    std::optional<mode_t> _mode;
    std::chrono::steady_clock::time_point _modeReceived;
    // Like _changedAt, but not for changes of names in the directory.
    std::uint64_t _modeChangedAt = 0;
    // A directory's, while there are no _attributes: for GetRemovedStat
    // only, they may be stale.
    std::unique_ptr<FileAttributes> _lastAttributes;
    // Of NoteListedAttributes, and the changes known by then (ChangedSince).
    std::chrono::steady_clock::time_point _listedAt;
    std::uint64_t _listedChanges = 0;
    // The default value: it may have some.
    std::atomic<std::chrono::steady_clock::time_point> _noXattrsReceived;
    // Empty: not known.
    std::string _linkTarget;
    std::chrono::steady_clock::time_point _linkTargetReceived;
    // ClientSession::NextChange of the last known change of the file.
    std::uint64_t _changedAt = 0;
    std::uint64_t _lastRequest = 0;
    std::uint64_t _lastNamesRequest = 0;
    // Made with the first one: an empty deque takes 600 bytes.
    std::unique_ptr<std::deque<std::uint64_t>> _changes;
    std::uint64_t _lastFixedRequest = 0;
    std::uint64_t _createRequest = 0;
    std::uint64_t _writesInFlight = 0;
    // Writes and truncates on their way, and the size after them.
    std::uint64_t _sizeChanges = 0;
    std::optional<std::uintmax_t> _localSize;
    // The last size sent to the server or given to the shard.
    std::optional<std::uintmax_t> _size;
    // 0: the last change of the size was no write.
    std::uint64_t _newestWrite = 0;
    std::uint64_t _failedWrites = 0;
    std::uint64_t _writesDone = 0; // answered
    std::uint64_t _writesSynced = 0;
    // fsyncs on their way, with the writes each covers.
    std::vector<std::pair<std::uint64_t, std::uint64_t>> _syncs;
    std::optional<timespec> _serverMtime;
    PendingTimes _pendingTimes;
    int _writeError = 0;
    bool _kernelPagesStale = false;
    bool _openRefused = false;
    bool _removed = false;
};

} // namespace FastTransport::FileSystem
