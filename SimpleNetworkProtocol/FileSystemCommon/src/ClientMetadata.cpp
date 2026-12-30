#include "ClientMetadata.hpp"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <ctime>
#include <memory>
#include <optional>
#include <string>
#include <sys/stat.h>
#include <tuple>
#include <utility>

#include "FileAttributes.hpp"
#include "FileTree.hpp"
#include "Leaf.hpp"

namespace FastTransport::FileSystem {

namespace {

    FileAttributes ToAttributes(const struct stat& attr)
    {
        return {
            .mode = attr.st_mode,
            .size = attr.st_size,
            .nlink = attr.st_nlink,
            .uid = attr.st_uid,
            .gid = attr.st_gid,
            .rdev = attr.st_rdev,
            .atime = attr.st_atim,
            .mtime = attr.st_mtim,
            .ctime = attr.st_ctim,
        };
    }

} // namespace

ClientMetadata::ClientMetadata(Leaf& leaf)
    : _leaf(leaf)
{
}

ClientMetadata::~ClientMetadata() = default;

void ClientMetadata::UpdateAttributes(struct stat& attr)
{
    ShowPendingTimes(attr);
    if (!_linkTarget.empty() && (!_attributes || std::tie(_attributes->mtime.tv_sec, _attributes->mtime.tv_nsec) != std::tie(attr.st_mtim.tv_sec, attr.st_mtim.tv_nsec))) {
        // Another link may have taken the name while nobody watched.
        _linkTarget.clear();
    }
    _attributes = ToAttributes(attr);
    _lastAttributes.reset();
    _attributesReceived = std::chrono::steady_clock::now();
}

void ClientMetadata::ShowPendingTimes(struct stat& attr) const noexcept
{
    if (_pendingTimes.hasAtime) {
        attr.st_atim = _pendingTimes.atime;
    }
    if (_pendingTimes.hasMtime) {
        attr.st_mtim = _pendingTimes.mtime;
    }
}

void ClientMetadata::ShowOwnChanges(struct stat& attr) const noexcept
{
    ShowPendingTimes(attr);
    if (S_ISREG(attr.st_mode)) { // NOLINT(bugprone-signed-bitwise)
        attr.st_size = static_cast<off_t>(_localSize.value_or(attr.st_size));
    }
}

void ClientMetadata::NoteLastAttributes(const struct stat& attr)
{
    if (S_ISDIR(attr.st_mode) && !_attributes) { // NOLINT(bugprone-signed-bitwise)
        _lastAttributes = std::make_unique<FileAttributes>(ToAttributes(attr));
    }
}

void ClientMetadata::InvalidateAttributes() noexcept
{
    if (_attributes && S_ISDIR(_attributes->mode)) { // NOLINT(bugprone-signed-bitwise)
        _lastAttributes = std::make_unique<FileAttributes>(*_attributes);
    }
    _attributes.reset();
    _mode.reset();
    SetNoXattrs(false);
    _linkTarget.clear();
    if (_leaf.GetTree() != nullptr) {
        _changedAt = _leaf.GetTree()->GetClientSession().NextChange();
        _modeChangedAt = _changedAt;
    }
}

void ClientMetadata::InvalidateTimes() noexcept
{
    const auto mode = _attributes ? std::optional(_attributes->mode) : _mode;
    const auto received = _attributes ? _attributesReceived : _modeReceived;
    const auto changedAt = _modeChangedAt;
    InvalidateAttributes();
    _mode = mode;
    _modeReceived = received;
    _modeChangedAt = changedAt;
}

void ClientMetadata::NoteMode(mode_t mode, std::uint64_t changes) noexcept
{
    if (_modeChangedAt <= changes) {
        _mode = mode;
        _modeReceived = std::chrono::steady_clock::now();
    }
}

std::optional<mode_t> ClientMetadata::GetMode() const noexcept
{
    if (_attributes) {
        return _attributes->mode;
    }
    return _leaf.IsFresh(_modeReceived) ? _mode : std::nullopt;
}

void ClientMetadata::SetNoXattrs(bool none) noexcept
{
    _noXattrsReceived = none ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point {};
}

bool ClientMetadata::HasNoXattrs() const noexcept
{
    const auto received = _noXattrsReceived.load();
    return received != std::chrono::steady_clock::time_point {} && _leaf.IsFresh(received);
}

void ClientMetadata::SetLinkTarget(std::string target)
{
    _linkTarget = std::move(target);
    _linkTargetReceived = std::chrono::steady_clock::now();
}

const std::string* ClientMetadata::GetLinkTarget() const noexcept
{
    return !_linkTarget.empty() && _leaf.IsFresh(_linkTargetReceived) ? &_linkTarget : nullptr;
}

bool ClientMetadata::ChangedSince(std::uint64_t changes) const noexcept
{
    return _changedAt > changes || (_leaf.GetTree() != nullptr && _leaf.GetTree()->GetClientSession().GetAllChangedAt() > changes);
}

bool ClientMetadata::NoteServerMtime(const timespec& mtime) noexcept
{
    const auto known = std::exchange(_serverMtime, mtime);
    return known && (known->tv_sec != mtime.tv_sec || known->tv_nsec != mtime.tv_nsec);
}

void ClientMetadata::NoteMtimeSent(const timespec& mtime) noexcept
{
    _serverMtime = mtime;
    if (_leaf.GetTree() != nullptr) {
        _changedAt = _leaf.GetTree()->GetClientSession().NextChange();
    }
}

void ClientMetadata::NoteWriteSent(std::uintmax_t end, const timespec& now)
{
    ++_writesInFlight;
    NoteSizeSent(std::max<std::uintmax_t>(GetSize(), end));
    constexpr mode_t ClearedByWrite = S_ISUID | S_ISGID; // NOLINT(bugprone-signed-bitwise)
    if (_attributes && (_attributes->mode & ClearedByWrite) != 0) {
        InvalidateAttributes();
    } else {
        NoteOwnChange(now, true, 0);
    }
}

void ClientMetadata::NoteTruncateSent(std::uintmax_t size)
{
    _newestWrite = 0;
    NoteSizeSent(size);
}

void ClientMetadata::NoteTruncated(std::uintmax_t size) noexcept
{
    _size = size;
    if (_localSize) {
        // The answers to the writes before it are still to come.
        _localSize = size;
    }
}

std::uintmax_t ClientMetadata::GetSizeAfter(std::uint64_t writeId, std::uintmax_t size) const noexcept
{
    return _localSize || writeId != _newestWrite ? GetSize() : size;
}

std::uintmax_t ClientMetadata::GetSize() const noexcept
{
    return _size.value_or(_leaf.GetSize());
}

void ClientMetadata::NoteSizeSent(std::uintmax_t size)
{
    ++_sizeChanges;
    _localSize = size;
    _size = size;
}

void ClientMetadata::NoteSizeAnswered() noexcept
{
    if (_sizeChanges > 0) {
        --_sizeChanges;
    }
    if (_sizeChanges == 0) {
        _localSize.reset();
    }
}

void ClientMetadata::NoteOwnChange(const timespec& now, bool data, int links)
{
    if (_attributes) {
        _attributes->ctime = now;
        if (data) {
            _attributes->mtime = now;
        }
        // Some file systems do not count subdirectories: always 1.
        if (_attributes->nlink > 1) {
            _attributes->nlink += links;
        }
    }
    if (_leaf.GetTree() != nullptr) {
        _changedAt = _leaf.GetTree()->GetClientSession().NextChange();
    }
}

void ClientMetadata::SetAttributesLocally(struct stat& attr)
{
    UpdateAttributes(attr);
    if (_leaf.GetTree() != nullptr) {
        _changedAt = _leaf.GetTree()->GetClientSession().NextChange();
        _modeChangedAt = _changedAt;
    }
}

void ClientMetadata::NoteWriteFailed(int error) noexcept
{
    ++_failedWrites;
    _writeError = error;
}

void ClientMetadata::NoteSynced(std::uint64_t syncId)
{
    for (const auto& [sent, writes] : _syncs) {
        if (sent == syncId) {
            _writesSynced = std::max(_writesSynced, writes);
        }
    }
    // Earlier ones may have failed without an answer.
    std::erase_if(_syncs, [syncId](const auto& sync) { return sync.first <= syncId; });
}

int ClientMetadata::TakeWriteError(std::uint64_t& seen) const noexcept
{
    return std::exchange(seen, _failedWrites) == _failedWrites ? 0 : _writeError;
}

void ClientMetadata::NoteWriteAnswered(const timespec* mtime) noexcept
{
    if (_writesInFlight > 0) {
        --_writesInFlight;
        ++_writesDone;
        NoteSizeAnswered();
    }
    // Writes that ran at the same time may be answered in the other order.
    if (mtime != nullptr && (!_serverMtime || std::pair(mtime->tv_sec, mtime->tv_nsec) > std::pair(_serverMtime->tv_sec, _serverMtime->tv_nsec))) {
        _serverMtime = *mtime;
    }
}

void ClientMetadata::SetTimesLocally(const timespec* atime, const timespec* mtime, const timespec& ctime)
{
    const bool wasPending = HasPendingTimes();
    if (atime != nullptr) {
        _pendingTimes.atime = *atime;
        _pendingTimes.hasAtime = true;
        if (_attributes) {
            _attributes->atime = *atime;
        }
    }
    if (mtime != nullptr) {
        _pendingTimes.mtime = *mtime;
        _pendingTimes.hasMtime = true;
        if (_attributes) {
            _attributes->mtime = *mtime;
        }
    }
    if (_attributes) {
        _attributes->ctime = ctime;
    }
    // A file out of the tree has no name on the server to set the times
    // through (the kernel writes the times of an unlinked file back late).
    if (!wasPending && HasPendingTimes() && _leaf.GetTree() != nullptr && !_leaf.IsDetached()) {
        _leaf.GetTree()->GetClientSession().AddPendingTimes(_leaf.shared_from_this());
    }
}

std::optional<struct stat> ClientMetadata::GetCachedStat(std::uint64_t inode) const
{
    if (!_attributes || !_leaf.IsFresh(_attributesReceived)) {
        return std::nullopt;
    }
    return ToStat(*_attributes, inode);
}

void ClientMetadata::NoteListedAttributes(const struct stat& attr)
{
    if (_attributes || _leaf.GetTree() == nullptr) {
        return;
    }
    NoteLastAttributes(attr);
    _listedAt = std::chrono::steady_clock::now();
    _listedChanges = _leaf.GetTree()->GetClientSession().NextChange();
}

std::optional<struct stat> ClientMetadata::GetListedStat(std::uint64_t inode) const
{
    if (_attributes || _lastAttributes == nullptr || ChangedSince(_listedChanges) || std::chrono::steady_clock::now() - _listedAt >= ListedLifetime) {
        return std::nullopt;
    }
    return ToStat(*_lastAttributes, inode);
}

std::optional<struct stat> ClientMetadata::GetRemovedStat(std::uint64_t inode) const
{
    const auto* const last = _attributes ? &*_attributes : _lastAttributes.get();
    if (last == nullptr) {
        return std::nullopt;
    }
    auto reply = ToStat(*last, inode);
    reply.st_nlink = 0;
    return reply;
}

struct stat ClientMetadata::ToStat(const FileAttributes& attributes, std::uint64_t inode) const
{
    struct stat reply {};
    reply.st_ino = inode;
    reply.st_mode = attributes.mode;
    reply.st_nlink = attributes.nlink;
    reply.st_uid = attributes.uid;
    reply.st_gid = attributes.gid;
    reply.st_rdev = attributes.rdev;
    reply.st_size = S_ISREG(attributes.mode) ? static_cast<off_t>(GetSize()) : attributes.size; // NOLINT(bugprone-signed-bitwise)
    reply.st_atim = attributes.atime;
    reply.st_mtim = attributes.mtime;
    reply.st_ctim = attributes.ctime;
    return reply;
}

PendingTimes ClientMetadata::TakePendingTimes() noexcept
{
    return std::exchange(_pendingTimes, PendingTimes {});
}

} // namespace FastTransport::FileSystem
