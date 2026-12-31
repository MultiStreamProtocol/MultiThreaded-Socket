#include "ClientSession.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "FileHandle.hpp"
#include "Leaf.hpp"

namespace FastTransport::FileSystem {

void ClientSession::NoteRequestSent(std::uint64_t requestId)
{
    NoteSetAttrSent(requestId, std::nullopt, false);
}

void ClientSession::NoteOpenSent(std::uint64_t requestId, std::uint64_t failedWrites, std::uint64_t serverInode)
{
    _sentRequests.insert_or_assign(requestId, SentRequest { .changes = _changes, .truncate = std::nullopt, .setsMtime = false, .flags = 0, .failedWrites = failedWrites, .offset = -1, .serverInode = serverInode, .done = NotOvertaking });
}

void ClientSession::NoteSetAttrSent(std::uint64_t requestId, std::optional<std::uintmax_t> truncate, bool setsMtime)
{
    _sentRequests.insert_or_assign(requestId, SentRequest { .changes = _changes, .truncate = truncate, .setsMtime = setsMtime, .flags = 0, .failedWrites = 0, .offset = -1, .serverInode = 0, .done = NotOvertaking });
}

ClientSession::SentRequest ClientSession::TakeSentRequest(std::uint64_t requestId)
{
    const auto node = _sentRequests.extract(requestId);
    return node.empty() ? SentRequest {} : node.mapped();
}

void ClientSession::InvalidateMetadata() noexcept
{
    _allChangedAt = NextChange();
    _metadataInvalidatedAt = std::chrono::steady_clock::now();
}

bool ClientSession::NoteServerBoot(std::string&& boot)
{
    const std::string last = std::exchange(_serverBoot, std::move(boot));
    return !last.empty() && last != _serverBoot;
}

std::uint64_t ClientSession::FirstClientInode()
{
    constexpr std::uint64_t ClientInodeBit = 1ULL << 63U;
    constexpr std::uint64_t Epochs = 1ULL << 31U;
    return ClientInodeBit | (std::random_device {}() % Epochs) << 32U | 1U;
}

void ClientSession::ReplaceServerInode(Leaf& leaf, std::uint64_t serverInode)
{
    for (auto& [remoteFile, file] : _openFiles) {
        if (file.serverInode == leaf.GetServerInode()) {
            file.serverInode = serverInode;
        }
    }
    leaf.SetServerInode(serverInode);
}

void ClientSession::NoteNameChanged(const Leaf& directory, const std::string& name)
{
    if (const auto changing = _changingNames.find({ &directory, name }); changing != _changingNames.end() && --changing->second == 0) {
        _changingNames.erase(changing);
    }
}

FileHandle* ClientSession::NewFileHandle(RemoteFileId remoteFile, std::uint64_t failedWritesSeen)
{
    auto handle = std::make_unique<FileHandle>(FileHandle { .localFile = {}, .remoteFile = remoteFile, .failedWritesSeen = failedWritesSeen });
    auto* const key = handle.get();
    _fileHandles.emplace(key, std::move(handle));
    return key;
}

std::vector<ClientSession::ListingWait> ClientSession::TakeListingWaits(const FileHandle* handle)
{
    const auto others = std::ranges::partition(_listingWaits, [handle](const ListingWait& wait) { return wait.handle != handle; });
    std::vector<ListingWait> taken(others.begin(), others.end());
    _listingWaits.erase(others.begin(), others.end());
    return taken;
}

void ClientSession::NoteFileClosing(const FileHandle& handle)
{
    const auto node = _fileHandles.extract(&handle);
    _closingFiles.insert_or_assign(handle.remoteFile, node.empty() ? nullptr : std::move(node.mapped()));
}

void ClientSession::NoteFileReleased(RemoteFileId remoteFile)
{
    if (_closingFiles.erase(remoteFile) != 0) {
        _openFiles.erase(remoteFile);
    }
}

void ClientSession::AddPendingTimes(const std::shared_ptr<Leaf>& leaf)
{
    _pendingTimes.push_back(leaf);
    _hasPendingTimes.store(true, std::memory_order_relaxed);
}

std::vector<std::shared_ptr<Leaf>> ClientSession::TakePendingTimes()
{
    std::vector<std::shared_ptr<Leaf>> leaves;
    leaves.reserve(_pendingTimes.size());
    for (const auto& weak : _pendingTimes) {
        if (auto leaf = weak.lock(); leaf != nullptr && leaf->Client().HasPendingTimes()) {
            leaves.push_back(std::move(leaf));
        }
    }
    _pendingTimes.clear();
    _hasPendingTimes.store(false, std::memory_order_relaxed);
    return leaves;
}

} // namespace FastTransport::FileSystem
