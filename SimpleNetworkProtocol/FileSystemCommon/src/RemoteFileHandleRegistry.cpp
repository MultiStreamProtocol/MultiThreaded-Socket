#include "RemoteFileHandleRegistry.hpp"

#include <memory>
#include <mutex>
#include <utility>

#include "RemoteFileHandle.hpp"

namespace FastTransport::FileSystem {

RemoteFileId RemoteFileHandleRegistry::Register(std::shared_ptr<RemoteFileHandle> handle)
{
    const std::scoped_lock lock(_mutex);
    const auto handleId = static_cast<RemoteFileId>(_nextId++);
    _handles.emplace(handleId, std::move(handle));
    return handleId;
}

bool RemoteFileHandleRegistry::RegisterAs(RemoteFileId handleId, std::shared_ptr<RemoteFileHandle> handle)
{
    if ((std::to_underlying(handleId) & ClientFileIdBit) == 0) {
        return false;
    }
    const std::scoped_lock lock(_mutex);
    return _handles.emplace(handleId, std::move(handle)).second;
}

void RemoteFileHandleRegistry::Reclaim(RemoteFileId handleId, std::shared_ptr<RemoteFileHandle> handle)
{
    const std::scoped_lock lock(_mutex);
    _handles.insert_or_assign(handleId, std::move(handle));
}

void RemoteFileHandleRegistry::Clear()
{
    std::unordered_map<RemoteFileId, std::shared_ptr<RemoteFileHandle>> handles;
    const std::scoped_lock lock(_mutex);
    handles.swap(_handles);
}

std::shared_ptr<RemoteFileHandle> RemoteFileHandleRegistry::Acquire(RemoteFileId handleId)
{
    const std::scoped_lock lock(_mutex);
    const auto entry = _handles.find(handleId);
    if (entry == _handles.end()) {
        return nullptr;
    }
    return entry->second;
}

std::shared_ptr<RemoteFileHandle> RemoteFileHandleRegistry::Take(RemoteFileId handleId)
{
    const std::scoped_lock lock(_mutex);
    const auto entry = _handles.find(handleId);
    if (entry == _handles.end()) {
        return nullptr;
    }
    auto owner = std::move(entry->second);
    _handles.erase(entry);
    return owner;
}

} // namespace FastTransport::FileSystem
