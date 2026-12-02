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

std::shared_ptr<RemoteFileHandle> RemoteFileHandleRegistry::Acquire(RemoteFileId handleId)
{
    const std::scoped_lock lock(_mutex);
    auto entry = _handles.find(handleId);
    if (entry == _handles.end()) {
        return nullptr;
    }
    return entry->second;
}

std::shared_ptr<RemoteFileHandle> RemoteFileHandleRegistry::Take(RemoteFileId handleId)
{
    const std::scoped_lock lock(_mutex);
    auto entry = _handles.find(handleId);
    if (entry == _handles.end()) {
        return nullptr;
    }
    auto owner = std::move(entry->second);
    _handles.erase(entry);
    return owner;
}

} // namespace FastTransport::FileSystem
