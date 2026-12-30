#include "ServerFileState.hpp"

#include <memory>
#include <vector>

#include "RemoteFileHandle.hpp"

namespace FastTransport::FileSystem {

void ServerFileState::NoteOpened(const std::shared_ptr<RemoteFileHandle>& handle)
{
    std::erase_if(_openHandles, [](const auto& opened) { return opened.expired(); });
    _openHandles.push_back(handle);
}

std::shared_ptr<RemoteFileHandle> ServerFileState::GetOpenHandle() const
{
    for (const auto& opened : _openHandles) {
        if (auto handle = opened.lock(); handle != nullptr) {
            return handle;
        }
    }
    return nullptr;
}

} // namespace FastTransport::FileSystem
