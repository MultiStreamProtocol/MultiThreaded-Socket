#include "RequestLog.hpp"

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fuse3/fuse_lowlevel.h>
#include <random>
#include <span>
#include <utility>
#include <vector>

#include "LocalChange.hpp"
#include "MessageType.hpp"

namespace FastTransport::TaskQueue {

namespace {
    // An open of a file the application did not wait for (RequestOpenJob).
    bool IsSilentOpen(std::span<const std::byte> content)
    {
        fuse_req_t request = nullptr;
        if (RequestLog::TypeOf(content) != MessageType::RequestOpen) {
            return false;
        }
        std::memcpy(&request, content.subspan(sizeof(MessageType)).data(), sizeof(request)); // NOLINT(bugprone-multi-level-implicit-pointer-conversion,bugprone-sizeof-expression)
        return request == nullptr;
    }
} // namespace

std::uint64_t RequestLog::MakeClientId()
{
    std::random_device random;
    return (static_cast<std::uint64_t>(random()) << 32U) | random() | 1U;
}

MessageType RequestLog::TypeOf(std::span<const std::byte> content)
{
    MessageType type {};
    if (content.size() >= sizeof(type)) {
        std::memcpy(&type, content.data(), sizeof(type));
    }
    return type;
}

void RequestLog::Add(std::vector<std::byte>&& content, LocalChange&& change)
{
    switch (TypeOf(content)) {
    case MessageType::RequestForgetMulti:
        // A new server is told what the client still holds.
        return;
    case MessageType::RequestSetTimes:
        _silent.push_back(_lastId);
        break;
    default:
        if (IsSilentOpen(content)) {
            _silent.push_back(_lastId);
        }
        break;
    }
    _requests.emplace(_lastId, Request { .content = std::move(content), .change = std::move(change) });
}

LocalChange RequestLog::Answered(std::uint64_t requestId)
{
    LocalChange change;
    if (auto request = _requests.extract(requestId); !request.empty()) {
        change = std::move(request.mapped().change);
    }
    while (!_silent.empty() && _silent.front() < requestId) {
        _requests.erase(_silent.front());
        _silent.pop_front();
    }
    return change;
}

void RequestLog::DropDone(std::uint64_t done)
{
    // The files opened by them are among the open files (FileTree::OpenFile).
    while (!_silent.empty() && _silent.front() <= done) {
        _requests.erase(_silent.front());
        _silent.pop_front();
    }
}

} // namespace FastTransport::TaskQueue
