#include "RequestLog.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fuse3/fuse_lowlevel.h>
#include <iterator>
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

void RequestLog::Add(Protocol::MessageWriter& message, LocalChange&& change, const JournalContext& context, bool overtakes)
{
    const std::size_t size = message.GetWrittenSize();
    Request request { .content = {}, .copy = {}, .change = std::move(change), .overtakes = overtakes };
    std::span<std::byte> content;
    if (_journal != nullptr && !context.Empty()) {
        content = _journal->Add(_lastId, context, size);
    }
    if (content.empty()) {
        request.copy.resize(size);
        content = request.copy;
    }
    message.CopyWritten(content);
    request.content = content;
    if (_journal != nullptr) {
        _journal->Commit();
    }

    switch (TypeOf(content)) {
    case MessageType::RequestForgetMulti:
        // A new server is told what the client still holds.
        return;
    case MessageType::RequestSetTimes:
        (overtakes ? _silentOvertaking : _silent).push_back(_lastId);
        break;
    default:
        if (IsSilentOpen(content)) {
            (overtakes ? _silentOvertaking : _silent).push_back(_lastId);
        }
        break;
    }
    _requests.emplace(_lastId, std::move(request));
}

LocalChange RequestLog::Answered(std::uint64_t requestId)
{
    LocalChange change;
    bool overtook = true;
    if (auto request = _requests.extract(requestId); !request.empty()) {
        change = std::move(request.mapped().change);
        overtook = request.mapped().overtakes;
        if (_journal != nullptr) {
            _journal->Answered(requestId);
        }
    }
    DropSilent(_silentOvertaking, requestId);
    if (!overtook) {
        DropSilent(_silent, requestId);
        _done = std::max(_done, requestId);
    }
    return change;
}

void RequestLog::DropDone(std::uint64_t done)
{
    // The files opened by them are among the open files (FileTree::OpenFile).
    DropSilent(_silentOvertaking, done + 1);
    DropSilent(_silent, done + 1);
    for (auto& [requestId, request] : _requests) {
        request.overtakes = false;
    }
    std::deque<std::uint64_t> silent;
    std::ranges::merge(_silent, _silentOvertaking, std::back_inserter(silent));
    _silent = std::move(silent);
    _silentOvertaking.clear();
}

void RequestLog::DropSilent(std::deque<std::uint64_t>& silent, std::uint64_t end)
{
    while (!silent.empty() && silent.front() < end) {
        _requests.erase(silent.front());
        if (_journal != nullptr) {
            _journal->Answered(silent.front());
        }
        silent.pop_front();
    }
}

} // namespace FastTransport::TaskQueue
