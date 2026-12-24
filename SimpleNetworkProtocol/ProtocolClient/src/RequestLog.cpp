#include "RequestLog.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fuse3/fuse_lowlevel.h>
#include <iterator>
#include <memory>
#include <random>
#include <span>
#include <utility>
#include <vector>

#include "ChangeJournal.hpp"
#include "LocalChange.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"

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

void RequestLog::Add(Protocol::MessageWriter& message, LocalChange&& change, const JournalContext& context, ChangeJournal::Bytes data, bool overtakes)
{
    const std::size_t size = message.GetWrittenSize();
    std::vector<std::byte> begin(size - (data != nullptr ? data->size() : 0));
    message.CopyWritten(begin);
    const auto head = std::make_shared<const std::vector<std::byte>>(std::move(begin));
    const bool journaled = _journal != nullptr && !context.Empty() && _journal->Add(_lastId, context, head, data);
    Request request { .head = head, .data = journaled ? nullptr : std::move(data), .size = size, .change = std::move(change), .overtakes = overtakes };

    switch (TypeOf(*head)) {
    case MessageType::RequestForgetMulti:
        // A new server is told what the client still holds.
        return;
    case MessageType::RequestSetTimes:
        (overtakes ? _silentOvertaking : _silent).push_back(_lastId);
        break;
    default:
        if (IsSilentOpen(*head)) {
            (overtakes ? _silentOvertaking : _silent).push_back(_lastId);
        }
        break;
    }
    _requests.emplace(_lastId, std::move(request));
}

void RequestLog::Write(std::uint64_t requestId, const Request& request, Protocol::MessageWriter& writer) const
{
    writer.write(request.head->data(), request.head->size());
    if (request.data != nullptr) {
        writer.write(request.data->data(), request.data->size());
    } else if (request.size > request.head->size()) {
        const auto data = _journal->GetData(requestId);
        writer.write(data.bytes.data(), data.bytes.size());
    }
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
