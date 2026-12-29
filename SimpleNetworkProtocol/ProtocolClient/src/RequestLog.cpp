#include "RequestLog.hpp"

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iterator>
#include <memory>
#include <numeric>
#include <random>
#include <set>
#include <span>
#include <utility>
#include <vector>

#include "ChangeJournal.hpp"
#include "FileSystem/RequestWriteJob.hpp"
#include "LocalChange.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"

namespace FastTransport::TaskQueue {

namespace {
    // An open of a file the application did not wait for (RequestOpenJob).
    bool IsSilentOpen(std::span<const std::byte> content)
    {
        std::uint64_t requestId = NoWaitingRequest;
        if (RequestLog::TypeOf(content) != MessageType::RequestOpen) {
            return false;
        }
        std::memcpy(&requestId, content.subspan(sizeof(MessageType)).data(), sizeof(requestId));
        return requestId == NoWaitingRequest;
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

void RequestLog::Add(Protocol::MessageWriter& message, LocalChange&& change, const JournalContext& context, ChangeJournal::Data data, bool overtakes, ChangeJournal::DataPlace place)
{
    const std::size_t size = message.GetWrittenSize();
    std::vector<std::byte> begin(size - (data != nullptr ? data->GetData().Size() : 0));
    message.CopyWritten(begin);
    const auto head = std::make_shared<const std::vector<std::byte>>(std::move(begin));
    const bool journaled = _journal != nullptr && !context.Empty() && _journal->Add(_lastId, context, head, data, place);
    Request request { .change = std::move(change), .size = size, .head = head, .data = journaled ? nullptr : std::move(data), .overtakes = overtakes };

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
    assert(GetPackets(requestId, request) == nullptr);
    const auto data = request.size > request.head->size() ? _journal->GetWritten(requestId) : ChangeJournal::Written {};
    if (data.file.size != 0) {
        RequestWriteJob::Repeat(writer, *request.head, data.file);
        return;
    }
    writer.write(request.head->data(), request.head->size());
    writer.write(data.bytes.data(), data.bytes.size());
}

ChangeJournal::Data RequestLog::GetPackets(std::uint64_t requestId, const Request& request) const
{
    const bool inJournal = request.data == nullptr && request.size > request.head->size();
    return inJournal ? _journal->GetData(requestId) : request.data;
}

LocalChange RequestLog::Answered(std::uint64_t requestId)
{
    LocalChange change;
    bool overtook = true;
    if (const auto request = _requests.extract(requestId); !request.empty()) {
        change = std::move(request.mapped().change);
        overtook = request.mapped().overtakes || request.mapped().hurried;
        if (_journal != nullptr) {
            _journal->Answered(requestId);
        }
    }
    DropSilent(_silentOvertaking, requestId);
    if (!overtook) {
        DropSilent(_silent, requestId);
        _done = std::max(_done, requestId);
        _hurried.erase(_hurried.begin(), _hurried.upper_bound(_done));
    }
    return change;
}

bool RequestLog::OthersWait(std::span<const std::uint64_t> needed) const
{
    for (const auto& [requestId, request] : _requests) {
        if (needed.empty() || requestId > needed.back()) {
            return false;
        }
        if (requestId == needed.front()) {
            needed = needed.subspan(1);
        } else if (!request.overtakes) {
            return true;
        }
    }
    return false;
}

bool RequestLog::Hurry(std::span<const std::uint64_t> needed)
{
    const auto added = static_cast<std::size_t>(std::ranges::count_if(needed, [this](std::uint64_t request) { return !_hurried.contains(request); }));
    const auto bytes = std::accumulate(needed.begin(), needed.end(), std::size_t { 0 }, [this](std::size_t sum, std::uint64_t request) { return sum + _requests.at(request).size; });
    if (_hurried.size() + added > MaxHurriedRequests || bytes > MaxHurriedBytes) {
        return false;
    }
    for (const std::uint64_t request : needed) {
        _requests.at(request).hurried = true;
        _hurried.insert(request);
    }
    return true;
}

void RequestLog::DropDone(std::uint64_t done)
{
    // The files opened by them are among the open files (ClientSession::OpenFile).
    DropSilent(_silentOvertaking, done + 1);
    DropSilent(_silent, done + 1);
    for (auto& [requestId, request] : _requests) {
        request.overtakes = false;
        request.hurried = false;
    }
    _hurried.clear();
    std::deque<std::uint64_t> silent;
    std::ranges::merge(_silent, _silentOvertaking, std::back_inserter(silent));
    _silent = std::move(silent);
    _silentOvertaking.clear();
}

std::set<std::shared_ptr<FileSystem::Leaf>> RequestLog::GetWritten(std::uint64_t done) const
{
    std::set<std::shared_ptr<FileSystem::Leaf>> written;
    for (const auto& [requestId, request] : _requests) {
        if (requestId > done) {
            break;
        }
        if (request.change.written != nullptr) {
            written.insert(request.change.written);
        }
    }
    return written;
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
