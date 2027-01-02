#include "UnsyncedChanges.hpp"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <sys/types.h>
#include <utility>

namespace FastTransport::FileSystem {

std::uint64_t UnsyncedChanges::GetLimit() const noexcept
{
    return std::min(_limit, std::max(MaxNear, LinkTimes * _linkBytes));
}

std::uint64_t UnsyncedChanges::AddWrite(std::shared_ptr<Leaf> leaf, off_t offset, std::size_t length, Reply& reply)
{
    NoteChange();
    const std::uint64_t writeId = ++_lastId;
    _bytes += length;
    if (_bytes > GetLimit() || !_durable) {
        _waiting.push_back({ .id = writeId, .leaf = leaf, .offset = offset, .length = length, .reply = std::exchange(reply, nullptr), .mustWait = !_durable });
    }
    _writes.push_back({ .id = writeId, .leaf = std::move(leaf), .offset = offset, .length = length, .reply = nullptr, .mustWait = false });
    return writeId;
}

std::optional<UnsyncedChanges::Write> UnsyncedChanges::TakeWrite(std::uint64_t writeId)
{
    // Usually the first.
    const auto found = std::ranges::find(_writes, writeId, &Write::id);
    if (found == _writes.end()) {
        return std::nullopt;
    }
    std::optional<Write> write = std::move(*found);
    _writes.erase(found);
    _bytes -= write->length;
    if (const auto waiting = std::ranges::find(_waiting, writeId, &Write::id); waiting != _waiting.end()) {
        write->reply = std::move(waiting->reply);
        _waiting.erase(waiting);
    }
    NoteAnswer();
    return write;
}

std::optional<UnsyncedChanges::Write> UnsyncedChanges::TakeConfirmed()
{
    if (_waiting.empty() || _bytes > GetLimit() || _waiting.front().mustWait) {
        return std::nullopt;
    }
    std::optional<Write> write = std::move(_waiting.front());
    _waiting.pop_front();
    return write;
}

std::uint64_t UnsyncedChanges::AddCopy(Copy&& copy)
{
    NoteChange();
    copy.id = ++_lastId;
    return _copies.emplace_back(std::move(copy)).id;
}

std::optional<UnsyncedChanges::Copy> UnsyncedChanges::TakeCopy(std::uint64_t copyId)
{
    const auto found = std::ranges::find(_copies, copyId, &Copy::id);
    if (found == _copies.end()) {
        return std::nullopt;
    }
    std::optional<Copy> copy = std::move(*found);
    _copies.erase(found);
    NoteAnswer();
    return copy;
}

void UnsyncedChanges::DropReplies()
{
    _waiting.clear();
    _copies.clear();
}

void UnsyncedChanges::AddOther()
{
    ++_others;
    NoteChange();
}

void UnsyncedChanges::NoteChange()
{
    const std::scoped_lock lock(_mutex);
    ++_pending;
}

void UnsyncedChanges::OtherAnswered()
{
    if (_others > 0) {
        --_others;
    }
    NoteAnswer();
}

void UnsyncedChanges::NoteAnswer()
{
    {
        const std::scoped_lock lock(_mutex);
        if (_pending > 0) {
            --_pending;
        }
        ++_answers;
    }
    _answered.notify_all();
}

bool UnsyncedChanges::WaitUntilSynced(std::chrono::steady_clock::duration patience)
{
    std::unique_lock lock(_mutex);
    while (_pending > 0) {
        const std::uint64_t seen = _answers;
        if (!_answered.wait_for(lock, patience, [&] { return _answers != seen; })) {
            return false;
        }
    }
    return true;
}

} // namespace FastTransport::FileSystem
