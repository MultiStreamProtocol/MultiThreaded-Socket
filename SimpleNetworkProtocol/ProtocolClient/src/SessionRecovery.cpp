#include "SessionRecovery.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <span>
#include <stop_token>
#include <utility>
#include <vector>

#include "ChangeJournal.hpp"
#include "FileKind.hpp"
#include "FileSystem/NotifyInvalAllJob.hpp"
#include "FileTree.hpp"
#include "IMessageSender.hpp"
#include "JournalReplay.hpp"
#include "Leaf.hpp"
#include "LocalChanges.hpp"
#include "Logger.hpp"
#include "MessageReader.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "PayloadSize.hpp"
#include "ReclaimedLeaves.hpp"
#include "RequestLog.hpp"
#include "SharedPackets.hpp"

namespace FastTransport::TaskQueue {

namespace {
    std::size_t PacketsFor(std::size_t bytes)
    {
        return ((bytes + Protocol::MessageWriter::HeaderSize) / Protocol::DefaultPayloadSize) + 1;
    }
} // namespace

SessionRecovery::SessionRecovery(FileSystem::FileTree& tree, RequestLog& requestLog, ChangeJournal* journal, IMessageSender& sender)
    : _tree(tree)
    , _requestLog(requestLog)
    , _journal(journal)
    , _sender(sender)
{
}

void SessionRecovery::Start(const std::stop_token& stop)
{
    BeginNextReplay();
    // Requests wait for it.
    _recovering = _replay.has_value();
    SendHello(stop);
}

void SessionRecovery::OnServerRestarted(const std::stop_token& stop)
{
    LOGGER() << "[SessionRecovery] " << "a new session with the server begins, unanswered requests: " << _requestLog.get().Size();
    _recovering = true;
    _tree.get().GetClientSession().GetRequestOrder().BeginSession();
    if (_replay) {
        _replay->NoteServerRestarted();
    }
    SendHello(stop);
}

void SessionRecovery::OnServerReady(const std::stop_token& stop, std::uint64_t done, std::uint64_t begun)
{
    if (_replay) {
        Replay(stop, *_replay, done, begun);
        return;
    }
    if (_journal != nullptr) {
        _journal->SetOwner(_requestLog.get().GetClientId(), GetShare());
    }
    if (_recovering) {
        Recover(stop, done, begun);
        _recovering = false;
        _tree.get().GetClientSession().GetRequestOrder().ResumeAfter(_requestLog.get().GetLastId());
    }
}

void SessionRecovery::NoteReplayAnswer(Protocol::MessageReader& reader) const
{
    if (_replay) {
        _replay->NoteAnswer(reader.GetId(), reader);
    }
}

void SessionRecovery::SendHello(const std::stop_token& stop)
{
    _sender.get().SendMessage(stop, 0, 1, [this](Protocol::MessageWriter& writer) {
        writer << MessageType::RequestHello;
        writer << (_replay ? _replay->GetClientId() : _requestLog.get().GetClientId());
        writer << static_cast<std::uint8_t>(_replay ? 1 : 0);
    });
}

std::uint64_t SessionRecovery::GetShare() const
{
    const auto& identity = _tree.get().GetClientSession().GetServerIdentity();
    return identity ? identity->share : 0;
}

void SessionRecovery::BeginNextReplay()
{
    _replay.reset();
    if (_journal == nullptr) {
        return;
    }
    for (const auto& unfinished : _journal->GetUnfinished()) {
        if (!_skipped.contains(unfinished.client)) {
            _replay.emplace(unfinished);
            return;
        }
    }
}

void SessionRecovery::Replay(const std::stop_token& stop, JournalReplay& replay, std::uint64_t done, std::uint64_t begun)
{
    const std::uint64_t client = replay.GetClientId();
    const auto unfinished = std::ranges::find_if(_journal->GetUnfinished(), [client](const auto& other) { return other.client == client; });
    if (unfinished->share != GetShare()) {
        LOGGER() << "[SessionRecovery] " << "changes of an earlier client are for another server or directory, or the server has forgotten the client. They are not sent, but kept in "
                 << unfinished->files.front().parent_path() << ": " << unfinished->records.size();
        _skipped.insert(client);
        BeginNextReplay();
    } else if (replay.Continue(done, begun, [this, &stop](std::uint64_t messageId, std::size_t bytes, const auto& write) { _sender.get().SendMessage(stop, messageId, PacketsFor(bytes), write); })) {
        LOGGER() << "[SessionRecovery] " << "the server has all changes of an earlier client";
        _journal->DropUnfinished(client);
        BeginNextReplay();
    }
    // Of the next one; or the same again, to hear when all is done.
    SendHello(stop);
}

void SessionRecovery::Recover(const std::stop_token& stop, std::uint64_t done, std::uint64_t begun)
{
    LOGGER() << "[SessionRecovery] " << "the server had done requests up to " << done << ", begun " << begun;
    // Nobody watched the files meanwhile.
    NotifyInvalAllJob::InvalidateAll(_tree.get());
    _tree.get().DropServerForgets();
    _requestLog.get().DropDone(done);
    SendReclaimedLeaves(stop, done);
    // The server has to look at the disk for these: whether they were done, and
    // the client does not know their result yet or the server does not.
    for (const auto& [requestId, request] : _requestLog.get().GetRequests()) {
        const bool unknown = request.change.Empty() ? requestId <= begun : (requestId > done && requestId <= begun);
        if (unknown && RequestLog::TypeOf(*request.head) == MessageType::RequestRename) {
            _sender.get().SendMessage(stop, 0, PacketsFor(request.head->size()), [&content = *request.head](Protocol::MessageWriter& writer) {
                writer << MessageType::RequestReclaimRename;
                writer.write(&content[sizeof(MessageType)], content.size() - sizeof(MessageType));
            });
        }
    }
    SendReclaimedFiles(stop, done);
    for (const auto& [requestId, request] : _requestLog.get().GetRequests()) {
        if (const auto shared = _requestLog.get().GetPackets(requestId, request); shared != nullptr) {
            // The connection gives back what it had of the last session.
            auto packets = Protocol::SharedPackets::TakeAgain(shared, stop);
            if (packets.empty()) {
                return;
            }
            Protocol::MessageWriter::WriteId(*packets.front(), requestId | Protocol::MessageWriter::RepeatedBit);
            _sender.get().SendPackets(std::move(packets));
            continue;
        }
        _sender.get().SendMessage(stop, requestId | Protocol::MessageWriter::RepeatedBit, PacketsFor(request.size), [this, repeated = requestId, &message = request](Protocol::MessageWriter& writer) {
            _requestLog.get().Write(repeated, message, writer);
        });
    }
}

void SessionRecovery::SendReclaimedLeaves(const std::stop_token& stop, std::uint64_t done)
{
    // Names are at most 255 bytes long.
    constexpr std::size_t LeavesPerMessage = 500;
    constexpr std::size_t MostBytesPerLeaf = 300;
    constexpr std::size_t Packets = (LeavesPerMessage * MostBytesPerLeaf / Protocol::DefaultPayloadSize) + 2;
    const auto leaves = CollectReclaimedLeaves(_tree.get().GetRoot(), _requestLog.get().GetRequests(), done);
    for (std::span left(leaves); !left.empty();) {
        const auto part = left.first(std::min(left.size(), LeavesPerMessage));
        _sender.get().SendMessage(stop, 0, Packets, [&](Protocol::MessageWriter& writer) {
            writer << MessageType::RequestReclaimLeaves;
            writer << static_cast<std::uint32_t>(part.size());
            for (const auto& [leaf, directory, name, lookups] : part) {
                writer << leaf->GetServerInode();
                writer << LocalChanges::WireInode(*directory);
                writer << lookups;
                writer << ToFileKind(leaf->GetType());
                writer << name;
            }
        });
        left = left.subspan(part.size());
    }
}

void SessionRecovery::SendReclaimedFiles(const std::stop_token& stop, std::uint64_t done)
{
    constexpr std::size_t FilesPerMessage = 1000;
    constexpr std::size_t MostBytesPerFile = 32;
    constexpr std::size_t Packets = (FilesPerMessage * MostBytesPerFile / Protocol::DefaultPayloadSize) + 2;
    std::vector<std::pair<FileSystem::RemoteFileId, FileSystem::ClientSession::OpenFile>> files;
    for (const auto& [remoteFile, file] : _tree.get().GetClientSession().GetOpenFiles()) {
        // The others are opened by the requests sent again. An open is not among
        // the changes `done` counts: it may be later and yet answered for.
        if (file.request <= done || !_requestLog.get().GetRequests().contains(file.request)) {
            files.emplace_back(remoteFile, file);
        }
    }
    for (std::span left(files); !left.empty();) {
        const auto part = left.first(std::min(left.size(), FilesPerMessage));
        _sender.get().SendMessage(stop, 0, Packets, [&](Protocol::MessageWriter& writer) {
            writer << MessageType::RequestReclaimFiles;
            writer << static_cast<std::uint32_t>(part.size());
            for (const auto& [remoteFile, file] : part) {
                writer << remoteFile;
                writer << file.serverInode;
                writer << file.flags;
                writer << static_cast<std::uint8_t>(file.directory ? 1 : 0);
            }
        });
        left = left.subspan(part.size());
    }
}

} // namespace FastTransport::TaskQueue
