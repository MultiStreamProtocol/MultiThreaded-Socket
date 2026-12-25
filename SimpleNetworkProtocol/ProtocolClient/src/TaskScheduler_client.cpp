#include "ClientTaskScheduler.hpp"
#include <Tracy.hpp>

#include <algorithm>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <functional>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <mutex>
#include <span>
#include <stop_token>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "ChangeJournal.hpp"
#include "FileKind.hpp"
#include "FileSystem/DropUnusedMetadataJob.hpp"
#include "FileSystem/FileCache/DropUnusedCacheJob.hpp"
#include "FileSystem/FlushTimesJob.hpp"
#include "FileSystem/NotifyInvalAllJob.hpp"
#include "FileSystem/NotifySessionJob.hpp"
#include "FileTree.hpp"
#include "FreeRecvPacketsJob.hpp"
#include "FuseNetworkJob.hpp"
#include "FuseRequestTracker.hpp"
#include "JournalReplay.hpp"
#include "Leaf.hpp"
#include "LocalChange.hpp"
#include "LocalChanges.hpp"
#include "Logger.hpp"
#include "MessageType.hpp"
#include "MessageWriter.hpp"
#include "ResponseInFuseNetworkJob.hpp"
#include "SendMessageJob.hpp"
#include "SharedPackets.hpp"

#define TRACER() TRACE_LOGGER() << "[TaskScheduler] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

// ===========================================================================
// Client-only implementation: handlers for outgoing requests, incoming
// responses, and FUSE-side cache tree work.
// ===========================================================================

ClientTaskScheduler::ClientTaskScheduler(IConnection& connection, FileTree& fileTree, ChangeJournal* journal)
    : TaskSchedulerBase(connection, fileTree)
    , _sendPool(connection.GetSendPool())
    , _requestLog(journal)
    , _journal(journal)
    , _housekeeper([this](std::stop_token stop) {
        static constexpr auto Interval = std::chrono::seconds(1);
        std::mutex mutex;
        std::condition_variable_any wake;
        std::unique_lock lock(mutex);
        auto lastDrop = std::chrono::steady_clock::now();
        while (!wake.wait_for(lock, stop, Interval, [] { return false; }) && !stop.stop_requested()) {
            FailSyncsIfServerIsGone();
            if (Tree().GetClientSession().HasPendingTimes()) {
                ScheduleFlushTimes();
            }
            // Often enough to keep data at most a tenth longer than asked.
            const auto now = std::chrono::steady_clock::now();
            const bool dropNow = now - lastDrop >= std::min<std::chrono::steady_clock::duration>(Tree().GetCache().GetDataLifetime() / 10, std::chrono::minutes(1));
            if (dropNow || Tree().HasMoreToDrop()) {
                ScheduleFuseNetworkJob(std::make_unique<DropUnusedMetadataJob>(Tree()));
            }
            if (dropNow) {
                lastDrop = now;
                for (std::size_t shard = 0; shard < FileSystem::CacheIndex::ShardCount; ++shard) {
                    ScheduleCacheTreeJob(std::make_unique<DropUnusedCacheJob>(shard));
                }
            }
        }
    })
{
    PostToMainQueue([this](std::stop_token stop) {
        BeginNextReplay();
        // Requests wait for it.
        _recovering = _replay.has_value();
        SendHello(stop);
    });
}

ClientTaskScheduler::~ClientTaskScheduler() // NOLINT(bugprone-exception-escape)
{
    _housekeeper.request_stop();
    _housekeeper.join();
    // Drain the common queues BEFORE returning so the vptr transition into
    // ~TaskSchedulerBase happens with no live workers that could observe a
    // half-changed vtable via virtual dispatch on `*this`.
    ShutdownCommonQueues();
    if (_journal != nullptr) {
        // It still replies to applications.
        _journal->Drain();
    }
}

void ClientTaskScheduler::ScheduleFuseNetworkJob(std::unique_ptr<FuseNetworkJob>&& job)
{
    PostToMainQueue([job = std::move(job), this](std::stop_token stop) mutable {
        ZoneScopedN("TaskScheduler::ScheduleFuseNetworkJob");
        static constexpr size_t MaxWriterPackets = 1100;
        // The longest paths need a few.
        static constexpr size_t MinWriterPackets = 8;
        auto writerPackets = job->TakePackets();
        if (writerPackets.empty()) {
            const size_t neededPackets = std::max(job->GetWriterPacketsNeeded(), MinWriterPackets);
            assert(neededPackets <= MaxWriterPackets);
            while (!FillFreeSendPackets(stop, neededPackets) && !stop.stop_requested()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            assert(!FreeSendPackets().empty());
            writerPackets = FreeSendPackets().TryGenerate(MaxWriterPackets);
        }
        Protocol::MessageWriter writer(std::move(writerPackets));
        const auto requestId = _requestLog.NextId();
        writer.SetId(requestId);
        job->SetRequestId(requestId);
        job->AttachTree(Tree());
        job->AttachRequests(_requestLog);
        if (_journal != nullptr) {
            Tree().GetClientSession().GetUnsyncedChanges().SetDurable(_journal->IsReady());
            job->SetGate([journal = _journal, requestId](FuseNetworkJob::Reply reply) { journal->WhenSafe(requestId, std::move(reply)); });
        }
        job->SetLog([this, &job = *job](Protocol::MessageWriter& message) {
            if (message.GetWrittenSize() > 0) {
                _requestLog.Add(message, job.TakeChange(), job.GetLoggedContext(), job.GetLoggedData(), job.Overtakes());
            }
        });
        Message freePackets = job->ExecuteMain(stop, writer);
        freePackets.splice(job->GetFreeReadPackets());

        job->LogRequest(writer);
        if (job->Overtakes()) {
            writer.SetId(requestId | Protocol::MessageWriter::OvertakesBit);
        }
        auto writedPackets = writer.GetWritedPackets();
        TRACER() << "writedPackets.size() 2: " << writedPackets.size();
        if (_recovering) {
            // Recover sends it.
            Connection().AddFreeSendPackets(std::move(writedPackets));
        } else if (!writedPackets.empty()) {
            ScheduleWriteNetworkJob(job->Overtakes()
                    ? SendMessageJob::CreateUrgent(std::move(writedPackets), GetSession(), job->TakeNeededRequests())
                    : std::make_unique<SendMessageJob>(std::move(writedPackets), GetSession()));
        }

        if (!freePackets.empty()) {
            ScheduleReadNetworkJob(std::make_unique<FreeRecvPacketsJob>(std::move(freePackets)));
        }
        FreeSendPackets().splice(writer.GetPackets());
        TRACER() << "2freePackets.size(): " << FreeSendPackets().size();
    });
}

namespace {
    std::size_t PacketsFor(std::size_t bytes)
    {
        return ((bytes + Protocol::MessageWriter::HeaderSize) / Protocol::MaxPayloadSize) + 1;
    }
} // namespace

bool ClientTaskScheduler::FillFreeSendPackets(const std::stop_token& stop, std::size_t packets)
{
    constexpr std::size_t Spare = 100;
    constexpr auto Patience = std::chrono::milliseconds(50);
    while (FreeSendPackets().size() < packets) {
        if (stop.stop_requested() || Connection().IsClosed()) {
            return false;
        }
        const std::size_t missing = packets - FreeSendPackets().size();
        FreeSendPackets().splice(_sendPool->Take(stop, 1, missing + Spare, 0, Patience));
    }
    return true;
}

void ClientTaskScheduler::SendMessage(const std::stop_token& stop, std::uint64_t messageId, std::size_t packets, const std::function<void(Protocol::MessageWriter&)>& write)
{
    if (!FillFreeSendPackets(stop, packets)) {
        return;
    }
    Protocol::MessageWriter writer(FreeSendPackets().TryGenerate(packets));
    writer.SetId(messageId);
    write(writer);
    ScheduleWriteNetworkJob(std::make_unique<SendMessageJob>(writer.GetWritedPackets(), GetSession()));
    FreeSendPackets().splice(writer.GetPackets());
}

void ClientTaskScheduler::SendHello(const std::stop_token& stop)
{
    SendMessage(stop, 0, 1, [this](Protocol::MessageWriter& writer) {
        writer << MessageType::RequestHello;
        writer << (_replay ? _replay->GetClientId() : _requestLog.GetClientId());
        writer << static_cast<std::uint8_t>(_replay ? 1 : 0);
    });
}

void ClientTaskScheduler::BeginSession(std::stop_token stop)
{
    LOGGER() << "[ClientTaskScheduler] " << "the server was started anew, unanswered requests: " << _requestLog.Size();
    _recovering = true;
    Tree().GetClientSession().GetRequestOrder().BeginSession();
    if (_replay) {
        _replay->NoteServerRestarted();
    }
    SendHello(stop);
}

void ClientTaskScheduler::OnServerReady(std::stop_token stop, std::uint64_t done, std::uint64_t begun)
{
    if (_replay) {
        Replay(stop, *_replay, done, begun);
        return;
    }
    if (_journal != nullptr) {
        _journal->SetOwner(_requestLog.GetClientId(), GetShare());
    }
    if (_recovering) {
        Recover(stop, done, begun);
        _recovering = false;
        Tree().GetClientSession().GetRequestOrder().ResumeAfter(_requestLog.GetLastId());
    }
}

std::uint64_t ClientTaskScheduler::GetShare()
{
    const auto& identity = Tree().GetClientSession().GetServerIdentity();
    return identity ? identity->share : 0;
}

void ClientTaskScheduler::BeginNextReplay()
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

void ClientTaskScheduler::Replay(const std::stop_token& stop, JournalReplay& replay, std::uint64_t done, std::uint64_t begun)
{
    const std::uint64_t client = replay.GetClientId();
    const auto unfinished = std::ranges::find_if(_journal->GetUnfinished(), [client](const auto& other) { return other.client == client; });
    if (unfinished->share != GetShare()) {
        LOGGER() << "[ClientTaskScheduler] " << "changes of an earlier client are for another server or directory, or the server has forgotten the client. They are not sent, but kept in "
                 << unfinished->files.front().parent_path() << ": " << unfinished->records.size();
        _skipped.insert(client);
        BeginNextReplay();
    } else if (replay.Continue(done, begun, [this, &stop](std::uint64_t messageId, std::size_t bytes, const auto& write) { SendMessage(stop, messageId, PacketsFor(bytes), write); })) {
        LOGGER() << "[ClientTaskScheduler] " << "the server has all changes of an earlier client";
        _journal->DropUnfinished(client);
        BeginNextReplay();
    }
    // Of the next one; or the same again, to hear when all is done.
    SendHello(stop);
}

void ClientTaskScheduler::Recover(const std::stop_token& stop, std::uint64_t done, std::uint64_t begun)
{
    LOGGER() << "[ClientTaskScheduler] " << "the server had done requests up to " << done << ", begun " << begun;
    // Nobody watched the files meanwhile.
    NotifyInvalAllJob::InvalidateAll(Tree());
    Tree().DropServerForgets();
    _requestLog.DropDone(done);
    SendReclaimedLeaves(stop, done);
    // The server has to look at the disk for these: whether they were done, and
    // the client does not know their result yet or the server does not.
    for (const auto& [requestId, request] : _requestLog.GetRequests()) {
        const bool unknown = request.change.Empty() ? requestId <= begun : (requestId > done && requestId <= begun);
        if (unknown && RequestLog::TypeOf(*request.head) == MessageType::RequestRename) {
            SendMessage(stop, 0, PacketsFor(request.head->size()), [&content = *request.head](Protocol::MessageWriter& writer) {
                writer << MessageType::RequestReclaimRename;
                writer.write(&content[sizeof(MessageType)], content.size() - sizeof(MessageType));
            });
        }
    }
    SendReclaimedFiles(stop, done);
    for (const auto& [requestId, request] : _requestLog.GetRequests()) {
        if (const auto shared = _requestLog.GetPackets(requestId, request); shared != nullptr) {
            // The connection gives back what it had of the last session.
            auto packets = Protocol::SharedPackets::TakeAgain(shared, stop);
            if (packets.empty()) {
                return;
            }
            Protocol::MessageWriter::WriteId(*packets.front(), requestId | Protocol::MessageWriter::RepeatedBit);
            ScheduleWriteNetworkJob(std::make_unique<SendMessageJob>(std::move(packets), GetSession()));
            continue;
        }
        SendMessage(stop, requestId | Protocol::MessageWriter::RepeatedBit, PacketsFor(request.size), [this, repeated = requestId, &message = request](Protocol::MessageWriter& writer) {
            _requestLog.Write(repeated, message, writer);
        });
    }
}

void ClientTaskScheduler::SendReclaimedLeaves(const std::stop_token& stop, std::uint64_t done)
{
    struct Place {
        const FileSystem::Leaf* directory;
        std::string name;
    } __attribute__((aligned(64)));
    // A file may have several.
    std::unordered_map<const FileSystem::Leaf*, std::vector<Place>> places;
    const FileSystem::Leaf* const root = &Tree().GetRoot();
    std::deque<const FileSystem::Leaf*> queue { root };
    while (!queue.empty()) {
        const auto* const directory = queue.front();
        queue.pop_front();
        for (const auto& [name, child] : directory->GetChildren()) {
            if (child->HasServerInode()) {
                places[child.get()].push_back({ .directory = directory, .name = name });
                queue.push_back(child.get());
            }
        }
    }
    // Back in time, to what the server knows.
    std::unordered_map<const FileSystem::Leaf*, std::uint64_t> linkLookups;
    const auto& requests = _requestLog.GetRequests();
    for (auto request = requests.rbegin(); request != requests.rend() && request->first > done; ++request) {
        const auto& change = request->second.change;
        const auto take = [&places](const auto& leaf, const auto& directory, const std::string& name) {
            std::erase_if(places[leaf.get()], [&](const Place& place) { return place.directory == directory.get() && place.name == name; });
        };
        const auto put = [&places, &take](const auto& leaf, const auto& directory, const std::string& name) {
            if (leaf != nullptr) {
                take(leaf, directory, name);
                places[leaf.get()].push_back({ .directory = directory.get(), .name = name });
            }
        };
        switch (change.kind) {
        case LocalChange::Kind::Create:
            places.erase(change.leaf.get());
            break;
        case LocalChange::Kind::Remove:
            put(change.leaf, change.parent, change.name);
            break;
        case LocalChange::Kind::Rename:
            take(change.leaf, change.newParent, change.newName);
            put(change.leaf, change.parent, change.name);
            put(change.replaced, change.newParent, change.newName);
            break;
        case LocalChange::Kind::Link:
            // The server looks whether the new name is there: the old one may be
            // gone already. The lookup comes with the request.
            ++linkLookups[change.leaf.get()];
            break;
        case LocalChange::Kind::SetAttributes:
        case LocalChange::Kind::None:
            break;
        }
    }
    struct Entry {
        const FileSystem::Leaf* leaf;
        const Place* place;
        std::uint64_t lookups;
    } __attribute__((aligned(32)));
    std::unordered_map<const FileSystem::Leaf*, std::vector<Entry>> entries;
    // Parents go before their children; the order in a directory does not matter.
    for (const auto& [leaf, names] : places) { // NOLINT(bugprone-nondeterministic-pointer-iteration-order)
        const auto pending = linkLookups.find(leaf);
        for (const auto& place : names) {
            entries[place.directory].push_back({ .leaf = leaf, .place = &place, .lookups = pending != linkLookups.end() ? pending->second : 0 });
        }
    }

    // Names are at most 255 bytes long.
    constexpr std::size_t LeavesPerMessage = 500;
    constexpr std::size_t MostBytesPerLeaf = 300;
    constexpr std::size_t Packets = (LeavesPerMessage * MostBytesPerLeaf / Protocol::MaxPayloadSize) + 2;
    std::vector<Entry> leaves;
    // Those with a name that was sent: the lookups go with the first.
    std::unordered_set<const FileSystem::Leaf*> counted;
    const auto send = [&] {
        SendMessage(stop, 0, Packets, [&](Protocol::MessageWriter& writer) {
            writer << MessageType::RequestReclaimLeaves;
            writer << static_cast<std::uint32_t>(leaves.size());
            for (const auto& [leaf, place, pending] : leaves) {
                writer << leaf->GetServerInode();
                writer << LocalChanges::WireInode(*place->directory);
                writer << (counted.insert(leaf).second ? leaf->GetServerLookups() - std::min(pending, leaf->GetServerLookups()) : std::uint64_t { 0 });
                writer << ToFileKind(leaf->GetType());
                writer << place->name;
            }
        });
        leaves.clear();
    };
    queue.push_back(root);
    while (!queue.empty()) {
        const auto* const directory = queue.front();
        queue.pop_front();
        for (const auto& entry : entries[directory]) {
            leaves.push_back(entry);
            if (entry.leaf->GetType() == std::filesystem::file_type::directory) {
                queue.push_back(entry.leaf);
            }
            if (leaves.size() == LeavesPerMessage) {
                send();
            }
        }
    }
    if (!leaves.empty()) {
        send();
    }
}

void ClientTaskScheduler::SendReclaimedFiles(const std::stop_token& stop, std::uint64_t done)
{
    constexpr std::size_t FilesPerMessage = 1000;
    constexpr std::size_t MostBytesPerFile = 32;
    constexpr std::size_t Packets = (FilesPerMessage * MostBytesPerFile / Protocol::MaxPayloadSize) + 2;
    std::vector<std::pair<FileSystem::RemoteFileId, FileSystem::ClientSession::OpenFile>> files;
    for (const auto& [remoteFile, file] : Tree().GetClientSession().GetOpenFiles()) {
        // The others are opened by the requests sent again. An open is not among
        // the changes `done` counts: it may be later and yet answered for.
        if (file.request <= done || !_requestLog.GetRequests().contains(file.request)) {
            files.emplace_back(remoteFile, file);
        }
    }
    for (std::span left(files); !left.empty();) {
        const auto part = left.first(std::min(left.size(), FilesPerMessage));
        SendMessage(stop, 0, Packets, [&](Protocol::MessageWriter& writer) {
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

void ClientTaskScheduler::FailSyncsIfServerIsGone()
{
    if (!Connection().IsClosed() && Connection().GetSilence() < Tree().GetClientSession().GetServerTimeout()) {
        return;
    }
    for (auto* const request : GetPendingSyncs().TakeAll()) {
        LOGGER() << "[ClientTaskScheduler] " << "the server does not answer, fsync fails";
        // The process may be gone by now.
        FUSE_REPLY_SHUTDOWN(fuse_reply_err(FUSE_UNTRACK(request), EIO));
    }
}

void ClientTaskScheduler::ScheduleFlushTimes()
{
    ScheduleFuseNetworkJob(std::make_unique<FlushTimesJob>(Tree()));
}

void ClientTaskScheduler::ScheduleResponseInFuseNetworkJob(std::unique_ptr<ResponseInFuseNetworkJob>&& job)
{
    PostToMainQueue([job = std::move(job), this](std::stop_token stop) mutable {
        ZoneScopedN("TaskScheduler::ScheduleResponseInFuseNetworkJob");
        if (_replay && dynamic_cast<NotifySessionJob*>(job.get()) == nullptr) {
            // All answers are for the earlier client.
            _replay->NoteAnswer(job->GetReader().GetId(), job->GetReader());
            ScheduleReadNetworkJob(std::make_unique<FreeRecvPacketsJob>(job->GetFreeReadPackets()));
            return;
        }
        if (const auto answered = job->GetReader().GetId(); answered != 0) {
            job->SetChange(_requestLog.Answered(answered));
            Tree().GetClientSession().GetRequestOrder().NoteDone(_requestLog.GetDone());
        }
        Message freePackets = job->ExecuteResponse(*this, stop, Tree());
        freePackets.splice(job->GetFreeReadPackets());

        if (!freePackets.empty()) {
            ScheduleReadNetworkJob(std::make_unique<FreeRecvPacketsJob>(std::move(freePackets)));
        }
    });
}

} // namespace FastTransport::TaskQueue
