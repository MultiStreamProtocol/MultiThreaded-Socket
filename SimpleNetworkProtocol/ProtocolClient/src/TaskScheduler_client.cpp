#include "ClientTaskScheduler.hpp"
#include <Tracy.hpp>

#include <algorithm>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <mutex>
#include <set>
#include <stop_token>
#include <thread>
#include <utility>

#include "ChangeJournal.hpp"
#include "FileSystem/DropUnusedMetadataJob.hpp"
#include "FileSystem/FileCache/DropUnusedCacheJob.hpp"
#include "FileSystem/FileCache/ReadReplyJob.hpp"
#include "FileSystem/FlushTimesJob.hpp"
#include "FileSystem/NotifySessionJob.hpp"
#include "FileTree.hpp"
#include "FuseNetworkJob.hpp"
#include "FuseRequestTracker.hpp"
#include "LocalChanges.hpp"
#include "Logger.hpp"
#include "MessageWriter.hpp"
#include "ResponseInFuseNetworkJob.hpp"
#include "RunJob.hpp"
#include "SendMessageJob.hpp"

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
    , _recovery(fileTree, _requestLog, journal, *this)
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
        _recovery.Start(stop);
    });
}

ClientTaskScheduler::~ClientTaskScheduler() // NOLINT(bugprone-exception-escape)
{
    _housekeeper.request_stop();
    _housekeeper.join();
    // Drain the common queues BEFORE returning so the vptr transition into
    // ~TaskSchedulerBase happens with no live workers that could observe a
    // half-changed vtable via virtual dispatch on `*this`.
    Connection().StopSending();
    ShutdownCommonQueues();
    // After the shards, which fill them. A job left there replies with EIO.
    for (auto& queue : _replyQueues) {
        queue.RequestStop();
    }
    for (auto& queue : _replyQueues) {
        queue.Join();
    }
    // No answer will come now, and the FUSE session is still there.
    GetPendingRequests().FailAll(EIO);
    FailSyncs();
    Tree().GetClientSession().GetUnsyncedChanges().DropReplies();
    Tree().CancelAllPendingJobs();
    if (_journal != nullptr) {
        // The jobs of the cache are gone.
        _journal->PlaceRest();
        _journal->Drain();
    }
}

void ClientTaskScheduler::ScheduleReadReply(std::unique_ptr<FileCache::ReadReplyJob>&& job)
{
    const std::size_t index = _nextReplyQueue.fetch_add(1, std::memory_order_relaxed) % ReplyThreadCount;
    _replyQueues.at(index).Async([job = std::move(job)](const std::stop_token& /*stop*/) {
        ZoneScopedN("TaskScheduler::ScheduleReadReply");
        RunJob(*job, [&] { job->Reply(); });
    });
}

void ClientTaskScheduler::ScheduleFuseNetworkJob(std::unique_ptr<FuseNetworkJob>&& job)
{
    PostToMainQueue([job = std::move(job), this](std::stop_token stop) mutable {
        ZoneScopedN("TaskScheduler::ScheduleFuseNetworkJob");
        NoteAnsweredHere();
        static constexpr size_t MaxWriterPackets = 1100;
        // The longest paths need a few.
        static constexpr size_t MinWriterPackets = 8;
        auto writerPackets = job->TakePackets();
        if (writerPackets.empty()) {
            const size_t neededPackets = std::max(job->GetWriterPacketsNeeded(), MinWriterPackets);
            assert(neededPackets <= MaxWriterPackets);
            while (!FillFreeSendPackets(stop, neededPackets)) {
                if (stop.stop_requested()) {
                    // The client ends, and the packets do not come any more. A request that has
                    // no reply yet gets EIO (WaitingRequest).
                    return;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            writerPackets = FreeSendPackets().TryGenerate(MaxWriterPackets);
        }
        Tree().GetClientSession().GetUnsyncedChanges().SetLinkBytes(std::uint64_t { Connection().GetLinkPackets() } * writerPackets.front()->GetCapacity());
        Protocol::MessageWriter writer(std::move(writerPackets));
        const auto requestId = _requestLog.NextId();
        writer.SetId(requestId);
        job->SetRequestId(requestId);
        job->AttachTree(Tree());
        job->AttachRequests(_requestLog);
        job->AttachPendingRequests(GetPendingRequests());
        if (_journal != nullptr) {
            Tree().GetClientSession().GetUnsyncedChanges().SetDurable(_journal->IsReady());
            job->SetPlacer([journal = _journal, requestId](ChangeJournal::CacheFile file, off_t offset) { journal->Place(requestId, std::move(file), offset); });
        }
        bool isLogged = false;
        job->SetLog([this, &isLogged, &job = *job](Protocol::MessageWriter& message) {
            if (message.GetWrittenSize() > 0) {
                isLogged = true;
                _requestLog.Add(message, job.TakeChange(), job.GetLoggedContext(), job.GetLoggedData(), job.Overtakes(), job.GetDataPlace());
            }
        });
        Message freePackets;
        try {
            freePackets = RunJob(*job, [&] { return job->ExecuteMain(stop, writer); });
        } catch (const std::exception& e) {
            LOGGER() << "[ClientTaskScheduler] " << "a request failed: " << requestId << ' ' << e.what();
            // What is logged is complete, and the application may know of it: it is sent.
            if (!isLogged) {
                DropRequest(*job, requestId, writer);
            }
        }
        freePackets.splice(job->GetFreeReadPackets());

        job->LogRequest(writer);
        if (job->Overtakes()) {
            writer.SetId(requestId | Protocol::MessageWriter::OvertakesBit);
        }
        auto writedPackets = writer.GetWritedPackets();
        TRACER() << "writedPackets.size() 2: " << writedPackets.size();
        if (_recovery.IsRecovering()) {
            // It is sent when the server is ready.
            Connection().AddFreeSendPackets(std::move(writedPackets));
        } else if (!writedPackets.empty()) {
            ScheduleWriteNetworkJob(job->Overtakes()
                    ? SendMessageJob::CreateUrgent(std::move(writedPackets), GetSession(), job->TakeNeededRequests())
                    : std::make_unique<SendMessageJob>(std::move(writedPackets), GetSession()));
        }

        if (!freePackets.empty()) {
            ReturnFreeRecvPackets(std::move(freePackets));
        }
        AddFreeSendPackets(writer.GetPackets());
        TRACER() << "2freePackets.size(): " << FreeSendPackets().size();
        if (auto next = job->TakeNext(); next != nullptr) {
            ScheduleFuseNetworkJob(std::move(next));
        }
        for (auto& cacheJob : job->TakeCacheJobs()) {
            ScheduleCacheTreeJob(std::move(cacheJob));
        }
    });
}

void ClientTaskScheduler::DropRequest(FuseNetworkJob& job, std::uint64_t requestId, Protocol::MessageWriter& writer)
{
    auto packets = writer.GetWritedPackets();
    packets.splice(writer.GetPackets());
    writer = Protocol::MessageWriter(std::move(packets));
    FailWaiting(requestId);
    if (const auto change = job.TakeChange(); !change.Empty()) {
        LocalChanges::End(Tree(), change);
        LocalChanges::Refuse(Tree(), change, EIO);
    }
    job.OnFailed();
}

bool ClientTaskScheduler::FillFreeSendPackets(const std::stop_token& stop, std::size_t packets)
{
    constexpr std::size_t Spare = 100;
    constexpr auto Patience = std::chrono::milliseconds(50);
    while (FreeSendPackets().size() < packets) {
        if (stop.stop_requested() || Connection().IsClosed()) {
            return false;
        }
        const std::size_t missing = packets - FreeSendPackets().size();
        AddFreeSendPackets(_sendPool->Take(stop, 1, missing + Spare, 0, Patience));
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
    AddFreeSendPackets(writer.GetPackets());
}

void ClientTaskScheduler::SendPackets(Message&& packets)
{
    ScheduleWriteNetworkJob(std::make_unique<SendMessageJob>(std::move(packets), GetSession()));
}

void ClientTaskScheduler::BeginSession(std::stop_token stop)
{
    NoteAnsweredHere();
    _recovery.OnServerRestarted(stop);
}

void ClientTaskScheduler::OnServerReady(std::stop_token stop, std::uint64_t done, std::uint64_t begun)
{
    _recovery.OnServerReady(stop, done, begun);
}

std::set<std::shared_ptr<FileSystem::Leaf>> ClientTaskScheduler::GetUnansweredWrites(std::uint64_t done) const
{
    // During a replay `done` counts the requests of the earlier client; those of
    // this one were not sent yet.
    return _recovery.IsReplaying() ? std::set<std::shared_ptr<FileSystem::Leaf>> {} : _requestLog.GetWritten(done);
}

void ClientTaskScheduler::FailSyncsIfServerIsGone()
{
    if (!Connection().IsClosed() && Connection().GetSilence() < Tree().GetClientSession().GetServerTimeout()) {
        return;
    }
    FailSyncs();
}

void ClientTaskScheduler::FailSyncs()
{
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

void ClientTaskScheduler::FailRequest(std::uint64_t requestId)
{
    PostToMainQueue([this, requestId](std::stop_token /*stop*/) { FailPending(requestId); });
}

void ClientTaskScheduler::FailPending(std::uint64_t requestId)
{
    // During a replay the IDs are those of an earlier client: a request of this
    // one may have the same.
    if (requestId == 0 || _recovery.IsReplaying()) {
        return;
    }
    FailWaiting(requestId);
}

void ClientTaskScheduler::FailWaiting(std::uint64_t requestId)
{
    auto request = GetPendingRequests().Take(requestId);
    if (request == nullptr) {
        return;
    }
    (void)Tree().GetClientSession().TakeSentRequest(requestId);
    LOGGER() << "[ClientTaskScheduler] " << "no answer that can be used, the request fails: " << requestId;
    // The process may be gone by now.
    FUSE_REPLY_SHUTDOWN(fuse_reply_err(FUSE_UNTRACK(request), EIO));
}

ClientTaskScheduler::Message ClientTaskScheduler::FailAnswer(ResponseInFuseNetworkJob& job)
{
    try {
        return RunJob(job, [&] { return job.OnFailed(*this, Tree()); });
    } catch (const std::exception& e) {
        LOGGER() << "[ClientTaskScheduler] " << "an answer cannot be used, what waits for it has no reply: " << e.what();
    }
    return {};
}

void ClientTaskScheduler::RunAnswerHere(ResponseInFuseNetworkJob& job)
{
    ZoneScopedN("TaskScheduler::RunAnswerHere");
    if (const std::uint64_t answered = job.GetReader().GetId(); answered != 0) {
        _answeredHere.LockedPushBack(std::uint64_t { answered });
    }
    Message freePackets;
    try {
        freePackets = RunJob(job, [&] { return job.ExecuteResponse(*this, {}, Tree()); });
    } catch (const std::exception& e) {
        // The thread that received it must go on with the next message.
        LOGGER() << "[ClientTaskScheduler] " << "an answer failed: " << e.what();
        freePackets = FailAnswer(job);
    }
    freePackets.splice(job.GetFreeReadPackets());
    if (!freePackets.empty()) {
        ReturnFreeRecvPackets(std::move(freePackets));
    }
}

void ClientTaskScheduler::NoteAnsweredHere()
{
    Containers::MultiList<std::uint64_t> answered;
    _answeredHere.LockedSwap(answered);
    if (answered.empty()) {
        return;
    }
    for (const std::uint64_t request : answered) {
        (void)_requestLog.Answered(request);
    }
    Tree().GetClientSession().GetRequestOrder().NoteDone(_requestLog.GetDone());
}

void ClientTaskScheduler::ScheduleResponseInFuseNetworkJob(std::unique_ptr<ResponseInFuseNetworkJob>&& job)
{
    // A replay at the start gets no such answers: nothing was asked for yet.
    if (!job->NeedsMainQueue()) {
        const auto here = std::move(job);
        RunAnswerHere(*here);
        return;
    }
    PostToMainQueue([job = std::move(job), this](std::stop_token stop) mutable {
        ZoneScopedN("TaskScheduler::ScheduleResponseInFuseNetworkJob");
        NoteAnsweredHere();
        if (_recovery.IsReplaying() && dynamic_cast<NotifySessionJob*>(job.get()) == nullptr) {
            _recovery.NoteReplayAnswer(job->GetReader());
            ReturnFreeRecvPackets(job->GetFreeReadPackets());
            return;
        }
        const std::uint64_t answered = job->GetReader().GetId();
        if (answered != 0) {
            job->SetChange(_requestLog.Answered(answered));
            Tree().GetClientSession().GetRequestOrder().NoteDone(_requestLog.GetDone());
        }
        Message freePackets;
        try {
            freePackets = RunJob(*job, [&] { return job->ExecuteResponse(*this, stop, Tree()); });
        } catch (...) {
            // Finds nothing if the job has taken the request already.
            FailPending(answered);
            auto packets = FailAnswer(*job);
            packets.splice(job->GetFreeReadPackets());
            if (!packets.empty()) {
                ReturnFreeRecvPackets(std::move(packets));
            }
            throw;
        }
        freePackets.splice(job->GetFreeReadPackets());

        if (!freePackets.empty()) {
            ReturnFreeRecvPackets(std::move(freePackets));
        }
    });
}

} // namespace FastTransport::TaskQueue
