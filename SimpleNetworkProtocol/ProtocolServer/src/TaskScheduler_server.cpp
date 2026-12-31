#include "ServerTaskScheduler.hpp"
#include <Tracy.hpp>

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <memory>
#include <stop_token>
#include <utility>

#include "FileSystem/ResponseDiskJob.hpp"
#include "InotifyWatcherJob.hpp"
#include "Logger.hpp"
#include "PayloadSize.hpp"
#include "RequestProgress.hpp"
#include "ResponseFuseNetworkJob.hpp"
#include "RunJob.hpp"
#include "SendMessageJob.hpp"
#include "SendPool.hpp"

#define TRACER() TRACE_LOGGER() << "[TaskScheduler] " // NOLINT(cppcoreguidelines-macro-usage)

namespace FastTransport::TaskQueue {

namespace {

    // Without what a job has written.
    void Empty(Protocol::MessageWriter& writer, std::uint64_t messageId)
    {
        auto packets = writer.GetWritedPackets();
        packets.splice(writer.GetPackets());
        writer = Protocol::MessageWriter(std::move(packets));
        writer.SetId(messageId);
    }

    // After the job has read it.
    void LogIfBad(ResponseFuseNetworkJob& job)
    {
        if (const auto& reader = job.GetReader(); reader.IsBad()) {
            LOGGER() << "[ServerTaskScheduler] " << "the client sent a request that is too short, or with a wrong length in it: " << reader.GetId();
        }
    }
} // namespace

// ===========================================================================
// Server-only implementation: handlers for incoming requests, outgoing
// responses, server-side disk reads, and inotify watching.
// ===========================================================================

ServerTaskScheduler::ServerTaskScheduler(IConnection& connection, FileTree& fileTree)
    : TaskSchedulerBase(connection, fileTree)
    , _lane(WriteThreadCount, [this](std::size_t thread) { WakeWriter(thread); }, [this](std::uint64_t request) { _progress.NoteDone(request); })
    , _progress(fileTree.GetCache().GetCacheFolder() / "progress")
{
}

void ServerTaskScheduler::WakeWriter(std::size_t thread)
{
    _writeQueues.at(thread).Async([this, thread](const std::stop_token& stop) {
        if (const auto written = _lane.RunNextWrite(stop, thread); written) {
            // After Answer: when no write is left, all are answered, and the answers
            // of later requests follow them.
            PostToMainQueue([this, request = *written](const std::stop_token& mainStop) { _lane.OnWritten(mainStop, request); });
        }
    });
}

ServerTaskScheduler::~ServerTaskScheduler() // NOLINT(bugprone-exception-escape)
{
    // Stop and join the own queues first — their workers may schedule onto
    // _mainQueue. Then drain the common queues BEFORE returning, so the vptr
    // transition into ~TaskSchedulerBase happens with no live workers that
    // could observe a half-changed vtable via virtual dispatch on `*this`.
    Connection().StopSending();
    _inotifyQueue.RequestStop();
    for (auto& queue : _writeQueues) {
        queue.RequestStop();
    }
    _inotifyQueue.Join();
    for (auto& queue : _writeQueues) {
        queue.Join();
    }
    _writebackQueue.RequestStop();
    _writebackQueue.Join();
    ShutdownCommonQueues();
}

void ServerTaskScheduler::BeginSession(std::stop_token stop)
{
    LOGGER() << "[ServerTaskScheduler] " << "a new session with the client begins";
    // The writes that wait need the files of the last session.
    _lane.DropHeld(stop);
    _lane.Run(stop, { .id = 0, .task = [this](const std::stop_token& /*stop*/, Mode /*mode*/) { Tree().GetServerFiles().ForgetClient(); }, .write = {}, .place = {} });
}

void ServerTaskScheduler::AddToLane(const std::stop_token& stop, const Protocol::MessageReader& reader, RequestLane::Request&& request)
{
    if (reader.IsHurried()) {
        _lane.Hold(std::move(request));
    } else {
        _lane.Run(stop, std::move(request));
    }
}

void ServerTaskScheduler::ScheduleResponseFuseNetworkJob(std::unique_ptr<ResponseFuseNetworkJob>&& job)
{
    PostToMainQueue([job = std::move(job), this](const std::stop_token& stop) mutable {
        const auto& reader = job->GetReader();
        if (reader.Overtakes()) {
            RunRequest(stop, *job, GetSession(), Mode::Ordered);
            return;
        }
        AddToLane(stop, reader, { .id = reader.GetId(), .task = [job = std::move(job), session = GetSession(), this](const std::stop_token& laneStop, Mode mode) { RunRequest(laneStop, *job, session, mode); }, .write = {}, .place = {} });
    });
}

void ServerTaskScheduler::RunRequest(const std::stop_token& stop, ResponseFuseNetworkJob& job, std::uint32_t session, Mode mode)
{
    // Nobody would get the answer. It is not counted as done, so the client sends
    // it again to the next run of the server.
    if (mode == Mode::Drop || Connection().IsClosed()) {
        ReturnFreeRecvPackets(job.GetFreeReadPackets());
        return;
    }
    ZoneScopedN("TaskScheduler::RunRequest");
    // The replies are up to 1.4 MB long.
    const size_t writerPackets = Protocol::ScalePackets(1100, Connection().GetSendPool()->GetPayloadSize());
    // A reply may need all of them, and one wait may bring only a few.
    while (FreeSendPackets().size() < writerPackets && !stop.stop_requested() && !Connection().IsClosed()) {
        ZoneScopedN("RunRequest::Send2Wait");
        auto freePackets = Connection().Send2(stop, Protocol::IPacket::List());
        AddFreeSendPackets(std::move(freePackets));
    }
    if (Connection().IsClosed()) {
        ReturnFreeRecvPackets(job.GetFreeReadPackets());
        return;
    }
    assert(!FreeSendPackets().empty());
    Protocol::MessageWriter writer(FreeSendPackets().TryGenerate(writerPackets));
    Message freePackets = Execute(stop, job, writer, mode);
    freePackets.splice(job.GetFreeReadPackets());

    auto writedPackets = writer.GetWritedPackets();
    TRACER() << "writedPackets.size(): " << writedPackets.size();
    if (!writedPackets.empty()) {
        ScheduleWriteNetworkJob(std::make_unique<SendMessageJob>(std::move(writedPackets), session));
    }

    if (!freePackets.empty()) {
        ReturnFreeRecvPackets(std::move(freePackets));
    }
    AddFreeSendPackets(writer.GetPackets());
    TRACER() << "1freePackets.size(): " << FreeSendPackets().size();
}

ServerTaskScheduler::Message ServerTaskScheduler::AnswerOrRefuse(const std::stop_token& stop, ResponseFuseNetworkJob& job, Protocol::MessageWriter& writer)
{
    const std::uint64_t request = job.GetReader().GetId();
    const auto run = [&] { return RunJob(job, [&] { return job.ExecuteResponse(stop, writer, Tree()); }); };
    try {
        Message unusedPackets = run();
        LogIfBad(job);
        return unusedPackets;
    } catch (const std::exception& e) {
        LOGGER() << "[ServerTaskScheduler] " << "a request failed: " << request << ' ' << e.what();
    }
    Empty(writer, request);
    job.Refuse();
    try {
        return run();
    } catch (const std::exception& e) {
        LOGGER() << "[ServerTaskScheduler] " << "a request gets no answer: " << request << ' ' << e.what();
    }
    Empty(writer, request);
    return {};
}

ServerTaskScheduler::Message ServerTaskScheduler::Execute(const std::stop_token& stop, ResponseFuseNetworkJob& job, Protocol::MessageWriter& writer, Mode mode)
{
    ZoneScopedN("TaskScheduler::Execute");
    const std::uint64_t request = job.GetReader().GetId();
    writer.SetId(request);
    if (job.GetReader().Overtakes()) {
        return AnswerOrRefuse(stop, job, writer);
    }
    using Repeat = ResponseFuseNetworkJob::Repeat;
    using Early = RequestProgress::Early;
    auto repeat = Repeat::No;
    if (job.GetReader().IsRepeated()) {
        const auto early = _progress.GetEarly(request);
        if (request <= _progress.GetDone()) {
            repeat = Repeat::Done;
        } else if (early == Early::Done) {
            repeat = Repeat::DoneEarly;
        } else if (request <= _progress.GetBegun() || early == Early::Begun) {
            repeat = Repeat::Maybe;
        }
    }
    job.SetProgress(_progress, repeat);
    const bool counted = job.ChangesFiles() && request != 0 && repeat != Repeat::Done;
    if (counted) {
        if (mode == Mode::Early) {
            _progress.BeginEarly(request);
        } else {
            _progress.Begin(request);
        }
    } else if (mode == Mode::Ordered && request != 0) {
        _progress.NotePassed(request);
    }
    Message freePackets = AnswerOrRefuse(stop, job, writer);
    if (counted) {
        // The error of one that was done early is noted already.
        const int error = repeat == Repeat::DoneEarly ? 0 : job.GetResult();
        if (mode == Mode::Early) {
            _progress.FinishEarly(request, error);
        } else if (dynamic_cast<const ResponseDiskJob*>(&job) != nullptr) {
            // The lane notes when those before it are done too.
            _progress.NoteError(request, error);
        } else {
            _progress.Finish(request, error);
        }
    }
    return freePackets;
}

void ServerTaskScheduler::ScheduleResponseDiskJob(std::unique_ptr<ResponseDiskJob>&& job)
{
    PostToMainQueue([job = std::move(job), this](const std::stop_token& stop) mutable {
        const std::uint32_t session = GetSession();
        const auto& reader = job->GetReader();
        RunJob(*job, [&] { job->ReadRequest(); });
        if (reader.Overtakes()) {
            assert(!job->ChangesFiles());
            BeginHurry(stop, std::move(job), session);
            return;
        }
        RequestLane::Request request { .id = reader.GetId(), .task = {}, .write = {}, .place = {} };
        if (job->ChangesFiles()) {
            // The job is there as long as the request waits.
            request.place = [this, &job = *job] { return job.GetWrittenPlace(Tree()); };
            request.write = [job = std::move(job), session, this](const std::stop_token& laneStop) mutable -> RequestLane::Task {
                auto packets = TakeReplyPackets(laneStop, *job);
                return [job = std::move(job), packets = std::move(packets), session, this](const std::stop_token& diskStop, Mode mode) mutable {
                    RunDiskJob(diskStop, *job, std::move(packets), session, mode);
                };
            };
        } else {
            request.task = [job = std::move(job), session, this](const std::stop_token& laneStop, Mode /*mode*/) mutable {
                // Those before it were dropped, not done, if the connection is closed.
                if (!Connection().IsClosed()) {
                    _progress.NotePassed(job->GetReader().GetId());
                }
                StartDiskJob(laneStop, std::move(job), session);
            };
        }
        AddToLane(stop, reader, std::move(request));
    });
}

void ServerTaskScheduler::BeginHurry(const std::stop_token& stop, std::unique_ptr<ResponseDiskJob>&& job, std::uint32_t session)
{
    const auto hurry = std::make_shared<Hurry>();
    hurry->session = session;
    // All of them have arrived: they were sent before this one.
    const auto needed = job->GetNeededRequests();
    auto taken = _lane.TakeAll(stop, needed);
    for (std::size_t index = 0; index < needed.size(); ++index) {
        hurry->steps.push_back({ .request = needed[index], .taken = std::move(taken.at(index)) });
    }
    hurry->job = std::move(job);
    GoOn(stop, hurry);
}

void ServerTaskScheduler::GoOn(const std::stop_token& stop, const std::shared_ptr<Hurry>& hurry)
{
    while (!hurry->steps.empty()) {
        auto step = std::move(hurry->steps.front());
        hurry->steps.pop_front();
        if (!step.taken) {
            const auto goOn = [this, hurry, stop] {
                // Not from inside the lane.
                PostToMainQueue([this, hurry](const std::stop_token& mainStop) { GoOn(mainStop, hurry); });
            };
            if (_lane.Watch(step.request, goOn)) {
                return;
            }
            // It is done.
            continue;
        }
        if (step.taken->isWrite) {
            PostToDiskQueue([this, hurry, request = step.request, task = std::move(step.taken->task)](const std::stop_token& diskStop) mutable {
                task(diskStop, Mode::Early);
                PostToMainQueue([this, hurry, request](const std::stop_token& mainStop) {
                    _lane.OnEarly(mainStop, request);
                    GoOn(mainStop, hurry);
                });
            });
            return;
        }
        step.taken->task(stop, Mode::Early);
        _lane.OnEarly(stop, step.request);
    }
    // An error of theirs must be there before the fsync ends.
    _lane.AnswerNow(hurry->job->GetNeededRequests());
    StartDiskJob(stop, std::move(hurry->job), hurry->session);
}

ServerTaskScheduler::Message ServerTaskScheduler::TakeReplyPackets(const std::stop_token& stop, const ResponseDiskJob& job)
{
    if (Connection().IsClosed()) {
        // RunDiskJob drops the request.
        return {};
    }
    // _freeSendPackets is mainQueue-only.
    AddFreeSendPackets(Connection().TryGetFreeSendPackets());
    // Only the packets the reply needs: a read takes a share of the pool,
    // not 1100 packets of it.
    static constexpr size_t MaxWriterPackets = 1100;
    const size_t neededPackets = std::min(job.GetWriterPacketsNeeded(Connection().GetSendPool()->GetPayloadSize()), MaxWriterPackets);
    while (FreeSendPackets().size() < neededPackets && !stop.stop_requested() && !Connection().IsClosed()) {
        ZoneScopedN("TakeReplyPackets::Send2Wait");
        auto freePackets = Connection().Send2(stop, Protocol::IPacket::List());
        AddFreeSendPackets(std::move(freePackets));
    }
    assert(!FreeSendPackets().empty() || Connection().IsClosed());
    return FreeSendPackets().TryGenerate(neededPackets);
}

void ServerTaskScheduler::StartDiskJob(const std::stop_token& stop, std::unique_ptr<ResponseDiskJob>&& job, std::uint32_t session)
{
    ZoneScopedN("TaskScheduler::StartDiskJob");
    auto writerPackets = TakeReplyPackets(stop, *job);
    PostToDiskQueue([job = std::move(job), writerPackets = std::move(writerPackets), session, this](const std::stop_token& diskStop) mutable {
        RunDiskJob(diskStop, *job, std::move(writerPackets), session, Mode::Ordered);
    });
}

void ServerTaskScheduler::RunDiskJob(const std::stop_token& stop, ResponseDiskJob& job, Message&& writerPackets, std::uint32_t session, Mode mode)
{
    ZoneScopedN("TaskScheduler::RunDiskJob");
    if (mode == Mode::Drop || Connection().IsClosed()) {
        // As in RunRequest. There may be no packets for a writer.
        Connection().AddFreeSendPackets(std::move(writerPackets));
        ReturnFreeRecvPackets(job.GetFreeReadPackets());
        if (job.ChangesFiles()) {
            _lane.Answer(job.GetReader().GetId(), {}, false);
        }
        return;
    }
    Protocol::MessageWriter writer(std::move(writerPackets));
    Message unusedDataPackets;
    if (job.ChangesFiles()) {
        unusedDataPackets = Execute(stop, job, writer, mode);
    } else {
        // Not in the lane any more.
        writer.SetId(job.GetReader().GetId() | (job.IsAnswerForAnyOrder() ? Protocol::MessageWriter::AnyOrderBit : 0));
        unusedDataPackets = AnswerOrRefuse(stop, job, writer);
    }
    Message freeRecvPackets = job.GetFreeReadPackets();
    if (auto followUp = job.TakeFollowUp(); followUp) {
        _writebackQueue.Async([followUp = std::move(followUp)](const std::stop_token& /*stop*/) mutable { followUp(); });
    }

    auto writedPackets = writer.GetWritedPackets();
    TRACER() << "RunDiskJob writedPackets.size(): " << writedPackets.size();
    RequestLane::Send send;
    if (!writedPackets.empty()) {
        send = [this, answer = std::move(writedPackets), session] mutable { ScheduleWriteNetworkJob(std::make_unique<SendMessageJob>(std::move(answer), session)); };
    }
    if (send && (!job.ChangesFiles() || mode == Mode::Early)) {
        std::exchange(send, {})();
    }
    if (job.ChangesFiles()) {
        _lane.Answer(job.GetReader().GetId(), std::move(send), true);
    }
    if (!freeRecvPackets.empty()) {
        ReturnFreeRecvPackets(std::move(freeRecvPackets));
    }
    // Unused packets go back to the connection, not through the
    // main queue: a read waiting there for free packets
    // (Connection::Send2) blocks the main queue, and would never
    // get packets queued behind it.
    auto unusedPackets = writer.GetPackets();
    unusedPackets.splice(std::move(unusedDataPackets));
    Connection().AddFreeSendPackets(std::move(unusedPackets));
}

void ServerTaskScheduler::ScheduleInotifyWatcherJob(std::unique_ptr<InotifyWatcherJob>&& job)
{
    _inotifyQueue.Async([job = std::move(job), this](std::stop_token stop) mutable {
        ZoneScopedN("TaskScheduler::ScheduleInotifyWatcherJob");
        RunJob(*job, [&] { job->ExecuteMainRead(stop, *this); });
    });
}

} // namespace FastTransport::TaskQueue
