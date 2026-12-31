#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <optional>
#include <stop_token>
#include <utility>
#include <vector>

#include "CacheTreeJob.hpp"
#include "ChangeJournal.hpp"
#include "FileHandle.hpp"
#include "IPacket.hpp"
#include "Job.hpp"
#include "LocalChange.hpp"
#include "MessageReader.hpp"
#include "MessageWriter.hpp"
#include "WaitingRequest.hpp"

namespace FastTransport::FileSystem {
class FileTree;
class Leaf;
class PendingRequests;
} // namespace FastTransport::FileSystem

namespace FastTransport::TaskQueue {

class RequestLog;

class FuseNetworkJob : public Job {
protected:
    using Message = Protocol::IPacket::List;
    using Writer = Protocol::MessageWriter;
    using Reader = Protocol::MessageReader;
    using FileHandle = FileSystem::FileHandle;

public:
    virtual Message ExecuteMain(std::stop_token stop, Writer& writer) = 0;
    // ExecuteMain threw, and nothing goes to the server: ends what waits for the answer elsewhere
    // than in PendingRequests. Then the next request and the cache jobs are taken as always.
    virtual void OnFailed() { }
    // Free send packets the writer must hold for ExecuteMain: MessageWriter
    // cannot grow past the packets it was given.
    // At most, with the smallest packets (DefaultPayloadSize).
    [[nodiscard]] virtual std::size_t GetWriterPacketsNeeded() const { return 1; }

    // The packets for the message, if the job brings its own. Then it needs no others.
    [[nodiscard]] virtual Message TakePackets() { return {}; }

    // The client's tree, set by the scheduler before ExecuteMain; null in tests
    // that run a job on its own.
    void AttachTree(FileSystem::FileTree& tree) noexcept { _tree = &tree; }

    // The ID of the message ExecuteMain writes (RequestLog).
    void SetRequestId(std::uint64_t requestId) noexcept { _requestId = requestId; }
    // A request that goes to the server right after this one, or nullptr. After ExecuteMain.
    [[nodiscard]] std::unique_ptr<FuseNetworkJob> TakeNext() noexcept { return std::move(_next); }
    // What is left to do on the shards of files. After ExecuteMain.
    [[nodiscard]] std::vector<std::unique_ptr<CacheTreeJob>> TakeCacheJobs() noexcept { return std::exchange(_cacheJobs, {}); }
    // What ExecuteMain did in the client's tree without waiting for the answer.
    [[nodiscard]] LocalChange TakeChange() { return std::exchange(_change, {}); }

    // The requests the server has not answered; null in tests that run a job on
    // its own.
    void AttachRequests(RequestLog& requests) noexcept { _requests = &requests; }
    // Where the application's request waits for the answer. Needed by every job
    // that has one.
    void AttachPendingRequests(FileSystem::PendingRequests& pending) noexcept { _pendingRequests = &pending; }
    // After ExecuteMain: what must arrive before this message, if it overtakes
    // the others (IConnection::SendHurrying).
    [[nodiscard]] std::vector<std::uint64_t> TakeNeededRequests() noexcept { return std::exchange(_needed, {}); }

    // Keeps the message ExecuteMain wrote until the server has answered it.
    using Log = std::function<void(Writer& writer)>;
    void SetLog(Log log) { _log = std::move(log); }
    // The message is complete. A job that tells the application of a change
    // before the server has it calls this first. The scheduler calls it for the
    // others. Takes the change.
    void LogRequest(Writer& writer);
    [[nodiscard]] const JournalContext& GetLoggedContext() const noexcept { return _context; }
    [[nodiscard]] const ChangeJournal::Data& GetLoggedData() const noexcept { return _data; }
    [[nodiscard]] ChangeJournal::DataPlace GetDataPlace() const noexcept { return _placer ? _dataPlace : ChangeJournal::DataPlace::Journal; }

    // Tells the journal which cache file has the logged data (ChangeJournal::Place).
    using Placer = std::function<void(ChangeJournal::CacheFile file, off_t offset)>;
    void SetPlacer(Placer placer) { _placer = std::move(placer); }

    // After ExecuteMain: the message may be sent ahead of those that wait.
    [[nodiscard]] bool Overtakes() const noexcept { return _overtakes; }

    void InitReader(Reader&& reader);
    Reader& GetReader();
    Message GetFreeReadPackets();
    void Accept(ITaskScheduler& scheduler, std::unique_ptr<Job>&& job) override;

protected:
    // What the message carries for its answer: its ID, by which the answer finds
    // `request` again (PendingRequests), or NoWaitingRequest if that is null.
    // Once per message.
    [[nodiscard]] std::uint64_t WaitForAnswer(FileSystem::WaitingRequest request) const;

    // No answer will come for the application's request that waits as `requestId`.
    void FailWaiting(std::uint64_t requestId, int error) const;

    // The reply to this request will tell whether the files changed since now
    // (ClientSession::SentRequest).
    void NoteRequestSent();
    // After one of the other two: which file the reply is about.
    void NoteInodeSent(fuse_ino_t inode);
    void NoteSetAttrSent(std::optional<std::uintmax_t> truncate, bool setsMtime);

    // Requests keep the order they were made in, unless they say otherwise.
    // One that changes files, or that needs what waits to be sent, says which
    // files it is about: nothing asked of them later overtakes it. Null is allowed.
    void KeepOrder(FileSystem::Leaf* leaf) const noexcept;
    // The same for a change of nothing but the file, or an open of it: an fsync
    // may have it done before what is about others.
    void KeepFileOrder(FileSystem::Leaf& leaf) const;
    // An fsync of the file: only its own changes need to be done before. False if
    // it has to wait for the others too.
    bool HurryChanges(FileSystem::Leaf& leaf);
    // The same for one that changes names in `directory` with the application
    // waiting for the answer (`known`: they are in the LocalChange).
    void KeepNamesOrder(FileSystem::Leaf* directory, bool known) const noexcept;
    // And for one that makes `leaf` there; null if the application waits.
    void NoteCreates(FileSystem::Leaf* directory, FileSystem::Leaf* leaf) const noexcept;
    // One that only asks about a file overtakes what is not about it.
    void OvertakeOthers(FileSystem::Leaf* leaf) noexcept;
    // Whether the server has done everything up to `request`, so that this one
    // need not wait for it.
    [[nodiscard]] bool MayOvertakeSince(std::uint64_t request) const noexcept;
    void Overtake() noexcept { _overtakes = true; }

    void SetNext(std::unique_ptr<FuseNetworkJob> next) noexcept { _next = std::move(next); }

    void AddCacheJob(std::unique_ptr<CacheTreeJob> job) { _cacheJobs.push_back(std::move(job)); }

    [[nodiscard]] const std::vector<std::uint64_t>& GetNeededRequests() const noexcept { return _needed; }
    [[nodiscard]] FileSystem::FileTree* GetTree() const noexcept { return _tree; }

    [[nodiscard]] std::uint64_t GetRequestId() const noexcept { return _requestId; }
    [[nodiscard]] LocalChange& GetChange() noexcept { return _change; }
    // Set for what goes into the journal.
    [[nodiscard]] JournalContext& GetContext() noexcept { return _context; }
    // The message ends with the data in its packets: the log need not copy it.
    // It goes to the cache file too, and GetPlacer must be called after that; null
    // if nobody needs it.
    void SetLoggedData(ChangeJournal::Data data) noexcept
    {
        _data = std::move(data);
        _dataPlace = ChangeJournal::DataPlace::ToldLater;
    }
    [[nodiscard]] const Placer& GetPlacer() const noexcept { return _placer; }

private:
    FileSystem::FileTree* _tree = nullptr;
    RequestLog* _requests = nullptr;
    FileSystem::PendingRequests* _pendingRequests = nullptr;
    std::vector<std::uint64_t> _needed;
    std::unique_ptr<FuseNetworkJob> _next;
    std::vector<std::unique_ptr<CacheTreeJob>> _cacheJobs;
    std::uint64_t _requestId = 0;
    bool _overtakes = false;
    LocalChange _change;
    JournalContext _context;
    ChangeJournal::Data _data;
    ChangeJournal::DataPlace _dataPlace = ChangeJournal::DataPlace::Journal;
    Log _log;
    Placer _placer;
    Reader _reader;
};

} // namespace FastTransport::TaskQueue
