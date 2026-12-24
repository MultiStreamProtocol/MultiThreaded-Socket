#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <optional>
#include <stop_token>
#include <utility>

#include "ChangeJournal.hpp"
#include "FileHandle.hpp"
#include "IPacket.hpp"
#include "Job.hpp"
#include "LocalChange.hpp"
#include "MessageReader.hpp"
#include "MessageWriter.hpp"

namespace FastTransport::FileSystem {
class FileTree;
} // namespace FastTransport::FileSystem

namespace FastTransport::TaskQueue {

class FuseNetworkJob : public Job {
protected:
    using Message = Protocol::IPacket::List;
    using Writer = Protocol::MessageWriter;
    using Reader = Protocol::MessageReader;
    using FileHandle = FileSystem::FileHandle;

public:
    virtual Message ExecuteMain(std::stop_token stop, Writer& writer) = 0;
    // Free send packets the writer must hold for ExecuteMain: MessageWriter
    // cannot grow past the packets it was given.
    [[nodiscard]] virtual std::size_t GetWriterPacketsNeeded() const { return 1; }

    // The client's tree, set by the scheduler before ExecuteMain; null in tests
    // that run a job on its own.
    void AttachTree(FileSystem::FileTree& tree) noexcept { _tree = &tree; }

    // The ID of the message ExecuteMain writes (RequestLog).
    void SetRequestId(std::uint64_t requestId) noexcept { _requestId = requestId; }
    // What ExecuteMain did in the client's tree without waiting for the answer.
    [[nodiscard]] LocalChange TakeChange() { return std::exchange(_change, {}); }

    // Keeps the message ExecuteMain wrote until the server has answered it.
    using Log = std::function<void(Writer& writer)>;
    void SetLog(Log log) { _log = std::move(log); }
    // The message is complete. A job that tells the application of a change
    // before the server has it calls this first: from here on the change
    // outlives the process. The scheduler calls it for the others. Takes the change.
    void LogRequest(Writer& writer);
    [[nodiscard]] const JournalContext& GetLoggedContext() const noexcept { return _context; }

    void InitReader(Reader&& reader);
    Reader& GetReader();
    Message GetFreeReadPackets();
    void Accept(ITaskScheduler& scheduler, std::unique_ptr<Job>&& job) override;

protected:
    // The reply to `request` will tell whether the files changed since now
    // (FileTree::SentRequest).
    void NoteRequestSent(fuse_req_t request);
    void NoteSetAttrSent(fuse_req_t request, std::optional<std::uintmax_t> truncate, bool setsMtime);
    [[nodiscard]] FileSystem::FileTree* GetTree() const noexcept { return _tree; }

    [[nodiscard]] std::uint64_t GetRequestId() const noexcept { return _requestId; }
    [[nodiscard]] LocalChange& GetChange() noexcept { return _change; }
    // Set for what goes into the journal.
    [[nodiscard]] JournalContext& GetContext() noexcept { return _context; }

private:
    FileSystem::FileTree* _tree = nullptr;
    std::uint64_t _requestId = 0;
    LocalChange _change;
    JournalContext _context;
    Log _log;
    Reader _reader;
};

} // namespace FastTransport::TaskQueue
