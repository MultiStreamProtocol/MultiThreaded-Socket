#pragma once

#include <cstddef>
#include <cstdint>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <optional>
#include <stop_token>
#include <utility>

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

private:
    FileSystem::FileTree* _tree = nullptr;
    std::uint64_t _requestId = 0;
    LocalChange _change;
    Reader _reader;
};

} // namespace FastTransport::TaskQueue
