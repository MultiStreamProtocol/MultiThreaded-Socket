#pragma once

#include <cstddef>
#include <memory>
#include <stop_token>

#include "FileHandle.hpp"
#include "IPacket.hpp"
#include "Job.hpp"
#include "MessageReader.hpp"
#include "MessageWriter.hpp"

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

    void InitReader(Reader&& reader);
    Reader& GetReader();
    Message GetFreeReadPackets();
    void Accept(ITaskScheduler& scheduler, std::unique_ptr<Job>&& job) override;

private:
    Reader _reader;
};

} // namespace FastTransport::TaskQueue
