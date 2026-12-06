#pragma once

#include <cstdint>
#include <memory>
#include <stop_token>

#include "FileHandle.hpp"
#include "IPacket.hpp"
#include "Job.hpp"
#include "Leaf.hpp"
#include "MessageReader.hpp"

struct fuse_file_info;
struct fuse_entry_param;

namespace FastTransport::FileSystem {
class FileTree;
} // namespace FastTransport::FileSystem

namespace FastTransport::TaskQueue {

class ITaskScheduler;

class ResponseInFuseNetworkJob : public Job {
protected:
    using Message = Protocol::IPacket::List;
    using Reader = Protocol::MessageReader;
    using FileTree = FileSystem::FileTree;
    using Leaf = FileSystem::Leaf;
    using FileHandle = FileSystem::FileHandle;

public:
    virtual Message ExecuteResponse(ITaskScheduler& scheduler, std::stop_token stop, FileTree& fileTree) = 0;

    void InitReader(Reader&& reader);
    Reader& GetReader();
    Message GetFreeReadPackets();
    void Accept(ITaskScheduler& scheduler, std::unique_ptr<Job>&& job) override;

protected:
    Leaf& GetLeaf(std::uint64_t inode, FileTree& fileTree);
    FileHandle& GetFileHandle(fuse_file_info* fileInfo);
    std::uint64_t GetINode(const Leaf& leaf);
    // Reads the entry part of a ResponseLookup/ResponseCreate message (parent,
    // name, error, attributes), binds the name to a client Leaf and takes the
    // kernel lookup reference the reply hands out. Returns 0 with `entry`
    // filled in, or the error to reply with.
    int ReadEntry(FileTree& fileTree, fuse_entry_param& entry);

private:
    Reader _reader;
};

} // namespace FastTransport::TaskQueue
