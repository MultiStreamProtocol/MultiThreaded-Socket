#pragma once

#include <cstdint>
#include <functional>
#include <fuse3/fuse_lowlevel.h>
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
    int ReadEntry(FileTree& fileTree, fuse_req_t request, fuse_entry_param& entry);
    // Sends `reply` for an entry ReadEntry filled in. If the client's cache of
    // the file is out of date, the reply goes out after it was put right.
    void ReplyEntry(ITaskScheduler& scheduler, fuse_req_t request, const fuse_entry_param& entry, std::function<int(fuse_req_t)> reply);

    // What a file's attributes from the server mean for its cached data.
    enum class DataChange : std::uint8_t {
        None,
        Resized,
        // Someone else changed the file.
        Foreign,
    };
    // `attr` must be newer than the client's last change of the file
    // (Leaf::ChangedSince), with the server's mtime.
    static DataChange CheckData(Leaf& leaf, const struct stat& attr);
    // Brings the cached data in line with `size` and `change` (not None) and
    // then calls `reply`.
    static void UpdateData(ITaskScheduler& scheduler, Leaf& leaf, fuse_ino_t inode, std::uintmax_t size, DataChange change, fuse_req_t request, std::function<int(fuse_req_t)> reply);

private:
    Reader _reader;
    DataChange _entryChange = DataChange::None;
};

} // namespace FastTransport::TaskQueue
