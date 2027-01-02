#pragma once

#include <cstdint>
#include <functional>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <stop_token>
#include <string>
#include <sys/stat.h>
#include <utility>

#include "ClientSession.hpp"
#include "FileHandle.hpp"
#include "IPacket.hpp"
#include "Job.hpp"
#include "Leaf.hpp"
#include "LocalChange.hpp"
#include "MessageReader.hpp"
#include "WaitingRequest.hpp"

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

    // Asked first, once. Otherwise ExecuteResponse runs at once on the thread that
    // received the message: before the messages that came earlier and need the main queue. It
    // must not touch what belongs to that queue, nor throw away a wrong answer.
    [[nodiscard]] virtual bool NeedsMainQueue() { return true; }

    // ExecuteResponse has thrown, on the same thread. Ends what waits for this answer in another
    // place than PendingRequests. Returns packets that are not needed any more.
    virtual Message OnFailed(ITaskScheduler& /*scheduler*/, FileTree& /*fileTree*/) { return {}; }

    // What the client did when it sent the request (FuseNetworkJob::TakeChange).
    void SetChange(LocalChange&& change) { _change = std::move(change); }

    void InitReader(Reader&& reader);
    Reader& GetReader();
    Message GetFreeReadPackets();
    void Accept(ITaskScheduler& scheduler, std::unique_ptr<Job>&& job) override;

protected:
    // For OnFailed: takes the answer again, as one that cannot be read (MessageReader::IsBad).
    Message ExecuteAsBad(ITaskScheduler& scheduler, FileTree& fileTree);

    // The application's request this message answers; the caller replies to it.
    // nullptr if none waits under this ID: then the job must do nothing, since
    // what else the message names may be gone too. So it is asked first.
    [[nodiscard]] static FileSystem::WaitingRequest TakeRequest(ITaskScheduler& scheduler, std::uint64_t requestId);

    Leaf& GetLeaf(std::uint64_t inode, FileTree& fileTree);
    FileHandle& GetFileHandle(fuse_file_info* fileInfo);
    std::uint64_t GetINode(const Leaf& leaf);
    // Reads the entry part of a ResponseLookup/ResponseCreate message (parent,
    // name, error, attributes), binds the name to a client Leaf and takes the
    // kernel lookup reference the reply hands out. Returns 0 with `entry`
    // filled in, or the error to reply with. `sent` is what was noted of the
    // request (ClientSession::TakeSentRequest).
    int ReadEntry(FileTree& fileTree, const FileSystem::ClientSession::SentRequest& sent, fuse_entry_param& entry);
    // ReadEntry returned ENOENT: the client keeps that too.
    void NoteMissing(FileTree& fileTree);
    // The answer to a create, mkdir or mknod: whether the client did not wait for
    // it (LocalChanges::Create). Then it is read, and the client's file takes
    // what the server says.
    bool TakeLocalAnswer(ITaskScheduler& scheduler, FileTree& fileTree, std::uint64_t requestId);
    // Sends `reply` for an entry ReadEntry filled in. If the client's cache of
    // the file is out of date, the reply goes out after it was put right.
    void ReplyEntry(ITaskScheduler& scheduler, FileSystem::WaitingRequest request, const fuse_entry_param& entry, std::move_only_function<int(fuse_req_t)> reply);

    // What a file's attributes from the server mean for its cached data.
    enum class DataChange : std::uint8_t {
        None,
        Resized,
        // Someone else changed the file.
        Foreign,
    };
    // `attr` must be newer than the client's last change of the file
    // (ClientMetadata::ChangedSince), with the server's mtime.
    static DataChange CheckData(Leaf& leaf, const struct stat& attr);
    // Brings the cached data in line with `size` and `change` (not None) and
    // then calls `reply`.
    static void UpdateData(ITaskScheduler& scheduler, Leaf& leaf, fuse_ino_t inode, std::uintmax_t size, DataChange change, FileSystem::WaitingRequest request, std::move_only_function<int(fuse_req_t)> reply);

    // What a listing says of a file: kept, unless the file changed after the listing was
    // asked for. `linkTarget` is empty if it is no link, or was not sent.
    static void TakeListed(ITaskScheduler& scheduler, Leaf& leaf, fuse_ino_t inode, const struct stat& attr, bool noXattrs, const std::string& linkTarget, const FileSystem::ClientSession::SentRequest& sent);

    // The state of a file in a notification (ResponseFuseNetworkJob::WriteStatus).
    struct Status {
        struct stat attr {};
        bool noXattrs = false;
        std::string linkTarget;
    } __attribute__((aligned(128)));
    void ReadStatus(Status& status);
    // Whether that is newer than all the client did to the file: only then it is kept.
    static bool IsStatusCurrent(FileTree& fileTree, const Leaf& leaf, const Status& status);
    // Keeps it. The caller brings the cached data in line.
    static void KeepStatus(Leaf& leaf, const Status& status);

    // The attributes part of an entry or of a ResponseGetAttr.
    void ReadAttributes(struct stat& attr);
    [[nodiscard]] const LocalChange& GetChange() const noexcept { return _change; }

private:
    Reader _reader;
    LocalChange _change;
    DataChange _entryChange = DataChange::None;
    std::uint64_t _missingIn = 0;
    std::string _missingName;
};

} // namespace FastTransport::TaskQueue
