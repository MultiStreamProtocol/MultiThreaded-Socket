#pragma once

#include <array>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <filesystem>
#include <fuse3/fuse_lowlevel.h>
#include <memory>
#include <mutex>
#include <stop_token>
#include <sys/types.h>
#include <thread>
#include <unordered_map>

#include "FileHandle.hpp"
#include "RemoteFileHandle.hpp"

namespace FastTransport::FileSystem {

class Leaf;

// Has the kernel read parts of a file into its page cache before the application asks for
// them. The pages of a read are made by the thread that asks: with one thread that reads in
// order, this takes longer than all the client does. Here it is done on a few threads, which
// open the file in the client's own mount and call readahead().
//
// Not with fuse_lowlevel_notify_store: it overwrites what an application writes at the same
// time, before the client knows of the write. And it waits for pages that are being read: a
// client killed then never ends, as the one that waits is the one that has to answer.
//
// The calls wait for the client's own answers, so no queue of jobs may make them.
class KernelReadAhead {
public:
    // Several files, or several parts of one: a reader of what the client has in memory
    // is faster than one of them.
    static constexpr std::size_t ThreadCount = 4;

    struct Part {
        // Keeps the inode's number from being used again.
        std::shared_ptr<Leaf> leaf;
        fuse_ino_t inode = 0;
        // Where the file is under the mount point. It may be another one by now: nothing is read then.
        std::filesystem::path path;
        // The application's: the server does not hear of the open here.
        RemoteFileId remoteFile = RemoteFileId::Invalid;
        off_t begin = 0;
        off_t end = 0;
    } __attribute__((aligned(128)));

    explicit KernelReadAhead(std::filesystem::path mountPoint);
    KernelReadAhead(const KernelReadAhead&) = delete;
    KernelReadAhead(KernelReadAhead&&) = delete;
    KernelReadAhead& operator=(const KernelReadAhead&) = delete;
    KernelReadAhead& operator=(KernelReadAhead&&) = delete;
    // Its threads may wait in the kernel until the session is unmounted.
    ~KernelReadAhead();

    // Any thread.
    void Read(Part&& part);
    // Any thread: replies if one of the threads here opens or closes the file, and
    // returns whether it did.
    bool ReplyToOpen(fuse_req_t request, fuse_ino_t inode, const fuse_file_info& fileInfo);
    bool ReplyToRelease(fuse_req_t request, const FileHandle* handle);

    // What was not begun is dropped.
    void RequestStop() noexcept;

private:
    // What one of the threads opens now.
    struct Opening {
        fuse_ino_t inode = 0;
        RemoteFileId remoteFile = RemoteFileId::Invalid;
        bool opened = false;
    } __attribute__((aligned(32)));

    void Run(const std::stop_token& stop);
    void ReadPart(const Part& part);
    // -1 if it is not the file any more, or the client may not read it.
    [[nodiscard]] int Open(const Part& part);

    std::filesystem::path _mountPoint;
    std::mutex _mutex;
    std::condition_variable_any _condition;
    std::deque<Part> _parts;
    std::unordered_map<pid_t, Opening> _openings;
    // Until the kernel releases them: reads through them may still come.
    std::unordered_map<const FileHandle*, std::unique_ptr<FileHandle>> _handles;
    std::array<std::jthread, ThreadCount> _threads;
};

} // namespace FastTransport::FileSystem
