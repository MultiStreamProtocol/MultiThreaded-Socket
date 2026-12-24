#pragma once

#include <condition_variable>
#include <cstdint>
#include <deque>
#include <fuse3/fuse_lowlevel.h>
#include <mutex>
#include <span>
#include <stop_token>
#include <string>
#include <thread>
#include <vector>

namespace FastTransport::FileSystem {

// Delivers fuse_lowlevel_notify_* calls to the kernel from a dedicated thread.
//
// The notify calls are synchronous and take kernel locks: inval_entry takes
// the parent directory's inode lock, inval_inode locks the inode's page-cache
// pages. A FUSE operation that is waiting for our reply (readdirplus holds the
// directory lock, read holds page locks) can therefore block a notify call
// until that reply is sent. If the notify ran on a job queue that also has to
// process that reply, the two would wait for each other forever (libfuse's
// docs warn about exactly this). Queuing the notifications here keeps the job
// queues free to deliver replies; a notify that has to wait simply waits on
// this thread.
class FuseNotifier {
public:
    explicit FuseNotifier(fuse_session* session);
    FuseNotifier(const FuseNotifier&) = delete;
    FuseNotifier(FuseNotifier&&) = delete;
    FuseNotifier& operator=(const FuseNotifier&) = delete;
    FuseNotifier& operator=(FuseNotifier&&) = delete;
    ~FuseNotifier();

    // All are non-blocking: they enqueue the notification and return.
    void InvalidateEntry(fuse_ino_t parent, std::string name);
    void InvalidateInode(fuse_ino_t inode);
    // Attributes only: the kernel keeps the pages.
    void InvalidateAttributes(fuse_ino_t inode);
    // Every name the kernel cached, missing ones included: it looks them up
    // again. Needs Linux 6.16; before that they stay until their timeout.
    void InvalidateAllNames();
    // Asks the kernel to forget these inodes. It keeps those in use (open, a
    // working directory, a mount point): nobody notices, unlike with
    // InvalidateEntry. Needs Linux 6.18; before that they stay until the
    // kernel needs the memory.
    void Prune(std::vector<fuse_ino_t> inodes);

    // It was unmounted, or has to end. Any thread.
    [[nodiscard]] bool IsSessionOver() const { return fuse_session_exited(_session) != 0; }

    // Stops the worker thread. Notifications still queued are dropped.
    // Idempotent; also called by the destructor.
    void Stop();

private:
    enum class Kind : std::uint8_t {
        Entry,
        Inode,
        Attributes,
        AllNames,
        Prune,
    };

    struct Notification {
        Kind kind { Kind::Entry };
        fuse_ino_t inode { 0 };
        std::string name;
        std::vector<fuse_ino_t> inodes; // Prune
    } __attribute__((aligned(128)));

    [[nodiscard]] int SendPrune(std::span<const fuse_ino_t> inodes) const;
    void Enqueue(Notification&& notification);
    void Run(const std::stop_token& stop);

    fuse_session* _session;
    std::mutex _mutex;
    std::condition_variable_any _condition;
    bool _pruneSupported = true; // the worker thread only
    std::deque<Notification> _queue;
    std::jthread _thread;
};

} // namespace FastTransport::FileSystem
