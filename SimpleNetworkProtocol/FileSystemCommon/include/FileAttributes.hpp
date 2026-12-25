#pragma once

#include <ctime>
#include <sys/stat.h>
#include <sys/types.h>

namespace FastTransport::FileSystem {

// What the client knows of a file's attributes from the server's last reply
// (lookup, create, getattr, setattr). A regular file's size is the Leaf's.
struct FileAttributes {
    mode_t mode = 0;
    off_t size = 0;
    nlink_t nlink = 0;
    uid_t uid = 0;
    gid_t gid = 0;
    dev_t rdev = 0;
    timespec atime {};
    timespec mtime {};
    timespec ctime {};
} __attribute__((aligned(128)));

// File times set on the client and not sent to the server yet.
struct PendingTimes {
    // NOLINTBEGIN(misc-non-private-member-variables-in-classes)
    timespec atime {};
    timespec mtime {};
    bool hasAtime = false;
    bool hasMtime = false;
    // NOLINTEND(misc-non-private-member-variables-in-classes)

    [[nodiscard]] bool Empty() const noexcept { return !hasAtime && !hasMtime; }
} __attribute__((aligned(64)));

} // namespace FastTransport::FileSystem
