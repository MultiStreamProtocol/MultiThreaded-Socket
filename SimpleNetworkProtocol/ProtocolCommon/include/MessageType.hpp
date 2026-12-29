#pragma once

#include <cstddef>
#include <cstdint>

enum class MessageType {
    None = 0,
    RequestTree = 1,
    ResponseTree = 2,
    RequestGetAttr = 9,
    ResponseGetAttr = 10,
    RequestLookup = 11,
    ResponseLookup = 12,
    RequestOpenDir = 13,
    ResponseOpenDir = 14,
    RequestOpen = 15,
    ResponseOpen = 16,
    RequestRelease = 17,
    ResponseRelease = 18,
    RequestForgetMulti = 19,
    ResponseForgetMulti = 20,
    RequestReleaseDir = 21,
    ResponseReleaseDir = 22,
    RequestRead = 23,
    ResponseRead = 24,
    RequestReadDir = 25,
    ResponseReadDir = 26,
    RequestReadDirPlus = 27,
    ResponseReadDirPlus = 28,
    NotifyInvalInode = 29,
    NotifyInvalEntry = 30,
    // mkdir, mknod and symlink.
    RequestMknod = 31,
    RequestCreate = 32,
    ResponseCreate = 33,
    // unlink and rmdir.
    RequestUnlink = 34,
    ResponseUnlink = 35,
    // The reply is a ResponseGetAttr message.
    RequestSetAttr = 36,
    RequestWrite = 37,
    ResponseWrite = 38,
    // rename(2), with renameat2 flags.
    RequestRename = 39,
    ResponseRename = 40,
    // The same entry as ResponseLookup, but ENOENT stays an error.
    ResponseMknod = 41,
    // File times set on the client (see FlushTimesJob). No reply.
    RequestSetTimes = 42,
    // The server lost change notifications: the client must check everything
    // it cached (NotifyInvalAllJob). No content.
    NotifyInvalAll = 43,
    // fsync(2): the reply comes when the file is on the server's disk.
    RequestFsync = 44,
    ResponseFsync = 45,
    // The answer to RequestHello: the boot ID of the server's system, the last
    // request done and the last begun (RequestProgress), the user and group of
    // the server, the mode and the links of the root.
    NotifySession = 46,
    // To a server that was started anew, before the requests it has not
    // answered: the files the client knows, and those it holds open. No reply.
    RequestReclaimLeaves = 47,
    RequestReclaimFiles = 48,
    // The content of an unanswered RequestRename, before RequestReclaimFiles.
    RequestReclaimRename = 49,
    // The client begins a session: the ID its requests are counted under.
    RequestHello = 50,
    // getxattr(2), or listxattr(2) without a name.
    RequestGetXattr = 51,
    ResponseGetXattr = 52,
    // setxattr(2) and removexattr(2).
    RequestSetXattr = 53,
    ResponseSetXattr = 54,
    RequestReadlink = 55,
    ResponseReadlink = 56,
    // link; answered with ResponseMknod.
    RequestLink = 57,
    // copy_file_range(2), done by the server.
    RequestCopyRange = 58,
    ResponseCopyRange = 59,
    // Everything in a directory the client begins to use (RequestDirectoryJob).
    RequestDirectory = 60,
    ResponseDirectory = 61,
};

// So many requests may be done ahead of their order at a time: those an fsync
// needs (MessageWriter::HurriedBit). The server notes each of them.
inline constexpr std::size_t MaxHurriedRequests = 1024;

// In place of the request ID that a message carries for its answer: no
// application waits for the answer. Request IDs start at 1.
inline constexpr std::uint64_t NoWaitingRequest = 0;
