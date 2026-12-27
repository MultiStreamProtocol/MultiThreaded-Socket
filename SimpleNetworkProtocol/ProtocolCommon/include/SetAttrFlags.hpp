#pragma once

// What a RequestSetAttr changes. Part of the protocol and of the journal: the
// values must stay. They are those of FUSE_SET_ATTR_*, so the client sends what
// FUSE gave it (RequestSetAttrJob.cpp checks that), and the server needs no libfuse.
namespace FastTransport::TaskQueue::SetAttr {

inline constexpr int Mode = 0x001;
inline constexpr int Uid = 0x002;
inline constexpr int Gid = 0x004;
inline constexpr int Size = 0x008;
inline constexpr int Atime = 0x010;
inline constexpr int Mtime = 0x020;
inline constexpr int AtimeNow = 0x080;
inline constexpr int MtimeNow = 0x100;

} // namespace FastTransport::TaskQueue::SetAttr
