# What is not implemented yet

Snapshot of 2026-12-23, branch `perf/writeback-cache`, made by reading the code;
the failures described were not reproduced. Remove an entry when it is done.

## Suggested order

1. **Stable IDs in the protocol.** Unblocks everything below. A file created
   locally also needs an ID before the server has seen it.
2. **Sessions.** The server listens, clients connect; keepalive, reconnect. A
   change may be sent again after a reconnect, so applying it twice must be safe.
3. **Queue of unsynced changes.** One ordered log on the client for writes and
   metadata, on disk, sent in the background. `UnsyncedChanges` is its start: in
   memory, writes only, no resending.
4. **Local answers, one operation at a time:** setattr, then create and mkdir,
   and rename. Writes are done.
5. **Remaining file semantics and scaling.**

Encryption, authentication and server-side locks depend on the intended use,
which the user has not decided: one machine on a trusted LAN can wait for them,
several clients or the internet cannot.

## Local first: cache and background sync

Works now: file data is cached in memory and evicted to disk; written bytes enter
the cache before the request is sent; file times are set locally and sent later
(`FlushTimesJob`); some lookups and attributes are answered locally; the unlink of a
file the client knows is answered at once and sent without waiting.

- A write is confirmed once it is in the connection's ordered stream
  (`RequestWriteJob`, `UnsyncedChanges`), so whatever the client asks later reaches
  the server after it. This relies on the server running requests in order on its
  main queue. Past `--max-unsynced` (32 MB) of confirmed bytes the writer waits.
- `fsync` waits until the file is on the server's disk. A confirmed write that
  fails later is reported once by `fsync` or `close` of every handle open at the
  time (`Leaf::TakeWriteError`); `close` does not wait, so an error that comes after
  it is only logged. `fsync` of a directory does nothing.
- A create, mkdir, rmdir, rename and truncate, a `stat` after a write, and an
  unlink in the root of the mount wait for the server, and so for the writes sent
  before them.
- Confirmed writes exist only in the client's memory until the server has them: a
  crash of the client or a lost connection loses them. The client process ends
  after the unmount only when they arrived, or after 30 s without an answer, with
  exit code 1.
- The cache does not survive a client restart: cache files are named by a number
  valid in one process and deleted with their `Leaf`.
- File data has a lifetime and a size limit on disk, both client options
  (`ClientSettings`: `--cache-lifetime`, `--cache-size`). `DropUnusedCacheJob` drops
  files not used for the lifetime, `WriteFileCacheJob` frees the blocks of the least
  recently used file past the limit. "Least recently used" is per shard and per
  file, not per block. Reads the kernel answers from its page cache do not count
  as a use: such a file leaves the client's cache, and the kernel keeps its pages.
  Blocks with unsynced writes are dropped freely: the bytes are in the stream, and a
  block fetched again is read after them.
- The limit of the data in memory, `FileTree::MaxCachePackets` (about 13 MB), is
  still a constant.
- Attributes and the full list of names (`Leaf::_attributes`, `_childrenKnown`) are
  trusted until a notification, for at most `FileTree::GetMetadataLifetime`
  (`--cache-lifetime`). The kernel adds its own timeout, `GetKernelTimeout`.
- Metadata leaves the client's tree after the same lifetime (`DropUnusedMetadataJob`,
  `FileTree::DropUnusedLeaves`). The client holds its lookups on the server until
  then, also when the kernel forgets sooner, so the data stays cached and the
  directory watched. Entries the kernel holds are let go with `FUSE_NOTIFY_PRUNE`
  (Linux 6.18); on an older kernel they stay until it needs memory. A directory
  stays as long as something in it.
- The server drops a `Leaf` nothing refers to (`FileTree::ReleaseReferences`), but
  not while its directory is listed: an offset in a listing is a number of Leaves.
  Entries a notification created stay until the directory is closed or forgotten.
  A client that disappears never forgets.
- The server watches only the directories the client uses, from the first reply
  the client keeps (`FileTree::WatchDirectory`) until the client forgets them. Past
  `fs.inotify.max_user_watches` a failed watch is only logged: changes there are
  seen after `GetMetadataLifetime`. A new request handler whose reply the client
  caches must call `WatchDirectory` before it reads the disk.
- `ResponseReadDirPlusJob` reads the whole directory again (`Leaf::Rescan`) for
  every page of a listing, and creates a `Leaf` for every file and subdirectory in
  it: quadratic in the directory size.
- The kernel may keep names and attributes for the lifetime, at most 1000 s
  (`FileTree::GetKernelTimeout`), on top of the client's own.
- No detection of a conflict between a local change and one on the server.
- The kernel's writeback cache is off, on purpose: with it the kernel ignores the
  size the server reports, so a file resized there is read cut at its old size. It
  was also slower. Delaying writes is the client's job. Without it the kernel does
  not send the times that `RequestSetAttrJob::SetTimesLocally` answers, so that
  path and `FlushTimesJob` are idle until local answers use them.

Decided by the user (2026-12-23): the cache holds only files used in the last N
minutes, not the whole export. Metadata follows the same rule: only what the
client requested, for the same N minutes. The cache also has a size limit.
Defaults to start with: N = 30 minutes, 10 GB. Both are settings of the client; the
server has none of its own and follows the client's forgets. Implemented.
Writes are confirmed before the server has them; `fsync` waits for the server.

Not decided by the user:
- Which side wins a conflict.
- Whether the mount must work while the server is unreachable.

## Protocol and security

- The inode on the wire is a server `Leaf*`, dereferenced unchecked
  (`ResponseFuseNetworkJob::GetLeaf`). Requests carry the client's `fuse_req_t`.
- No protocol version, no authentication, no encryption.
- Names from the client are joined to the path unchecked; `/etc/x` or `..` leaves
  the export. `openat2` with `RESOLVE_BENEATH` would also cover symlinks.
- `MessageReader` checks its bounds with `assert` only, and resizes strings and
  vectors to a size the peer sent.

## Sessions

- The server connects to one client given on its command line (`main_server.cpp`).
- No keepalive: `DataState` closes after 300 s without a received packet, which
  an idle mount reaches.
- Nothing above the transport handles a closed connection: `MessageTypeReadJob`
  loops without waiting, and FUSE requests get no reply. No reconnect.

## Transport

- Congestion control is off in effect: `SpeedController` always uses
  `StableState`, a constant rate of about 2 million packets/s. The other states
  exist but nothing selects them.
- `FastTransportContext::OnReceive` throws on a packet without the magic number,
  and its thread does not catch it: one stray datagram ends the process.
- One ordered stream per connection: a lost data packet delays metadata too.
- `ConnectionAddr` comparison throws for IPv6.

## File semantics

- An open with `O_TRUNC` takes two requests, the open and a setattr: `FuseInit` turns
  `FUSE_CAP_ATOMIC_O_TRUNC` off, because the open does not truncate.
- No symlink, readlink, link, xattr or statfs. `copy_file_range` returns ENOSYS,
  so copies go through the client.
- The server acts as its own user; the caller's uid and gid are used only for
  new files.
- Locks work only inside one client.
- The root's attributes are made up: zero times, fixed mode.

## Cache consistency

- A lost notification is caught by the file's mtime (`Leaf::NoteServerMtime`) when
  the client next asks for attributes, at most `GetMetadataLifetime` plus the
  kernel's timeout later. After `IN_Q_OVERFLOW` the server sends `NotifyInvalAll` and
  the client asks at once. Someone else's change just before an own write is still
  hidden: the write's reply brings a newer mtime.

## Scaling

- Metadata and `pwrite` share the server's one main queue; only reads and `fsync` go to the
  disk queues.
- 80,000 packets for one connection on each side, about 130 MB of RSS (it was
  520,000 and 870 MB). 70,000 of them are the application's (`PacketPools`): each
  further connection needs its own, created at start, so the number of clients must
  be known then, or they have to share. Nothing decides that yet.
- The receiver announces its window in the sequence number of a `Sack`, and the
  sender keeps to it (`SendQueue::GetAllowedPackets`). A slow application on one side
  so stops the sender instead of using up the packets for acknowledgements.
- `--max-unsynced` above 32 MB adds to the client's packets, up to 200,000.
- No benchmark against NFS.
