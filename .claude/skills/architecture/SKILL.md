---
name: architecture
description: Guards the architecture and performance of this remote filesystem (the NFS replacement). Use before designing or implementing a change to the wire protocol, message types, jobs or schedulers, the client cache, the server's file tree, inotify handling, or the transport (Connection, queues, SpeedController); when reviewing such a change; and when the user asks what is missing, what to do next, whether a design scales, or why something is slow. Not for build, test-only, formatting or documentation changes.
---

# Architecture and performance

## Goal

Replace the NFS server and client: give a computer transparent access to files
on another computer. The client is a FUSE daemon, the server exports a
directory, and a custom reliable UDP transport connects them.

The way to get there is **local first**: the client keeps the files used in the
last N minutes, answers from that cache, and syncs its changes to the server
gradually in the background. It is a working set, not a copy of the export: a
file is fetched when it is first used and dropped when it has not been used for N
minutes. The same holds for metadata: only what the client asked for, for the same
N minutes. The export usually holds far more files than the client needs. The target for an operation on cached files is zero waits for
the server, for writes, creates, renames and unlinks as well as for reads. Today
writes, and changes of names and attributes, do not wait, unless the client cannot
tell the result (see `docs/status.md`).

Two qualities decide between designs:

1. **Extensibility.** The project is far from complete. A change should leave
   the missing parts (see [docs/status.md](../../../docs/status.md)) as easy to add as before, or
   easier.
2. **Performance.** The time of a file operation is mostly waiting for the
   server, so a saved round trip usually beats a saved copy or allocation.

The user accepts eventual consistency with the server. That covers stale data and
a server that lags behind, not lost or corrupted data: a change the client has
confirmed and not synced yet exists only on the client, so the client is
responsible for it. The client always sees its own changes, and a stale entry
must have some way to become fresh again.

## How to use this

Read `docs/status.md` first: it lists what is not implemented, and why each gap
matters. It is a snapshot, so check the code before relying on an entry.

- **Designing or implementing:** go through the questions below that the change
  touches, before writing code. If the change conflicts with one, tell the user
  what it costs and what you recommend. Then follow their decision.
- **Reviewing:** read the diff and the code around it, and report the problems
  the change adds. Mention a known gap only if the change makes it worse or
  harder to close.
- **Asked what to do next:** use the order in `docs/status.md`. Say what each step
  unblocks.

A missing feature is not a reason to widen the current task. Name it, and keep
the change to what was asked.

When a change closes a gap or opens one, update `docs/status.md` in the same change.

## Extensibility questions

**Wire protocol**
- Does the message carry a process address (`Leaf*`, a handle pointer), also as a number, such
  as the client's FUSE inode? Pointers do not compile, numbers do. Use IDs that are never reused
  and are looked up in a registry, as `RemoteFileId` in `RemoteFileHandleRegistry` or the fetch
  ID in `CacheIndex` is. What only the sender needs stays with it (`ClientSession::SentRequest`).
- Does it send a libc or libfuse struct as raw bytes? Its layout then becomes
  the protocol. Send the fields that are needed, with fixed-width types.
- Does the receiver validate sizes, IDs and names before using them? A peer's
  mistake should fail one request, not the process. A name is one path
  component: no `/`, not `..`.
- If the request is sent twice after a reconnect, is the result still right?
  `create`, `unlink` and `rename` need care here.

**Local cache and sync**
- Does the operation have to wait for the server? If so, what is missing to
  answer it locally: the data, the attributes, the full list of names, an ID for
  a new file? Prefer adding that over adding another synchronous request.
- Does it move towards one general queue of unsynced changes, or add another
  special case beside `FlushTimesJob`?
- What does it cost per file in the export, as opposed to per file in use? Both
  sides should hold state only for the latter, and work such as a scan or a watch
  per directory counts too. Consider an export of millions of files.
- Is a cache limit or lifetime a client setting with a default, not a constant?
  The server should not need a matching setting.
- How does it learn that a file is in use? Accesses the kernel answers from its
  own cache never reach the client.
- Is the unsynced change safe? Unsynced data must not be evicted, whatever its
  age, or overwritten by an invalidation or a fetched block. Say what survives a client crash.
- In which order do changes reach the server? A create goes before the writes to
  the file, and data goes before a rename that puts it over another file.
- What happens if the server refuses the change later (`ENOSPC`, `EACCES`), after
  the application was told it succeeded? What if the file also changed on the
  server?
- What bounds the unsynced data, and what slows the writer down at that bound?

**Clients and sessions**
- Would it work with two clients? State that belongs to a client (handles,
  lookup counts, own changes, cache notifications) should live in an object per
  session. Avoid new globals and statics such as `RemoteFileSystem::scheduler`.
- What happens to waiting requests when the connection closes? Each FUSE request
  needs exactly one reply, an error included.

**Modules**
- Dependencies point from `ProtocolClient`/`ProtocolServer` to the common
  modules and the transport. The transport knows nothing about files. The server
  does not link libfuse.
- Filesystem code uses the transport through `IConnection`, so that another
  transport (TCP+TLS, QUIC) can take its place. Do not reach past it.
- A new operation should need a message type, a request job, a response job and
  a dispatch case. If it needs a special case in the scheduler, look for the
  general form first.

**Threads**
- Which queue owns the state? `Leaf` structure, lookup counts and attributes
  belong to the main queue; cached file data belongs to the inode's
  `cacheTreeQueue` shard. Move work to the owner instead of adding a lock.
- Moving work off the main queue loses its ordering. State which order the
  operation needs (usually per file) and what keeps it.

## Performance questions

- **Round trips:** how many does the operation wait for? Can the cache answer,
  can requests be combined, can the change be sent later? Consider a directory
  of 10,000 files and an RTT of 50 ms, not only loopback.
- **Main queue:** it is one thread on each side. A blocking disk call or a wait
  for packets there delays every request.
- **Flow of packets:** does each packet return to the pool it came from on every
  path, errors included? A leak stalls the connection later, far from its cause.
  Can a job wait for packets that only a job queued behind it can return?
- **Transport:** keep the rest of the send quota after a send. Resetting it once
  cost up to 25 ms per request; `FastTransportProtocolTest.PingPongLatency`
  guards this. Judge changes to loss or speed control on a link with delay and
  loss, since loopback has neither.
- **Memory:** what does it cost per connection, per open file and per cached
  file? Packets are created only at start and destroyed at the end (the user's
  rule, for client and server): `PacketPools` for an application,
  `FastTransportContext` for the transport. `PacketPoolTest` guards the rule, the
  total and the receive window.
- **Hot path:** look for a copy, an allocation, a lock or a `stat` per packet or
  per directory entry.

## Measuring

Support a claim that something is faster or slower with a measurement, or call
it an expectation.

- Measure RelWithDebInfo without sanitizers. Debug with TSan is about 20 times
  slower per request and moves the bottleneck.
- Compare the same workload before and after, several runs each. Report both
  numbers, the build type and the network conditions.
- `/bench` measures large reads and writes, small files, random reads and the
  traffic to the memory; `docs/performance.md` has the results so far and what
  did not help, so read it before proposing a speed-up. Also
  `/test FastTransportProtocolTest.PingPongLatency` for request latency.
  xfstests checks correctness, its times are coarse.
- Measure both versions in one run, in turn. The same commit differs by 10 %
  and more from one day to another.
- Say where the files are. tmpfs hides the disk, and a disk image with holes
  or a loop device behaves unlike a disk.
- Profile a surprising result before believing it, the kernel's part too: tmpfs
  with huge pages once took 2 MB for each file of 4 KB, and turned a gain of 30 %
  into a loss of 15 %.
- To find the limit, leave stages out one after another (a server that does not
  read the file, a client that answers at once). A busy thread in a profile shows
  where time goes, not what a change would gain.
- Check that the fast path is taken: btrfs accepts an `O_DIRECT` write and may
  quietly use the page cache.
- For delay and loss use `/bench link`, or `tc netem` inside a container or network
  namespace, not on the host's interfaces.
- NFS on the same machines and the same link is the reference for the goal.
  `mount-nfs.sh` mounts one. The first comparison is in
  `docs/performance.md`.

If the result is slower or within noise, say so, and do not keep the added
complexity for its own sake. The writeback cache experiment is the example: 225 s
against 183 s without it on `basic.list`.

## Reporting

Start with the verdict: whether the design holds, and what to change if not.
Then list the problems by consequence, each with `file:line`, what goes wrong and
in which situation, and the fix you suggest. Separate what you measured or ran
from what you concluded by reading. If there are no problems, say that briefly.
