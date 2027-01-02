# What is not implemented yet

Begun on 2026-12-24 by reading the code, and updated with each change since. Unless an entry says what was
measured or seen, the failure it describes was not reproduced. Remove an entry when it is done.

## Suggested order

1. **Sessions for several clients.** The server listens, clients connect.
   Keepalive, a restart of either side and repeated requests work for one client.
2. **CPU per byte.** The comparison with NFS ([performance.md](performance.md)) shows it as the
   largest gap: with packets of 8 KB the client takes 3.2 to 4.6 times as much for reads and twice
   as much for writes, which limits it on small machines. Fewer acknowledgements have since saved 13 % for
   reads and 27 % for writes, not compared with NFS again. What is left of a read is mostly copies, and
   the threads a block passes through: they sleep about 55 times for each MB.
3. **A forged `Sack`.** Together with loss it stops a connection for ever, also with a key (see "Protocol and security").
   That matters as soon as others can send packets to the two programs.
4. **A real network with delay and loss.** All measurements of that are `netem` on one computer, and the main purpose
   of the project is such networks.
5. **Remaining file semantics and scaling.**

Encryption, authentication and server-side locks depend on the intended use,
which the user has not decided: one machine on a trusted LAN can wait for them,
several clients or the internet cannot.

## Local first: cache and background sync

Works now: file data is cached in memory and evicted to disk; written bytes enter
the cache before the request is sent; file times are set locally and sent later
(`FlushTimesJob`); create, mkdir, rename, unlink, rmdir, setattr and truncate are
done in the client's tree, answered at once and sent without waiting
(`LocalChanges`).

- A write is confirmed once it is in the connection's ordered stream
  (`RequestWriteJob`, `UnsyncedChanges`), so whatever the client asks later reaches
  the server after it. The server runs these requests in order (`RequestLane`): writes
  on threads of their own, those to different files at the same time, the others on the
  main queue once the writes before them are done.
- A request that changes nothing goes ahead of what waits to be sent, if the server
  has done every earlier request about the same file (`RequestOrder`,
  `FuseNetworkJob::OvertakeOthers`, `IConnection::SendUrgent`), nor does it wait for
  the server's disk (`MessageReader::Overtakes`). It still waits for the
  message being sent, up to 1 MB: 80 ms at 100 Mbit/s for each round trip. Writes
  split into smaller messages would shorten that. Changes keep the common order,
  save for those an `fsync` needs.
- Past `--max-unsynced` (256 MB) of confirmed bytes the writer waits.
- `fsync` waits until the file is on the server's disk. A confirmed write that
  fails later is reported once by `fsync` or `close` of every handle open at the
  time (`ClientMetadata::TakeWriteError`); `close` does not wait, so an error that comes after
  it is only logged.
- `fsync` also syncs the directory the file is in, so a new file survives a power
  loss; `fsyncdir` works too. A server silent for `--server-timeout` (30 s) makes
  waiting `fsync` calls fail with EIO (`PendingSyncs`,
  `ClientTaskScheduler::FailSyncsIfServerIsGone`). Other calls wait on.
- An open of a file the client knows does not wait (`RequestOpenJob`,
  `Leaf::CanOpenLocally`): the client chooses the `RemoteFileId`. If the server
  refuses, `fsync` gets the reason and `read` gets `EIO` (the kernel's choice), and
  later opens of the file wait. The IDs are unique within one connection only: a
  second client needs a registry per session.
- An open keeps the kernel's pages (`keep_cache`) unless someone else changed the
  file (`ClientMetadata::NoteForeignChange`). After an own write the kernel still drops them,
  because the new mtime reaches it with the next getattr (`AUTO_INVAL_DATA`).
- Reading ahead starts at 4 MB and grows to 24 MB with the blocks that arrive while the reader waits (at most 8 times what it has read), and to 256 MB if the way to the server holds that much
  (`ReadAhead::NoteReaderWaits`). `ClientSettings::GetMaxFetches` limits it for all files together,
  so that the packets in the pools suffice: 256 MB by default, less with a small
  `--network-memory` or `--cache-memory`, up to 512 MB with more of both (640 MB and 1 GB). A file needs that much
  with a round trip of 100 ms and loss at 10 Gbit/s, but nothing tells the user so. The client does not know the server's `--network-memory`.
- A small read out of order fetches only 32 KB (`BlockCache::GetNeeded`), but the
  limit of the cache on disk counts a whole block for them (`CacheIndex::NoteBlockOnDisk`):
  with random reads all over a huge file it holds about 4 times less than it may.
- A change of names or attributes waits for the server only if the client cannot tell
  the result (`LocalChanges`): the name is not known to be free
  (`ClientDirectory::IsKnownMissing`), the directory to remove is not known to be empty, the
  parent is set-group-ID, a set-user-ID bit is involved, the server's user does not own
  the file, a special file, `RENAME_EXCHANGE`, or a directory that is replaced. The
  same holds past `UnsyncedChanges::MaxOthers` (4096) unanswered changes and with
  `--max-unsynced 0`. The first change in a directory so often costs one lookup;
  it brings the whole directory, or 1000 entries of a large one (`ResponseDirectoryJob`): there each new name costs one until
  all are known. With more than 20000 entries that is never so.
- If the server refuses such a change, the client puts its tree right and reports the
  error once from `fsync` or `close` of the file and `fsync` of the directory. An
  application that calls neither does not hear of it: only the log tells.
- The client's clock gives the times of new and written files, on the server too if
  the server owns them. `ctime` cannot be set: it changes to the server's later.
- Data just written is read without the server. It goes to the cache file, after the
  rest of its block if that is in memory, and `BlockCache::_written` tells which bytes of the block
  are good there (`BlockCache::IsOnDisk`). A later fetch asks only for what is from the
  first gap to the last (`BlockCache::GetMissing`) and fills the gaps
  (`BlockCache::MergeBlock`). A block that is short because the file has grown since is
  still fetched whole: the client cannot tell whether its start changed too. Past `BlockCache::MaxWrittenRanges` (64) pieces a block is
  dropped and fetched again. Each such write costs a `pwrite` on the client.
- `fsync` of a file takes along only the changes of that file that wait
  (`FuseNetworkJob::HurryChanges`, `IConnection::SendHurrying`), and the server does
  them ahead of its order (`RequestLane::Take`). They are writes, setattr, opens and
  the create. What comes after them still waits for them, and the server notes each of
  them for the recovery (`RequestProgress::BeginEarly`). An answer to one tells the
  client nothing of the requests before it.
- `fsync` still waits for all changes before it if one of these holds:
  - a rename, an unlink or `FlushTimesJob` concerns the file, or a directory got
    another mode or owner, and the server has not done that;
  - the file is new, and its directory is too, or its name was just used by another;
  - the file has several names, or the client does not know how many;
  - more than `MaxHurriedRequests` (1024) changes or `RequestLog::MaxHurriedBytes`
    (16 MB) wait for it: the server holds them until the `fsync` comes.
- `fsync` of a directory waits for all changes up to the last one in it. Neither is a
  barrier for other files.
- Confirmed changes the server has not answered are in the journal, mapped files in
  `<cache>/journal` (`ChangeJournal`): they survive a crash of the client, but not of its
  operating system (nothing is synced to the disk per change; `fsync` is for that).
  The next client sends them under the old client's ID before its own requests
  (`JournalReplay`). A thread of the journal writes it, so a slow disk does not hold up
  the main queue; nor does the application wait for it, so a crash of the client may undo
  the last changes, but never an earlier one and not a later one. A job must call `LogRequest`
  before it answers the application, and set
  `GetContext()` to what a server that knows nothing of the client must be told first.
  If the journal cannot be written (disk full), changes wait for the server.
  The data of a write is not in the journal but in the cache file, once
  (`ChangeJournal::Place`; the rules are in `docs/architecture.md`, "Unconfirmed data in
  the cache file").
- A journal file with another `Magic` (`JournalFormat.hpp`), e.g. of an earlier version,
  is deleted and logged, not converted: its changes are lost. Raise `Magic` whenever the
  content of a journaled message changes.
- What the journal does not cover:
  - Writes to an open file whose name is gone, also if it has another hard link.
  - File times set locally in the last second (`FlushTimesJob`).
  - An error of a replayed change: the application is gone, so it is only logged.
  - Changes for another server or exported directory, or if the server has forgotten the
    client (`RequestProgress` remembers the last 16): repeating them could destroy
    files, so they stay in the journal and the log tells. Nothing removes or sends
    them later but a start with the right server, and only if that server still
    remembers the client. The directory is known by its absolute path. A server that was
    started with a relative `<share_dir>` before paths were made absolute gets a new share
    ID, so unmount its clients before that update.
- One client per cache directory: a second one does not start.
- The client process ends after the unmount only when all changes arrived, or after 30 s
  without an answer, with exit code 1. The journal is synced to the disk then.
- The cache does not survive a client restart: cache files are deleted with their `Leaf`.
  Only those with data of unanswered writes are kept, until the next client has sent it.
- File data has a lifetime and a size limit on disk, both client options
  (`ClientSettings`: `--cache-lifetime`, `--cache-size`, `--cache-memory`). `DropUnusedCacheJob` drops
  files not used for the lifetime, `EvictCacheJob` frees the blocks of the least
  recently used file past the limit, on the thread of the shard that has it. "Least
  recently used" is per file, not per block. Reads the kernel answers from its page cache do not count
  as a use: such a file leaves the client's cache, and the kernel keeps its pages.
  Blocks with unsynced writes are dropped freely: the bytes are in the stream, and a
  block fetched again is read after them.
- The limit of the data in memory is `--cache-memory` (512 MB by default). Reading a file again
  with `O_DIRECT` is about 20 % slower from there than from the kernel's page cache of the cache file. The packets for
  it keep their memory as long as the data is cached (`--cache-lifetime`).
  A file that does not fit still goes through the memory to the disk while it is read.
- A block that leaves the memory is written to the cache file by a disk thread
  (`StoreBlockJob`), always the same one for a file. Until then reads of it wait, and nothing else writes that block to
  the file (`BlockCache::BeginStore`): a write of the client meanwhile drops the block, so it
  is fetched again. Client writes go to the cache file on the shard's thread.
- Attributes and the full list of names (`ClientMetadata::_attributes`, `ClientDirectory::_childrenKnown`) are
  trusted until a notification, for at most `FileTree::GetMetadataLifetime`
  (`--cache-lifetime`). The kernel adds its own timeout, `GetKernelTimeout`.
- Metadata leaves the client's tree after the same lifetime (`DropUnusedMetadataJob`,
  `FileTree::DropUnusedLeaves`). The client holds its lookups on the server until
  then, also when the kernel forgets sooner, so the data stays cached and the
  directory watched. Entries the kernel holds are let go with `FUSE_NOTIFY_PRUNE`
  (Linux 6.18); on an older kernel they stay until it needs memory. A directory
  stays as long as something in it.
- The server drops a `Leaf` nothing refers to (`ServerFiles::ReleaseReferences`), but
  not while its directory is listed (`ServerFileState::IsListed`). Offsets no longer need that
  rule, so it can be removed.
  A client that disappears never forgets.
- The server watches only the directories the client uses, from the first reply
  the client keeps (`ServerFiles::WatchDirectory`) until the client forgets them. Past
  `fs.inotify.max_user_watches` a failed watch is only logged: changes there are
  seen after `GetMetadataLifetime`. A new request handler whose reply the client
  caches must call `WatchDirectory` before it reads the disk.
- The server reads a directory once per listing, when a page starts at offset 0
  (`ResponseReadDirPlusJob`), and keeps the sorted names with the open handle
  (`RemoteFileHandle::names`) until it is closed. It makes a `Leaf` only for the
  entries it sends. A file created later is in the next listing; the client hears of
  it by the notification. The reading, and an `lstat` and `llistxattr` per entry,
  still run on the main queue.
- A listing leaves out fifos, sockets and devices the server's tree does not know yet,
  and after a whole listing the client takes such a name for missing.
- The kernel may keep names and attributes for the lifetime, at most 1000 s
  (`FileTree::GetKernelTimeout`), on top of the client's own.
- A conflict is noticed only for a create: if someone else made the name first, both
  get the one file, with their data where the client wrote none. In the data of a
  file the client's bytes win where it wrote and the rest is the server's, because
  the server applies the writes to the changed file; it is logged if the
  notification comes while writes are unanswered (`NotifyInvalInodeJob`). One found
  only by the mtime is not logged. A conflict in a rename is not detected: the client's
  change wins.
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

Decided by the user (2026-12-28): a write does not wait for the cache file and the
journal either. Only `fsync` waits, for all writes to be on the server. A read after
the reply must return the written data. Implemented, for the other changes too; an
`ftruncate` still waits for its turn on the cache shard.

Decided by the user (2026-12-24): if a file changed on the client and on the server,
the client's data stays in the ranges the client wrote, the rest comes from the
server, and the conflict is logged. Implemented for creates and writes.

Not decided by the user:
- Whether the mount must work while the server is unreachable.

## File data and packets

The user's rule: file data travels only in `IPacket`, is not copied in the process,
and no packets are created while running.

- A write is read from the FUSE pipe into free send packets (`ReadFuseBuffer`), behind
  a gap for the fields of the message (`RequestWriteJob::DataOffset`). The packets are
  the message; the cache file is written from them with `pwritev`, the journal only if
  the cache file cannot take them (`SharedPackets`). They are free again
  (`SendPool::GiveBack`) when the server has acknowledged them and nobody reads them; without a journal the `RequestLog` holds
  them until the answer, and sends the same packets again after a restart of the server.
- The server writes a file from the received packets (`MessageReader::ReadParts`). Reads
  go from the file into packets and from packets to FUSE on both sides.
- A write waits for free packets on its FUSE thread. It leaves 4000 for the other
  requests: those of the writes come back only after the main queue has sent them. So
  that others find a thread meanwhile, libfuse may start 100 of them.
- Still copied:
  - A write of less than a page: libfuse has read it into its own memory before the
    client sees it.
  - What is in the journal itself, because the cache file could not take it, is copied
    from the mapped journal when it is sent again (`RequestLog::Write`, `JournalReplay`).
    The rest is read from the cache file straight into packets (`RequestWriteJob::Repeat`).
  - Names, attributes and listings are not file data: they are copied into messages.

## Protocol and security

- The inode on the wire is an ID the server issues and looks up
  (`ServerFiles::IssueServerInode`, `ResponseFuseNetworkJob::GetLeaf`), or the client for a
  file it creates (`ClientSession::NewClientInode`, bit 63 and a random epoch); one it does not
  know stands for a file that does not exist (`GetStaleLeaf`).
- Requests carry their ID instead of the client's `fuse_req_t`, or `NoWaitingRequest` if
  no application waits. The client looks the ID of an answer up in `PendingRequests`; an
  unknown one is logged and ignored.
- No message carries an address: `MessageWriter` and `MessageReader` refuse pointers
  (`Concepts.hpp`). What the client has to know when the answer comes stays with it and is
  found by an ID: a read by its fetch ID (`CacheIndex::AddFetch`), an `fsync` in
  `PendingSyncs`, a closed file by its `RemoteFileId` (`ClientSession::NoteFileClosing`), the
  others by the request ID (`ClientSession::SentRequest`).
- A message carries the ID of its request (`MessageWriter::HeaderSize`), and
  `RepeatedBit` if the request is sent again.
- No protocol version. Without `--key-file` no authentication and no encryption either.
- `--compression=auto` knows only how fast the data arrives. It does not see that writes gain a
  little from compression on a fast link too, nor how busy the CPU is with other programs.
- Compression lets the length of a message tell something of what is in it. Who can write
  files of their own to the export and watch the network may guess at others from it;
  `--compression=never` prevents that.
- Who reads the memory of a program gets the current key and those after it: all that is sent from then on in this
  session, and up to 128 GB sent before (what has the same key; the last one too, for 2^18 frames more). TLS 1.3 has the
  first limit too. A new X25519 exchange within the session would end it, and a change of key after some time would help
  connections that send little.
- The protocol for the keys is our own, of standard parts (X25519, HKDF, AES-GCM of OpenSSL), and no
  specialist has reviewed it. That should come before it is used over the internet.
- Compression without encryption is not possible: `Sealer` does both in one pass.
- `SealedConnection` is a part of the transport library, which therefore always links OpenSSL and LZ4. It could be a library
  above both, with `CompressionRule`, `WorkerPool` and `OrderedLane`. `Connection` still needs `PacketSealer` for the handshake.
- `--key-file` takes more memory: packets for sealed messages besides those of the application. With the defaults the client
  has 1.8 GB of RSS instead of 1.4, the server 0.8 instead of 0.7 (8 KB: 1.5 instead of 1.2 and 0.7 instead of 0.6). What the client
  sends is taken twice (`--max-unsynced`): half as much for the sealed messages saved 0.15 GB more and
  was as fast with a round trip of 100 ms, but 128 MB is just what a link of 10 Gbit/s holds then, so a longer one would need more.
- Who sees the packets and can send some in the name of a program can stop the work, though not read or
  change anything. Wrong data and a wrong `Close` only end the session (`killtest/run.sh --forge`). But a forged `Sack` for
  a packet that was lost stops the connection for ever: it is not sent again. With 2 % loss all writes hung after a few of them;
  nothing happens without loss. A proof in each `Sack`, made with a key of the session, would close that. One in each packet
  would also keep wrong data from ending a session.
- What stays unprotected with keys: the headers of packets, the acknowledgements, the
  `Close` packet and the mark of a write that an `fsync` took along (`HurriedBit`). Whoever recorded a SYN of an earlier program can also send it again from
  the same address: the accepting side then gives up its session and answers. They learn
  nothing, but the connection is gone. A number that only grows, or a question back before
  the session is given up, would close that.
- A name from the client must be one path component (`CheckEntryName`); a new handler
  that reads a name has to call it too. A client can still leave the export: symbolic
  links on the way to a file are followed, and neither the type of the parent nor the
  kind in `RequestReclaimLeaves` is checked, so it can make a link and use that as a
  directory. `openat2` with `RESOLVE_BENEATH` would close that.
- The client asks `MessageReader::IsBad` only for the answer to a read. Any other cut answer is
  read as zeros, and an error of 0 means success. A wrong message
  ends only the session (`IConnection::Abandon`), and the requests are sent again in the next one.
- The last packet of a message is sent untrimmed (`MessageWriter::GetWritedPackets`). If
  the other side leaves out fields there, old bytes are read and nobody notices.

## Jobs that throw

Every exception is logged with the name of the job, and the request gets `EIO` (see
"When a job throws" in [architecture.md](architecture.md)). What is missing:

- Packets that such a job had taken out of its message or its writer are destroyed and
  missing in the pool.
- Server: a request of an unknown type gets no answer. Neither does one whose job throws
  while it is read (`ResponseDiskJob::ReadRequest`), or while the lane asks for its place
  (`GetWrittenPlace`), and that one also holds up the requests that keep the order.
- Server: the client is told that a change failed, but a part of it may be done.
- Client: a write that throws after it was logged is sent, though the application got `EIO`.
- Client: an exception in a callback of libfuse (`RemoteFileSystem`) goes through C code.

## Sessions

- The server connects to one client given on its command line (`main_server.cpp`).
- The client takes the latest SYN from any address as its server (`main_client.cpp`,
  `IncomingSyns`), so a stranger's may take the server's place. No option names the server.
- An idle connection sends a packet every 3 s, and silence never closes it
  (`IConnection::KeepAliveInterval`, `GetSilence`).
- A side that was started anew is noticed by its SYN, or by the `Close` packet it
  answers unknown packets with (`IConnection::ExpectRestart`, `Restart`). The
  connection object and its packets stay.
- After a restart of the server the client tells it the files and handles it has
  (`RequestReclaimLeaves`, `RequestReclaimFiles`) and repeats the unanswered requests
  in order (`RequestLog`, `SessionRecovery::Recover`). `RequestLog` keeps each
  unanswered request, writes included, in the journal if it is there.
- The server notes in a file in its cache directory which request it began and which
  it finished (`RequestProgress`), and tells the client when that says hello
  (`RequestHello`, `NotifySession`). What was done is only answered. A new request that
  changes files must override `ChangesFiles`, and handle `IsDone` and `MayBeDone`. One
  that an `fsync` may hurry also meets `IsDoneEarly`: earlier requests are not done.
- The space of that file is reserved at the start: on a full disk the server does not start,
  instead of ending with `SIGBUS` later. A file with another `Magic` (`RequestProgress.cpp`)
  or size is reset and logged, not converted. The repeated requests of the first new client
  then count as "may be done", and journals of earlier clients are not accepted, so unmount
  the clients before an update of the server that changes it. Raise `Magic` whenever
  `RequestProgress::State` or the meaning of a field changes.
- After a restart of the client the server closes its files and forgets its Leaves
  (`ServerFiles::ForgetClient`).
- Limits of the recovery:
  - The server must come back at the same address and port.
  - An unlinked file that is still open is lost with the server: its reads and
    `fsync` fail. So does a file whose mode no longer allows the open.
  - The one request the server was busy with when it was killed, and all unanswered
    ones if its system crashed or its progress file was reset, count as done if the disk
    looks that way, also when someone else did it meanwhile. `RENAME_EXCHANGE` fails
    with EIO then, since nobody can tell.
  - `RequestProgress` serves one client at a time; the result of a failed request is kept
    for the last 256 failures of each.
  - A directory being listed may show an entry twice or miss one, if a name was
    created or removed since that listing began.
  - If the server's operating system was started anew (`NotifySession` brings its
    boot ID), files with answered but not synced writes report EIO once. Metadata
    changes lost that way are not noticed.
- Requests other than `fsync` wait as long as the server is away; there is no
  option to make them fail (NFS calls it `soft`).

## Transport

- Congestion control (`SpeedController`) follows BBR, tested on simulated links
  (`SpeedControllerTest`) and with `netem`. After the round trip of the route
  grows a lot it needs up to 10 s to notice.
- A connection that begins while another one fills the link has 30 to 45 % of it after 1 to 2 s, and may need 10 s or more for the rest. In the simulation
  one on a link with a queue of a third of a round trip gets less. Beside TCP (only cubic at 1 Gbit/s was measured) the parts depend much on who begins when: TCP got 19 to 70 % ([performance.md](performance.md)).
- `SpeedController` takes the best speed of its last two turns (`CruiseStep`) for that of the link. A link that lets a burst pass faster
  misleads it: with `tc tbf` at 1 Gbit/s, no delay and a burst of 1 MB 1.1 to 1.5 bytes were sent per byte of the file. With a burst of 128 KB it
  was 1.0 to 1.1 (`db8a605`, one run each).
- With loss and a long round trip the unsynced data limits a write if `--max-unsynced` is small: 32 MB gave 134 MB/s of
  10 Gbit/s at a loss of 2 % and 100 ms, the default of 256 MB 736 MB/s with a file of 4 GB ([performance.md](performance.md)). A lost packet
  holds back all after it for a round trip or two, so two or three times what the link holds must be on its way. For more,
  the server's `--network-memory` (256 MB) has to grow too: either alone does not help. `--log-connection` shows who waits for what.
- `--max-unsynced` does not depend on the link: at 100 Mbit/s the server may be 20 s behind, and an `fsync` of a large file
  waits for that.
- With packets of 1300 bytes the emulated link of the tests seems to be the limit: at 10 Gbit/s and 50 ms about 680,000 packets/s leave with a loss of
  2 % and without, and no thread is busy all the time. What the programs reach on a real link has not been measured.
- `SpeedController::CheckLost` waits a quarter of a round trip for a packet that others have overtaken. On links that keep
  the order less would do. What is learned (`OnLate`) only makes it longer, and only with a round trip below 10 ms.
- A fast link with a short round trip gets a queue of several ms: the window holds at least 2 ms of data for
  the threads (`ProcessingTime`) and the gain on top, and with small packets a burst makes the speed it comes from too high (two
  r6idn.4xlarge in EC2: a round trip of 0.1 ms grew to 2 to 9 ms). What others send over the link waits too. Smaller windows cost
  throughput or an even share, see "What did not help" in [performance.md](performance.md).
- One thread of the client stores the blocks of one file in the cache (`DiskJob::GetWrittenInode`). On these machines it was busy for 93 % of the
  time at 3.2 GB/s with packets of 8 KB, and seems to be the limit of one file there.
- The size of a packet is a setting of both programs (`--packet-size`, 1300 bytes of data by
  default, 8K for jumbo frames), and nothing agrees on it: with different sizes both sides
  drop the first packet of the other, the connection does not come up, and each socket logs that once. Nothing
  finds out either whether the way lets large packets pass.
- One ordered stream per connection: a lost data packet delays metadata too.
- IPv4 only: `ConnectionAddr` refuses an IPv6 address and resolves a name to IPv4.
- An error of the network when sending counts as packet loss. One that lasts, such as a path
  MTU below the size of a packet (1348 bytes by default) or a bound address that is gone for good, is logged once
  (`SendErrors`), and the requests wait.
- Socket buffers that the kernel cut are logged once at start (`Socket::GetBufferWarning`).
  Packets dropped because the receive buffer is full are counted and logged, every 10 s at most
  (`ReceiveDrops`). `SpeedController` does not know of them: it takes them for loss on the network.

## File semantics

- An open with `O_TRUNC` takes two requests, the open and a setattr: `FuseInit` turns
  `FUSE_CAP_ATOMIC_O_TRUNC` off, because the open does not truncate.
- Extended attributes: `user.*` and `trusted.*` only. The client refuses `system.*` and
  `security.*` itself: nobody would act on an ACL or a capability. Values are not cached,
  and a change waits for the server; that a file has none comes with a listing
  (`NoXattrsFlag`). The kernel asks for `security.capability` before each write, about
  10 us per call; `FUSE_CAP_HANDLE_KILLPRIV_V2` would end that, but then the server has to
  drop the set-user-ID bits.
- What was written through a write-only file is not in the kernel's page cache (see "What a
  write adds" in [architecture.md](architecture.md)): the first read afterwards asks the
  client. Files open for reading and writing are still written through the page cache.
- After a write by a user drops the set-user-ID bits, `stat` may show them for a moment:
  the kernel is told on another thread (`RequestWriteJob`).
- Symbolic links: the server never follows one (`ResponseFuseNetworkJob::FollowsLinks`),
  the kernel of the client does. The target is kept as long as the attributes
  (`ClientMetadata::GetLinkTarget`), and a listing brings it. A lookup does not: the first
  `readlink` of a link found by its name waits for a round trip.
- Hard links: a file is one `Leaf` with several names (`Leaf::GetNames`) on both sides.
  The server finds it by device and inode (`ServerFiles::BindEntry`), the client by the
  server's ID. Not covered: a file whose only known name was removed while it is open,
  then found by a name the client had not seen, becomes a second `Leaf`. An fsync of a
  file with several names does not overtake other requests (`HurryChanges`).
- A removed directory a process is still in: the client answers `getattr` itself, with the
  last attributes it knew and no links (`ClientMetadata::GetRemovedStat`). The server
  is asked first if someone else removed it. Other operations on it, such as `chmod` or
  a listing, go to the server and fail with `ENOENT`. After a restart of the client
  nothing is known of it.
- No statfs.
- Data in the last cache block below 2^63 (the last 22,108 bytes) cannot be read from the
  server: it reads whole packets, `preadv` refuses to go past that offset, and the read
  fails with the server's error (`EINVAL`).
- `copy_file_range` over 128 KB, or of bytes the client does not have, is done by the server, 64 MiB at a time. The
  application waits for it, and the client then has nothing of the blocks that were copied to; between two file systems the
  client's kernel copies. No `FICLONE`.
- The server acts as its own user; the caller's uid and gid are used only for
  new files.
- Locks work only inside one client.
- The kernel checks permissions (`default_permissions`) if other users are let in: always
  when root mounts, else with the option `allow_other` (`FileSystem::GetMountOptions`).
  It compares the caller's uid and gid with the server's numbers; nothing maps them.

## Cache consistency

- Once the client knows a directory (`ClientDirectory::ChildrenKnown`: after a listing or the first
  lookup in it), a file someone else makes there is missing until the notification
  arrives, about half a round trip later.
- A notification brings the attributes, not the data: the next read of the file is a round trip. While
  the client's own requests about the file are unanswered it does not keep them and asks (`IsStatusCurrent`).
- The small files read one after another are guessed too (`FileReadAhead`): at most 4 MB are fetched for nothing. The
  first two files of a run and files over 128 KB are not.
- The kernel reads ahead of the application on threads of the client (`KernelReadAhead`), which open the file by its path.
  They cannot if the user of the client may not read the file, if it was removed while it is open, or if something else is
  mounted over it: then it is read as fast as before, and no error is told. The open lasts about a millisecond for 4 MB:
  an unmount just after a reader stopped in the middle of a file may find the mount busy. At most 16 MB are read for
  nothing when the reader stops.
- If the files of a directory are read in no order (`WholeDirectories`), the first 4 of them, or one of 32, wait for the
  server. The others are fetched then, 4 MB at a time, also if the application needs no more of them: up to 32 files for each one it
  opened. The client has to know the names: a directory with more than 20000 entries is not sent in advance, so without
  a listing each file there takes two round trips.
- A program that looks up a few names in a large directory makes the client keep 1000 entries for each one it did not know, at most
  20000. Without a delay that is slower than to ask for each: 0.12 s more, once, for 15000 entries.
- A walk through a tree is guessed (`DirectoryReadAhead`): directories the application skips were read for nothing, at
  most 128 of them. They keep their places, so after so many the client asks for no more until there was no `opendir`
  for 5 s. Directories with more than 1000 entries or 256 KB are not sent to a walk.
- The times of a subdirectory from a listing may be 2 s old: the client and then the kernel keep them for a second.
- If the server cannot open a directory the client lists itself, only an `fsync` of it gets the error; the server
  logs it (`ResponseOpenDirJob`).
- A lost notification is caught by the file's mtime (`ClientMetadata::NoteServerMtime`) when
  the client next asks for attributes, at most `GetMetadataLifetime` plus the
  kernel's timeout later. After `IN_Q_OVERFLOW` the server sends `NotifyInvalAll` and
  the client asks at once. Someone else's change just before an own write is still
  hidden: the write's reply brings a newer mtime.

## Scaling

- Metadata of all files shares the server's one main queue, and the writes of
  one file one thread (up to four with `--direct-writes`); reads and `fsync` go to the disk queues. A change of a name waits for the writes
  before it, whatever files they are for.
- The packets for one connection may take most of the memory: with the defaults 0.7 GB on the server and 1.4 GB on the client,
  with packets of 8 KB 0.6 and 1.2 GB. Nearly all are the application's (`PacketPools`): on the server
  `--network-memory` for each direction, on the client `--cache-memory`, `--network-memory` and those to send. They take memory
  only once they are used (`PacketMemory`), and give back what nobody needed for a minute, except 64 MB in each pool (`FreePackets`).
  Each further connection needs its own, created at start, so the number of clients must
  be known then, or they have to share. Nothing decides that yet.
- A packet takes about 0.25 KB besides its data, always. With packets of 1300 bytes that is 0.26 GB on the idle client and 0.12 GB on the server,
  with 8 KB 44 and 22 MB. Most of it is the address and the two places a header may be in.
- The client fills all of `--max-unsynced` on any link if the application writes faster than the link, also where far less would keep
  the link busy. So that memory is used, and an `fsync` at the end waits longer.
- `--direct-writes` is slow on a disk with a long delay: on a network volume of AWS (EBS gp3) a file was written with 12 MB/s, without it
  with 123 (three runs each, `281927f`). The reason is not known.
- `--direct-writes` of the server is off by default. It needs `--packet-size=8K` and takes
  only whole pages: if the memory an application writes from does not begin at a page, the
  kernel cuts its writes at odd places, and they go through the page cache as before. A file
  written this way is not in the server's memory, so its first read comes from the disk. After
  a crash of the server a later part of a file may be there without an earlier one, until the
  client has sent both again. btrfs mounted with `nodatasum` is taken for one with
  checksums. ZFS was not measured.
- The receiver announces its window in the sequence number of a `Sack`, and the
  sender keeps to it (`SendQueue::GetAllowedPackets`). A slow application on one side
  so stops the sender instead of using up the packets for acknowledgements.
- `--max-unsynced` above 25 MB adds as much to the client's packets, at most 64 GB.
- Compared with NFS on two small machines without delay or loss, and with them only on one computer (`netem`). Always with files in memory.
