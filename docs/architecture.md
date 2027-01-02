# Architecture

What the parts of the project are, which thread runs what, which queue owns which state,
how the main operations run, what survives a crash, and why it is built this way. What is
not implemented yet is listed in [status.md](status.md).

**Update this document in the same change** as any change to a module, queue, thread or
flow.

Paths are relative to `SimpleNetworkProtocol/`.

## System context

The client mounts a directory of another computer. Applications use it like a local one:
the client answers from its cache or asks the server, which works on the exported
directory.

```mermaid
flowchart LR
    subgraph clientHost["Client computer"]
        app["Application"]
        kernel["Kernel (FUSE)"]
        client["SimpleNetworkProtocolClient"]
        clientCache[("Cache directory: cache files, journal")]
    end
    subgraph serverHost["Server computer"]
        server["SimpleNetworkProtocolServer"]
        share[("Exported directory")]
        serverCache[("Cache directory: progress")]
    end
    app -->|"system calls"| kernel
    kernel <-->|"/dev/fuse"| client
    client --- clientCache
    server -->|"connects (SYN)"| client
    client <-->|"requests and answers over UDP"| server
    server --- share
    server --- serverCache
```

**The server connects, the client accepts.** This is the reverse of what the names
suggest: `main_server.cpp` calls `FastTransportContext::Connect` with the client's address
from its command line, and `main_client.cpp` calls `Accept`. So:

- The client must be reachable at the address and port given to the server.
- The server repeats its SYN every second until it gets an answer, so either may be
  started first. The client mounts the directory only after the server has connected.
- One server process serves one client.

Each side uses four consecutive UDP ports, beginning with the one it binds to
(`FastTransportContext::ThreadCount`, `UDPQueue::Init`). A firewall has to let all four
through.

Requests go from the client to the server. The server sends messages of its own accord
only to tell the client that something changed in the exported directory.

## Modules and CMake targets

Each directory with a `CMakeLists.txt` is one target of the same name. An arrow means
"links to".

```mermaid
flowchart TD
    Server["SimpleNetworkProtocolServer"]
    Client["SimpleNetworkProtocolClient"]

    Server --> ProtocolServer
    Server --> ProtocolCommon
    Server --> FileSystemServer
    Server --> FileSystemCommon
    Server --> Lib["SimpleNetworkProtocolLib"]
    Client --> ProtocolClient
    Client --> ProtocolCommon
    Client --> FileSystemClient
    Client --> FileSystemCommon
    Client --> Lib

    ProtocolServer --> ProtocolCommon
    ProtocolServer --> FileSystemServer
    ProtocolClient --> ProtocolCommon
    ProtocolClient --> FileSystemClient
    ProtocolCommon --> FileSystemCommon
    ProtocolCommon --> Lib
    ProtocolCommon --> LockedList

    FileSystemServer --> FileSystemCommon
    FileSystemClient --> FileSystemCommon
    FileSystemClient --> fuse3(["fuse3"])
    FileSystemCommon --> Packet
    FileSystemCommon --> Logger
    FileSystemCommon --> Thread

    Lib --> Packet
    Lib --> PacketSealer
    Lib --> LockedList
    Lib --> Logger
    Lib --> Thread
    Packet --> LockedList
    PacketSealer --> Packet
    PacketSealer --> crypto(["OpenSSL libcrypto, LZ4"])
    LockedList --> Thread
```

| Target | Contents |
|---|---|
| `ProtocolCommon` | Jobs, queues, message types and the scheduler's base, used by both sides |
| `ProtocolClient` | Jobs for FUSE requests and for the server's answers, block cache jobs, journal, recovery |
| `ProtocolServer` | Jobs that answer requests, the order of requests, inotify events |
| `FileSystemCommon` | File tree, block cache, sessions, file handles |
| `FileSystemClient` | FUSE daemon and kernel notifications |
| `FileSystemServer` | inotify watcher |
| `SimpleNetworkProtocolLib` | Reliable transport over UDP; knows nothing about files |
| `Packet` | `IPacket` and the pool of packets to send |
| `PacketSealer` | Compresses and encrypts data in packets, and the reverse; the handshake that makes the secret for it. Used with `--key-file` |
| `LockedList` | List with constant-time splice, and its variant with a lock |
| `Logger`, `Thread` | Logging, `SpinLock` |

- `FileSystemCommon`, `Packet` and `SimpleNetworkProtocolLib` also link Tracy, and some
  targets link pthread. Both are left out of the diagram.
- Only the client uses libfuse. `FUSE_USE_VERSION` is defined for `FileSystemClient` and
  what links it, and the fuse3 headers do not compile without it, so the server and the
  common modules cannot include them. The server uses `linux/fuse.h` of the kernel, for the
  layout of directory entries.
- Only Linux builds: `CMakeLists.txt` adds the modules under `if(LINUX)`. The `WIN32`
  branches in some modules are leftovers.

## Threads and queues

Work is split into jobs, and each kind of job runs on one kind of queue. A `TaskQueue`
(`ProtocolCommon/include/Queue.hpp`) is one thread that runs its jobs first in, first out.
State belongs to one queue, so it needs no lock: a job that needs state of another queue
schedules a job there.

**When a job throws**, `RunJob` (`ProtocolCommon/include/RunJob.hpp`) puts the name of its
class in front of the message, and the queue logs it and goes on with the next job. Besides:

- **Network read queue:** the job schedules the next read as its last step, so an exception
  would leave a connection nobody reads. The process ends with a log line, as after any
  crash, and the changes are recovered as after one. During shutdown it is only logged.
- **A message of an unknown type** is no exception: it is logged and skipped, its packets go
  back, and the next message is read. On the client the request it answers fails with `EIO`
  (`IClientTaskScheduler::FailRequest`). It stays in the `RequestLog`: a change is not dropped.
- **A request of the kernel** belongs to a `WaitingRequest`: in the job that has it, in
  `PendingRequests`, or in the reply of a write or copy in `UnsyncedChanges`. One that is
  destroyed without a reply gets `EIO`, so a job that throws needs no code for it. Only an
  `fsync` is kept in `PendingSyncs`, because it may fail while its job waits.
- **The client's job for a request** (`ClientTaskScheduler::DropRequest`): what it wrote is
  not sent, a change it made in the tree is undone, and `FuseNetworkJob::OnFailed` ends what
  waits elsewhere (a block that is fetched, an `fsync`, a write, a copy). If the request is
  in the `RequestLog` already, it is sent: the application may know of the change.
- **The client's job for an answer:** the scheduler fails the request it answers, if it still
  waits, and gives the packets back. Answers to reads, writes, copies and `fsync` find what
  waits for them elsewhere: these jobs run again with a message marked as bad
  (`ResponseInFuseNetworkJob::OnFailed`), so what waits gets `EIO`.
- **The server's job for a request** (`ServerTaskScheduler::AnswerOrRefuse`): it runs again
  with a message marked as bad (`MessageReader::Refuse`), so it answers `EIO` in its own
  format, as it does for a request that is too short. `RequestLane` and `RequestProgress` are
  told as always. What it had done before it threw stays done.

What is missing is listed in [status.md](status.md).

### Client

```mermaid
flowchart LR
    fuse["FUSE threads"]
    main["Main queue"]
    shards["cacheTreeQueue x4"]
    disk["Disk queues x4"]
    reply["Reply queues x4"]
    journal["Journal"]
    house["Housekeeper"]
    notifier["FuseNotifier"]
    ahead["KernelReadAhead x4"]
    read["Network read queue"]
    transport["Transport threads"]
    kernel(["Kernel"])

    kernel --> fuse
    fuse --> main
    fuse -->|"reads of files"| shards
    main <--> shards
    shards <--> disk
    shards -->|"large reads"| reply
    reply --> kernel
    main --> journal
    main --> transport
    transport --> read
    read --> main
    read -->|"blocks"| shards
    house --> main
    house --> shards
    main --> notifier
    main -->|"parts to read ahead"| ahead
    ahead -->|"readahead()"| kernel
    shards --> notifier
    notifier -->|"invalidations"| kernel
```

### Server

```mermaid
flowchart LR
    transport["Transport threads"]
    read["Network read queue"]
    main["Main queue"]
    writes["Server write queues x4"]
    disk["Disk queues x4"]
    writeback["Server writeback queue"]
    inotify["Server inotify queue"]

    transport --> read
    read --> main
    main -->|"writes, copies"| writes
    main -->|"reads, fsync"| disk
    writes -->|"done"| main
    writes -->|"parts of big files"| writeback
    disk -->|"done ahead of order"| main
    inotify --> main
    main --> transport
    writes --> transport
    disk --> transport
```

Left out of both diagrams: every queue gives received packets back to the connection
directly (`ITaskScheduler::ReturnFreeRecvPackets`). They must not go through the network
read queue: its thread may be waiting for the rest of a message, which cannot come while
the packets are queued behind it.

### Transport, both sides

```mermaid
flowchart LR
    write["Queue that has a message"]
    send["SendThread"]
    writers["WriteThread x4"]
    readers["ReadThread x4, one at a time is the receiver"]
    read["Network read queue"]
    net(["Network"])

    write -->|"IConnection"| send
    send -->|"UDPQueue"| writers
    writers -->|"sent packets"| send
    writers --> net
    net --> readers
    readers -->|"RecvQueue"| read
    readers -->|"acknowledgements"| send
```

### Who owns what

| Thread | Side | Owns | Order | Must not block on |
|---|---|---|---|---|
| FUSE threads, up to 100 (`FileSystem::Start`) | Client | Nothing: they make jobs, and answer a few requests themselves. `FileSystem::Start` does not change the working directory of the process | None between threads. It begins at the queue the job goes to | The server. A write may wait here for free packets (`RemoteFileSystem::FuseWriteBuf`) |
| `FuseNotifier` | Client | Its queue of notifications | As they were queued | May block in the kernel; that is why it exists. No job queue may make these calls itself |
| `KernelReadAhead`, 4 | Client | Nothing but the list of parts to read and the handles of its own opens, behind a lock | None between threads | They wait in the kernel for answers of this client, so no queue may make these calls itself. Destroyed only after the session is unmounted |
| Main queue | Client | `Leaf` tree, `ClientMetadata`, `ClientDirectory`, `ClientSession`, `SessionRecovery`, `RequestLog`, `PendingRequests` | As scheduled. This is the order in which changes get their request IDs | Kernel notifications, file data on the disk, packets that only a later job of this queue gives back |
| Main queue | Server | `Leaf` tree, `ServerFiles`, `ServerFileState`, `RequestLane` | As scheduled; the lane keeps the client's order | File data on the disk, packets that only a later job of this queue gives back |
| `cacheTreeQueue`, 4 shards | Client | `BlockCache` with its parts and the entries of `CacheIndex`, for the inodes of the shard | As scheduled for one inode; none between shards | The server. It does write the client's own bytes to the cache file |
| Disk queues, 4 | Both | Each its own free disk packets | None: jobs are dealt out in turn. Only those that store blocks in one cache file run in order on one thread (`DiskJob::GetWrittenInode`) | May block on the disk, but must not wait for the main queue |
| Reply queues, 4 (`ClientTaskScheduler`) | Client | A buffer each | None: replies to large reads are dealt out in turn | The disk and the other queues. The kernel takes a reply without waiting for anybody |
| Network read queue | Both | The message received in part | As messages arrived | Waits for messages (`IConnection::Recv`) and for the other side to come back (`Restart`), but not for the disk |
| Journal (`ChangeJournal`) | Client | The journal's segments | As added (`Add`) | May block on the disk. Nothing waits for it |
| Housekeeper (`ClientTaskScheduler`) | Client | Nothing; wakes up each second | None | The main queue: it fails `fsync` calls when the server is gone, and the main queue may be blocked then |
| Server write queues, 4 | Server | The write it is running | One file's writes as the client sent them, on one queue as long as some wait; none between files, nor between those that go to the disk at once (`--direct-writes`). An `fsync` takes some ahead | May block on the disk, but must not wait for the main queue |
| Server writeback queue | Server | Nothing | As the writes ended | May block on the disk. Nothing waits for it |
| Server inotify queue | Server | The watcher's event loop | As events arrived | The tree: it only schedules jobs for the main queue |
| `SendThread` | Both | `SendQueue`, `SpeedController`, `InFlightQueue` except the acknowledgements that come in | Per connection | The application, the disk |
| The receiver: the `ReadThread` that has `FastTransportContext::_receiving`, or `RecvThread` | Both | The transport's free receive packets; fills `RecvQueue` | Restores the order of the packets | The application, the disk |
| `RecvThread` | Both | Nothing. 20 times a second it is the receiver, for what must happen when no packets come: closed connections, packets given back, and the memory of packets nobody needs (`FreePackets::ReleaseUnused`). Once a second it asks the kernel for the packets it dropped (`UDPQueue::CheckDrops`) | None | As the receiver |
| `WriteThread` x4, `ReadThread` x4 | Both | Each uses one socket (`SendThread` sends through all of them) | None between threads | Anything but the socket and `UDPQueue`. A `ReadThread` does not wait to be the receiver |
| `SealThread` x4 (`WorkerPool`), with `--key-file` | Both | Nothing: each takes a message to seal or to open | Messages leave in the order they were sent (`OrderedLane`), and are delivered in the order they came | Free packets: the sender and the network read queue take them beforehand |

Known exceptions and oddities:

- The main queue of both sides waits for free packets to send. They come back from the
  transport when the other side has acknowledged them, without a job of the main queue.
- The server's main queue makes the system calls for names and attributes, so a slow disk
  delays the other requests.
- The scheduler's base creates the `cacheTreeQueue` shards on the server too, but nothing
  in the server uses them outside of tests.
- `RequestProgress`, `SendPool`, `FileCache`, `PendingSyncs`, `OwnChanges`, `SendErrors` and
  `IncomingSyns` are used by several threads and lock.

## Data path

**Sending:** `MessageWriter` → `SendMessageJob` → `IConnection` →
`SendQueue` → `UDPQueue` → `Socket`.

A job writes its message straight into free packets. The thread that gives a message to the
`Connection` fills in the headers, since `SendThread` has the most to do; `SendThread` only
corrects the connection ID of the other side if that was not known yet. `SendQueue` numbers
the packets when they are sent. After the socket has taken them they come back from the
`UDPQueue`, are given to their connection by its number (`OutgoingPacket::GetSender`),
and wait in `InFlightQueue` until they are acknowledged or sent again. Then they are free,
and return to the `SendPool`.

Free packets are used again in the reverse order (`FreePackets`), in the
`SendPool`, among the few the client's main queue keeps (`TaskSchedulerBase::AddFreeSendPackets`) and among
the free receive packets of the `UDPQueue`: those used last are likely still in the CPU's cache, and as few as possible are in use. In turn, each one would come from memory.
The server keeps none outside of the pool (`ServerTaskScheduler::TakeSendPackets`): only those in a pool can give their memory back.

**Unused memory:** a packet takes memory from the system when it is first used. `FreePackets` counts how many of its packets nobody
needed for a minute: the last ones of the list. `RecvThread` gives their memory back, except for 64 MB, 20 times a second at most 4 MB from each pool, and
puts them into a second list, which is used only when the first one is empty. The packets stay. Several packets of 1300 bytes share a page: it goes back when all on it are released,
and who takes one of them at that moment waits for it (`PacketMemory`). With `--key-file` the same happens to the pools for plain packets
(`IConnection::ReleaseUnusedOf`).

The four send threads of the `UDPQueue` take at most `SendPacketsPerThread` packets at a
time, so that all of them have work. `SendThread` wakes only as many as its packets need.
Up to 16 KB, such as acknowledgements and requests, it sends itself, through the sockets in turn: to
wake another thread costs more. If the socket has no room it leaves them to the others, so it never waits.

A packet the socket refuses, e.g. because the network is down, comes back the same way. It
counts as lost, so the timeout sends it again.

**Receiving:** `Socket` → `UDPQueue` → `RecvQueue` → `IConnection::Recv` →
`MessageTypeReadJob` (network read queue) → `MessageReader` → the job for the message.

A `ReadThread` adds what it received to `UDPQueue` and tries to be the receiver
(`FastTransportContext::OnIncomingPackets`). If another thread is, that one takes these packets
too, so nobody waits, and no thread has to be woken for them. There is one receiver at a time, as if it
were one thread.

The receiver passes on packets in a row for the same connection together. The connection
restores their order first and wakes `SendThread` once after that, so that one cumulative
acknowledgement tells of all of them. Only what is still missing something before it is
acknowledged one by one.

The answer to a read need not wait for a lost packet of another message. The server marks it
(`MessageWriter::AnyOrderBit`, set for `ResponseDiskJob::IsAnswerForAnyOrder`), and `SendQueue` notes in each of
its packets the place in the message (`IPacket::GetMessagePlace`, in the field of the
acknowledgement number, which data does not use). When all packets of such a message are there,
`RecvQueue` hands them over in front of all others. `MessageTypeReadJob::Accept` dispatches them at once, though
it may have only a part of the message whose turn it is. All other
messages keep the order, also behind a read that is still on its way: so the news that a file
changed never comes before an answer the server sent earlier, whose data is older. The other way
round the client drops the block when the news comes (`ResponseReadFileInJob`). An answer still tells that the
server has done the requests before it (`RequestLog::Answered`): that depends on the order in which it was sent.

`Socket` notes how many bytes of each buffer arrived. The receiver drops a packet that is
shorter than its header, or whose payload is larger than what arrived (`IPacket::IsValid`): it
counts it for the connection with that address (`IStatistics::GetDroppedPackets`) and frees it.
The packets of a truncated message get the size 0, so they are dropped the same way. The kernel
may join several short datagrams into one buffer (`UDP_GRO`): `Socket` copies them into packets
of their own (`TakeApart`), and gives those for which it has no packet with the next call. `ReadThread` waits for packets in `recvmmsg`
itself, as `select` before each call costs CPU time. So the socket blocks, and every send says that it must not wait
(`MSG_DONTWAIT`). A receive
error that may pass returns all buffers, and `ReadThread` goes on; one that means a bug in the
process, e.g. `EBADF`, ends it.
A packet the connection does not expect in its state is counted there too and freed. Nothing
that is received may throw in the receiver: its threads have no `catch`, so the process would end.

The job gives the packets back when it has read them. The window the receiver announces
follows the packets given back, so a slow application stops the sender.

No length in a message is trusted. `MessageReader` gives zeros past the end and remembers
that (`IsBad`); the server answers such a request with `EIO` and changes nothing.
`MessageTypeReadJob` closes the connection if a message has no packets or more than
`MaxMessagePackets`, or no type: nobody can tell then where the next message begins. One of
an unknown type is only skipped. The server drops the requests that wait
when the connection is closed. They are not counted as done, so the client sends them again
to the next run of the server.

**Memory:** packets that are created together lie one after another in one block (`PacketMemory`,
`UDPQueue::CreateBuffers`). The header and the payload of a packet lie in a row, unless the payload holds whole
pages (8K). Then each payload begins at the start of a page, and the headers are in the `Packet` objects. So a disk can take the data from a packet itself, and no memory is
lost between them. `Socket` gives the kernel such a packet in two parts; what is sent is the
same. Only `GetHeader` and `GetPayload` tell where they are.

**Size:** what a packet carries is chosen at start (`--packet-size`, `PayloadSize.hpp`), the
same on both sides, since packets are created only then. Every packet knows it
(`IPacket::GetCapacity`), and so do the `SendPool` and the `MessageWriter`; nothing else may
assume a size. Only the header (20 bytes) and the payload are sent (`GetDatagram`), so an
acknowledgement, a request or the head of an answer is short, and `MessageWriter` ends the
packets where their data ends. `SYN` and `SYN-ACK` always have the full size: the other side
drops and logs one of another size, and the connection does not begin. The kernel cuts a large
message into packets of one size, only the last one may be shorter, so a short packet ends a
message of `Socket::SendMsg`. Limits are in bytes, and the pools hold the same amount of data whatever the
size. The cache counts a packet with all it can carry: were its limit a number of packets, it
could take all there are, and the client could not receive any more. A cache block is 128 KB
for every size; its last packet may be partly filled.

**Numbers:** the queues count packets in 64 bits (`PacketNumber`), and a number is never used
twice in a session. A packet carries the low 32 bits, also for acknowledgements and for the
window; the side that gets them takes the number closest to the last one it knows
(`FromWire`). Only a `Sack` acknowledges: the acknowledgement number of a `Data` packet means
nothing.

**Overtaken packets:** a packet counts as lost when one that left later has arrived and it is itself later than that one
by a margin: a quarter of the round trip, at least `SpeedController::MinReordering`. A network may have a queue for each
pair of ports, so what goes by one socket can wait while the others pass. On a short way (`LearnRtt`) the margin is
therefore learned from the packets that come late (`SpeedController::OnLate`): their delay and `MinReordering` more, up to
`MaxReordering`, and half of it is forgotten each `ReorderingLifetime`. Only packets that an acknowledgement names count. One
below the number up to which all have arrived may have come long before, its acknowledgement was lost. A packet
that was sent again tells nothing either: nobody knows which of the two has arrived.

**Lost packets:** everything after a lost packet waits for it, one more round trip each time it
gets lost. So one that is sent again goes twice, `CopyDelay` apart (`SpeedController::CheckCopy`),
unless the round trip is short or many packets are lost. So does each packet of a small message: with
nothing more to send and at most `InFlightQueue::FewPackets` on their way, a lost one would cost a round trip and a half,
and the copies are little traffic. Those of at most `InFlightQueue::SmallPayload` bytes go twice however many there are: a client
that reads a large file has hundreds of requests on their way. An ack counts from the first time then, so that round trips are still measured. An ack behind a gap is told in two `Sack`s
(`RecvQueue::TakeSelectiveAcks`), as one of them may get lost.

Each `Sack` wakes threads on both sides, so while only data comes, they leave at most once in
`SendSignal::AckInterval`; the first one after a pause does not wait. Packets to send, requests too, end the wait
(`SendSignal::Notify`), and so does any packet but data, as it may let this side send more.

A file operation is a chain of jobs, e.g. for create: `RequestCreateJob` (client, sends) →
`ResponseCreateJob` (server, does it and answers) → `ResponseCreateInJob` (client, applies
the answer).

## Connection states

```mermaid
stateDiagram-v2
    state "Connecting side (server)" as connecting {
        state "Data" as Data1
        [*] --> SendingSyn
        SendingSyn --> WaitingSynAck
        WaitingSynAck --> SendingSyn: 1 s without an answer
        WaitingSynAck --> Data1: SYN-ACK, or a packet of the connection
    }
    state "Accepting side (client)" as accepting {
        state "Data" as Data2
        [*] --> SendingSynAck: Accept takes a SYN
        SendingSynAck --> Data2
        Data2 --> SendingSynAck: the SYN again
    }
```

- A SYN makes no connection and gets no answer until `FastTransportContext::Accept` takes it:
  `IncomingSyns` keeps the latest 64, each for 5 s after it was last heard.
- Silence does not end a connection, nor does an error of the network when sending. An idle
  one sends a packet every 3 s (`IConnection::KeepAliveInterval`), and `GetSilence` tells how
  long nothing came.
- Closing is a flag (`Connection::Close`), not a state. `ClosingState` and `ClosedState`
  are declared, but no connection enters them. What is sent after it goes back to
  the free packets.
- Who receives a message that cannot be taken apart or opened ends only the session
  (`IConnection::Abandon`, called by `MessageTypeReadJob` and `SealedConnection`): anyone who sees the packets
  can send such a message. The connection is lost then, on the other side too: it is sent a `Close` packet, and
  another one for each packet it still sends in the old session.
  Any thread may call `Abandon`, but only the receiver marks the connection as lost
  (`ConnectionEvents::RunAsReceiver`): the send thread then takes away the queues that the receiver uses.
- When the other side was started anew, the connection is lost (`IsLost`).
  `Connection::Restart` begins the next session with the same packets, at `SendingSyn` on
  the connecting side and at `SendingSynAck` on the accepting side.
- Both programs may still be the same in the new session, with packets of the old one on their way. So the side that
  connects takes another connection ID and another instance number in `Restart`, as if it had been started
  anew: packets with the old ID belong to no connection.
- `SendingSyn` ignores all packets: they are late, from the session before or from before the
  SYN is repeated.
- With keys (`KeyRing`, given to `FastTransportContext`) the SYN and the SYN-ACK carry the
  messages of `Handshake`, and `IConnection::TakeSecret` gives the secret of the session. The
  receiver drops a SYN without a proof before anything looks at it, so a stranger cannot
  end a session with one. Then only a SYN-ACK leads from `WaitingSynAck` to `Data1`, not another packet
  of the connection: without the answer there is no secret. A repeated SYN has the same
  hello and gets the same answer.

### Encryption

With `--key-file` the programs put a `SealedConnection` over the `Connection`. It is an
`IConnection` too, so the schedulers and jobs do not know of it.

```mermaid
flowchart LR
    job["a job"] -->|"message in plain packets"| seal["SealedConnection::Send: Sealer"]
    seal -->|"sealed packets"| below["Connection"]
    seal -->|"at once"| plainSend(["plain packets to send"])
    below2["Connection"] -->|"sealed packets"| open["SealedConnection::Recv: Opener"]
    open -->|"message in plain packets"| read["MessageTypeReadJob"]
    open -->|"at once"| recv(["receive packets"])
```

- On the server the thread that sends a message seals it: the disk thread, whose cache has
  the data it has just read. The client sends all from its main queue, so there the
  threads of a `WorkerPool` seal messages from 16 KB on, and an `OrderedLane` passes them
  to the `Connection` in the order they were sent (`SealedConnection::SealOn`).
- What came together is opened on several threads: the network read queue takes the first message, the
  `WorkerPool` those behind it. They are delivered in their order. The numbers of frames
  are checked before that, on the read queue.
- Before it is encrypted a message is compressed (LZ4), if `--compression` says so. With `auto`,
  the default, each side does it while the data it sends reaches the other side slower than two
  cores can compress it (`CompressionRule`): on a slow link it arrives sooner then, on a fast one
  compression would be the limit. `Sealer` leaves the rest of a message as it is once a frame
  does not get smaller.
- An answer that came before its turn (`MessageWriter::AnyOrderBit`) is put before the part of a
  message that waits for the rest (`SealedConnection::Accept`), and is opened first.
- The packets of the `Connection` hold only sealed data. The plain ones are pools of their own,
  so what is encrypted cannot take the packets needed to open it. A plain packet to send
  is free again once its message is sealed; only the sealed ones wait for the other side.
  What is on its way is sealed, so those for opened messages are few: `PacketPools::GetOpenedMemory`, 64 MB, and on the
  client `--cache-memory`.
- A sender waits if there are no packets for the sealed message. It gives up when the
  connection is lost or closed, or the program ends (`IConnection::StopSending`).
- A sealed message begins with its number of packets and its ID in the clear: `SendQueue`
  looks at the ID when an `fsync` takes writes along, and marks it (`HurriedBit`). Both are in the
  message again, and another ID than the sealed one is refused.
- The packets of a message end in the same places after it was opened (`Sealer::Seal`,
  `ends`): `MessageReader` hands over whole packets, and the client's cache keeps them.
- A message that was changed, or comes twice (`ReplayWindow`), ends the session, as any
  message does that cannot be taken apart. The next one has new keys.
- The keys change by themselves: each direction has its own (`KeyChain`), and a new one every 2^22 frames, which is
  about 32 GB with packets of 8 KB and 128 GB with 1300 bytes. The number of a frame tells which key it needs, so nothing
  is sent for that. As in TLS 1.3 each key comes from a secret that is then replaced by one made from it: who
  reads the memory of a program later cannot read what was sent with earlier keys.
- So nobody else may keep a key or a secret. A `FrameKey` holds all that OpenSSL made of it, and is wiped with the last
  message that needs it. `SentKeys` gives a message its numbers and keys in one step, `ReceivedKeys` keeps the last key until
  `ReplayWindow` refuses its frames, 2^18 frames later. `Connection` gives its secret away once (`TakeSecret`) and forgets its
  X25519 key when the answer is there.
- The key of `--key-file` encrypts no data, it only proves who the other side is: who steals it later cannot read what was
  recorded before.
- Each session has its own secret, and `SealedConnection::Restart` returns when the new one is there.
  What was made for an earlier session, or came in it and was not delivered, is dropped.

## Flows

### Read

The kernel answers from its own page cache if it can. The client sees nothing of such a
read.

```mermaid
flowchart TD
    kernel["The kernel asks the client"] --> job["FuseReadFileJob (shard)"]
    job --> size{"Offset at or past the file size?"}
    size -->|"yes"| empty(["Reply with 0 bytes"])
    size -->|"no"| plan{"PlanRead: where is the data?"}
    plan -->|"in memory, or zeros after a truncate"| memory(["Reply on the shard, from 64 KB on ReadReplyJob on a reply queue"])
    plan -->|"in the cache file, alone or with memory"| opened{"Does the cache file open?"}
    opened -->|"yes"| disk(["ReadFileCacheJob or PrefixDiskReadFileCacheJob replies on a disk queue"])
    opened -->|"no"| waits
    plan -->|"a block is missing"| waits["The read waits in BlockFetches"]
    waits --> flying{"Is the block on its way already?"}
    flying -->|"no"| request["RequestReadFileJob (client main queue)"]
    request --> server["ResponseReadFileJob (server disk queue)"]
    server --> response["ResponseReadFileInJob (client network read queue)"]
    flying -->|"yes: wait for the same answer"| response
    response --> finish["FinishFetchJob (shard) finds the fetch by its ID"]
    finish -->|"data"| apply["ApplyBlockCacheJob (shard)"]
    finish -->|"error"| fail["FailBlockCacheJob (shard)"]
    finish -->|"no data"| past["EofBlockCacheJob (shard): the server's file is shorter"]
    apply -->|"run the read again"| job
    fail -->|"reads through other handles run again"| job
    fail -->|"reads through the same handle"| error(["Reply with the error"])
    past -->|"read only what is before it, or ask again"| job
    past -->|"nothing is before it"| empty
```

- `FuseRead` schedules the job straight on the inode's shard, not on the main queue. So a
  read of cached data does not wait for changes of names or for the server.
- The answer with a block goes from the network read queue straight to the shard
  (`ResponseInFuseNetworkJob::NeedsMainQueue`): the main queue would only pass it on. That queue learns
  which requests were answered before it does anything else with the `RequestLog`
  (`ClientTaskScheduler::NoteAnsweredHere`), but is not woken for it. So a new server is not asked again
  for a block that came.
- The server does not learn which file of the client a block is for. The request has a fetch ID, and
  the shard keeps the file and the range under it (`CacheIndex::AddFetch`). The ID tells the shard, so the
  answer still goes there directly. An answer with an unknown ID, or a second one, is logged and
  dropped, and its packets go back to the pool.
- The read runs again, instead of using the block that came, because another block it needs
  may have been evicted meanwhile.
- If several blocks are missing, all are asked for at once (`FuseReadFileJob::RequestRest`). The read runs again as each
  comes.
- The request overtakes others if no change of the same file waits
  (`FuseNetworkJob::OvertakeOthers`). Otherwise it follows that change, so the server
  reads the new bytes.
- The packets of a block are copied into one buffer of the thread for the reply
  (`ReplyBufVec`): the kernel pins the memory of each piece separately, which took longer.
- The shard only finds the packets for a read of 64 KB or more. A reply queue copies them and
  replies (`ReadReplyJob`): the kernel sends the reads of one file several at a time, and one
  thread copying for all of them was the limit. The packets stay pinned until they are copied
  (`RangePin`), so a write or a truncate meanwhile does not change the reply, and they go back to
  their pool before the kernel has it.
- While a file is read in order (`ReadAhead::MinRun`), `TriggerPrefetch` asks for the next blocks too. `ReadAhead`
  tells how many. It asks for at least `ReadAhead::Step` blocks at a time: with one for each read,
  every request would wake all threads on its way, on both sides. The number grows with the blocks that arrive while the
  reader waits, not with the reader's progress: a lost packet holds the reader for a round trip or more, and
  `ApplyBlockCacheJob` asks for more meanwhile (`FetchAhead`), or the server would have nothing to send.
  Beyond 256 MB (`ReadAhead::MaxNear`) it is at most four times what the link holds, as more made reads slower.
- The pages of the kernel's page cache are made by the thread that reads, one of 4 KB after another, and this was the limit
  of a reader that goes through a file in order. So the client has the kernel read ahead on other threads: from
  `KernelWindow::MinRun` on, `FuseReadFileJob` takes the next parts of 4 MB from `KernelWindow`, up to 16 MB ahead,
  `KernelReadAheadJob` finds the path of the file on the main queue, and a thread of `KernelReadAhead` opens it in the
  client's own mount, calls `readahead()` and closes it. The kernel then sends reads as for any application. Their data
  comes the usual way, so writes and truncates meanwhile are in order with them.
  - The FUSE thread answers that open itself, with a handle of the application's `RemoteFileId`: the server does not hear
    of it. It refuses if the path leads to another file by now.
  - The client does not see reads of what the kernel has. One page at the start of each part is left out, and the kernel
    asks for it when the application gets there: then the next part follows.
- A small read (up to `BlockCache::MaxPartialRead`) out of order asks only for 32 KB from its
  start on (`BlockCache::GetNeeded`), not for a block of 128 KB. They go to the cache file, like the
  ranges the client wrote (`BlockCache::MergeBlock`). The second read that misses in the
  same block gets the rest of it, so many small reads in one place cost at most two round
  trips per block.
- The kernel counts reads through the page cache as background requests and sends only so many at once:
  256 (`FileSystem::FuseInit`), not its default of 12, or with a delay readers wait for the round trips of others.
- The client's own truncate leaves zeros after the new end, and they are not asked for. Whole blocks of them are `Zero`.
  In the block with the end, or in one written to since, `BlockCache` remembers from where on the gaps between the known
  ranges are zeros (`Written::zerosFrom`). The first read there puts them into the cache file
  (`BlockCache::StoreZeros`). A block that was on its way from the server is fetched again: it may be older.

### Directory listing

The kernel asks for a directory page by page (`RequestReadDirPlusJob`), and
`ResponseReadDirPlusJob` answers on the server's main queue.

- The page at offset 0 (`opendir`, `rewinddir`) watches the directory, then reads it, then
  keeps the sorted names with the open handle (`RemoteFileHandle::names`).
- Later pages take the names from there: an offset is a position among them. So a file
  created or removed meanwhile moves no other entry. A name whose file is gone is skipped.
- A page without kept names, as after a restart of the server, reads the directory again.
- The names go with the handle: when the directory is closed or the client is gone.
- Only the entries that are sent get a `Leaf`.
- The client keeps the attributes of the listed files (`ClientMetadata::UpdateAttributes`), as after a lookup, and answers
  the kernel's `getattr` itself: the server watches the directory and tells of changes. Not those of
  subdirectories, which are not watched yet, and not of a file the client has changed since it asked.
- The targets of symbolic links go in front of the entries, not in them, because the kernel gets the entries as they
  are. At most 64 KB per page; the client asks for the others (`RequestReadlinkJob`).

### A directory in advance

With the first name the application looks up in a directory the client does not know, the client also asks for
everything in it (`ClientDirectory::TakeNextPart`, `RequestDirectoryJob`). It does so once per metadata lifetime.
The first `opendir` does the same: this request goes first, then the open.

- A directory with more than 1000 entries or 256 KB comes in parts, in the order of the names. A lookup of a name the client
  does not know brings the next one, if none is on its way; otherwise the client asks for it when that one is here. So a
  program that needs one file gets 1000 names, not all. The request has the last name the client got, and with the last part
  the client knows all names. The parts begin anew if a name went from the client's tree meanwhile (`ClientDirectory::NotePart`).
- The server reads the names once and keeps those it has not sent (`UnsentNames`, for 8 directories). They may be old: it has
  watched the directory since before it read them, so the client hears of each change. Without them (another run of the server) it reads the
  directory again. Of more than 20000 entries it sends nothing: the names are read on its main queue.
- An `opendir` asks for the first part too, and the listing for the others (below). A walk through a tree wants a directory
  only as a whole.

- The client asks, the server does not send on its own: both messages leave together, so the answers come together too.
  The request is repeated after a lost connection like any other.
- `ResponseDirectoryJob` watches the directory, then reads it: from then on the server tells the client of every change in
  it (`ProcessInotifyEventJob`) until the client forgets it. It sends names, attributes and targets of links.
  It asks for them by the names in the open directory, for extended attributes with `listxattrat` (Linux 6.13; before that
  through `/proc/self/fd`): with a path the kernel walks all of it for each call.
  It does not touch what is mounted in the directory: that may be the client of this server, and both would wait for
  each other. Then the client does not take the names for all.
- `ResponseDirectoryInJob` puts them into the tree as a listing does (`TakeListed`) and then knows all names
  (`ClientDirectory::SetChildrenKnown`): it answers lookups, creates files and renames without waiting. A name the client is
  changing stays as the client has it, also if the change was made after the request.
- To create a file itself the client needs the directory's mode too: one with the set-group-ID bit gives new files its group.
  Changes of names drop the directory's times and links, but not the mode (`ClientMetadata::InvalidateTimes`), and the
  content of a directory brings it also if the client created files meanwhile (`NoteMode`).
- The kernel hears nothing of the entries and holds none. The client counts a lookup for each (`NoteServerLookup`) and
  gives it back when the entry was not used for the lifetime.

### A walk through a tree

`find`, `cp -r` or `ls -R` open one directory after another. `DirectoryReadAhead` (client, main queue) asks for the next ones
before they are opened, with the same `RequestDirectoryJob`.

- It begins when a directory is opened after its parent. A single `ls` asks for nothing more.
- The next directories are taken in the order of such a walk, sorted by path from the one opened last, then from the
  beginning.
- At first at most 8 are on their way or not opened yet. Each one that is opened doubles that, up to 128. With 20000
  entries in directories not opened yet it waits. After 5 s without an `opendir` it starts anew.
- `RequestOpenDirJob` and `ResponseDirectoryInJob` ask for the next (`RequestDirectoryJob::CreateAhead`), so the levels below
  follow as soon as their names are known.
- The answer also has the attributes of the directory itself. The server watches it by then, so they stay good like those of a file.
- The server does not read ahead what is mounted (the flag `ahead` in the request), for the reason above.

### Small files in a row

`cat *`, `cp -r` or `grep -r` read one small file after another. `FileReadAhead` (client, main queue) picks the files to
come, and the client fetches their data before they are opened.

- It begins when a file is opened to be read right after the one before it: in the order of the names, or of the inode
  numbers, by which `cp` sorts. If the files of several directories are read, it goes on into the next one, but not out
  of the directory that has all of them.
- At first 8 files are ahead. Each one that is opened doubles that, up to 128 files or 4 MB. An open of another file halves
  it, 5 s without an open end it. Only files of one block (128 KB) or less are fetched.
- `RequestOpenJob` gives the files to `ReadFileAheadJob` on their shards (`FuseNetworkJob::AddCacheJob`). It marks the block
  as on its way, unless it is there, and `RequestFileAheadJob` opens the file with an ID of its own (`AheadFileIdBit`) and asks
  for the block. An application that reads it meanwhile waits for the same answer.
- The file is closed when the answer is here (`RequestReleaseAheadJob`), not at once: the server reads on another
  thread, which would not find the handle.
- The data is kept, dropped and written to the cache file like any other.
- Files opened in no order, or by several threads: `WholeDirectories`. After 4 different small files of a directory its
  others of 128 KB or less are fetched in the order of the names (no further than the parts of the directory that are here), until 4 MB are on the way. An open of one that was not asked for
  brings the next ones, up to 4 MB again. No more than 32 are fetched for each file that was opened. At most 128 are asked for at
  once. `RequestReleaseAheadJob` notes that a file is here, or was in the cache already, and asks for the next.
  After 5 s without an open in the directory it starts anew.

### A listing the client answers

If the client knows all names in a directory (`ClientDirectory::ChildrenKnown`), it answers `opendir` and `readdirplus` itself.
A large one it lists as the parts come (`ClientDirectory::ListableUpTo`): the names up to the last part are all there.

- While the application reads them the client asks for the next parts, 2 at once, then 4, then 8
  (`TakePartsForListing`). Only the first request says after which name; the others go on where the server's last part ended
  (`UnsentNames::TakeRest`). The client checks that each part follows the one before.
- A page without a name to send waits (`ClientSession::ListingWait`, the request itself in `PendingRequests`). Each answer
  about a directory wakes the pages that wait, and they look again. If the directory is closed first they fail with `EINTR`.
- If a part does not follow, or something is mounted in it, the server goes on with the listing: its offsets are the same.

- `RequestOpenDirJob` sends the open with an ID the client chose and does not wait, as for a file. The server's handle is
  for an `fsync`, and for a listing the client cannot answer after all.
- `RequestReadDirPlusJob` takes the names when a listing begins (`FileHandle::names`), so an offset stays right while
  the directory changes. They have the order and the offsets of the server. Removed names are left out.
- An entry has the attributes a lookup would be answered with. Without them the kernel gets the name and the type,
  and the client asks for the whole directory again at the same time (`RequestDirectoryJob`), at most once a second. A directory
  with more entries than the server sends at once is then listed from new parts (`ClientDirectory::ListAgain`).
- The attributes of a subdirectory from a listing are good for a second (`ClientMetadata::GetListedStat`). What happens in it
  changes its times, and the server does not watch it until the client uses it.

### Someone else's change

The server tells of a change in a watched directory together with what the client would ask for next
(`SendNotifyInvalInodeJob`, `SendNotifyInvalEntryJob`): the attributes, whether there are extended ones, and the target
of a link. They are read when the message is written, not when the event came, so several events in a row
all bring the last state.

- The client drops what it had, data included, and keeps the new attributes (`NotifyInvalInodeJob`): the next `stat` is
  answered locally. It keeps them only if they are newer than all it did to the file itself (`IsStatusCurrent`): no
  write and no other request about the file is on its way, and the mtime is not older than that of its last write. Else
  it asks, as before.
- The server sends none while a write of the client to the file runs (`OwnChanges`), and none of a directory it does not
  watch, as the client would not hear of the next change there.
- A new name counts as a lookup, like an entry of a listing (`NoteServerLookup`).

### Local change: unlink

```mermaid
sequenceDiagram
    participant A as Application
    participant C as Client main queue
    participant J as Journal thread
    participant S as Server main queue
    A->>C: FuseUnlink schedules FlushTimesJob, then RequestUnlinkJob
    alt The client can tell the result
        C->>C: Remove the name from the tree
        C->>J: LogRequest adds the change
        C-->>A: Success
        par The journal
            J->>J: Write the change to the mapped file
        and The server
            C->>S: RequestUnlink
            S->>S: RequestLane runs it after the writes before it
            S-->>C: ResponseUnlink
            C->>J: RequestLog::Answered releases the record
        end
    else It cannot
        C->>S: RequestUnlink
        S->>S: RequestLane runs it after the writes before it
        S-->>C: ResponseUnlink
        C->>C: Remove the name from the tree
        C-->>A: The result
    end
```

- The client can tell the result if it knows the file and the directory
  (`LocalChanges::CanChange`, `FindChangeable`). The other cases in which a change waits
  for the server are in [status.md](status.md).
- The application waits neither for the journal nor for the server. A crash of the client may
  undo the last changes it was told of; only `fsync` protects from that. The journal keeps
  the order of the changes: none is written before those made earlier, so what is left after
  a crash is never a later change without an earlier one.
- `FlushTimesJob` goes first because the times of a file must reach it before its name goes.
- If the server refuses a change the application was told is done, `LocalChanges::Refuse`
  puts the client's tree right. `fsync` or `close` of the file and `fsync` of the directory
  report the error once. For an unlink, `ENOENT` is no error: the name is gone.

**What a write adds:**

- A file opened for writing only is written directly (`SetDirectWrites`): the kernel hands
  the data over without a copy in its page cache, and drops the pages other open files of
  the inode have read. Only with Linux 6.9 or later (`FuseInit`): an old kernel may keep a
  page that was read while the write went on.
- Such a write by anybody but root drops the set-user-ID and set-group-ID bits on the
  server (`ResponseWriteJob`): the kernel does so itself only for writes through its page
  cache.
- `FuseWriteBuf` waits on its FUSE thread for free packets and copies the data into them from
  libfuse's buffer. With direct writes not from a pipe (`FUSE_CAP_SPLICE_READ` is off): the
  kernel would copy their data into new pages for it, so nothing is saved. For a write
  through the page cache the pipe does save a copy (7 % faster with 1 MB writes), but one
  setting is for all files.
  They are the message, and the cache file is written from them too (`SharedPackets`).
- The client's disk gets the data once. `ApplyWriteToCacheJob` puts it into the cache file
  on the shard and then tells the journal where it is (`ChangeJournal::Place`). The journal
  only writes a short record with that place. If the cache file could not take all of it,
  the data goes into the journal.
- `RequestWriteJob` replies as soon as `ApplyWriteToCacheJob` is scheduled. A read runs on
  the same shard, after it, so it returns the new bytes. The packets are kept until the cache
  file has them: with a slow disk, writes wait for free packets.
- A record waits in the journal for the place of its data, and all later ones wait behind it.
- The data is read from the cache file again only when the write is sent once more, by this
  client or the next one (`ChangeJournal::GetWritten`, `JournalReplay`). See
  [Unconfirmed data in the cache file](#unconfirmed-data-in-the-cache-file).
- The main queue has its own size of the file (`ClientMetadata::GetSize`): it sees each write,
  truncate and answer first, while the `Leaf`'s size changes later, on the shard. The size in an answer
  counts only if it answers the newest change (`GetSizeAfter`): an `fsync` has later changes
  done and answered ahead of the answers to earlier ones.
- Past `--max-unsynced` the reply is held back (`UnsyncedChanges::AddWrite`) until the
  server has caught up (`TakeConfirmed`).
- A `copy_file_range` of up to 128 KB is such a write too if the client has all the bytes
  (`CopyCachedRangeJob`, on the shard of the file they come from): `ReadCopiedRangeJob` reads them into free packets on
  a disk queue, and `RequestWriteJob` goes on as with an application's write. The bytes travel, though the server has them,
  but the application does not wait, and the message can be repeated: a copy the server makes could take newer bytes the second
  time. For longer copies, and for bytes the client does not have, the server copies (`RequestCopyRangeJob`) and the
  application waits.
- The server runs writes on its four write queues, not on the main queue. Those to one file
  run one after another: the kernel lets only one at a time write a file through its page
  cache. Those to different files run at the same time (`RequestLane`). A write for which no single file is known, such
  as a copy, runs alone, and any other request waits for all writes before it.
- With `--direct-writes` the server writes large writes to the disk at once and keeps nothing
  of them in its page cache (`DirectWrites`). It chooses the way for each open file: from the
  packets (`O_DIRECT`), or, where the file system would copy the data for its checksums (btrfs
  unless the file has none, ZFS), through the page cache, then it waits for the disk and drops
  the pages. If the file system refuses `O_DIRECT`, it is not asked again for that file. They wait for the disk, so up to four of one
  file run at the same time. Each must begin where the ones before it end
  (`WrittenPlace`, `MayRunBeside`): then they do not overlap, and the answer to the last one has
  the right size of the file. All other writes to the file wait for them, and they for those.
  It takes writes of whole pages of 4 KB, from 64 KB on, in packets of 8 KB: the client ends the
  first packet after the fields then, so that the data begins in the next one
  (`RequestWriteJob::LayOut`).
- They may end in another order than they were made. The file gets the time of the latest that
  has ended (`DirectWrites::Finish`), so in the end that of the last one.
- When a write passes the end of a part of 8 MB, the server has the kernel begin to write that
  part to the disk (`NativeFile::StartWriteback`, on the writeback queue). Otherwise the `fsync` of a big file waits
  for all of it. A part that is overwritten later may be written twice.
- The answers still go out in the order of the requests, since the client takes one as a
  sign that all before it are done. An `fsync` gets those it needs at once.
- A write that ended before an earlier one is not noted as done (`RequestProgress`) until
  that one has ended too. After a crash of the server the client repeats both, in order.
- `ResponseWriteInJob` ends the write. If it failed after the application was told it
  succeeded, `ClientMetadata::NoteWriteFailed` keeps the error for `fsync` and `close`.

### fsync

```mermaid
sequenceDiagram
    participant A as Application
    participant C as Client main queue
    participant S as Server main queue
    participant D as Server disk queue
    A->>C: ScheduleFsync notes it in PendingSyncs and schedules RequestFsyncJob
    alt It overtakes (HurryChanges)
        C->>S: The waiting changes of the file, then RequestFsync, ahead of other messages
        S->>S: Take these changes out of the RequestLane
        S->>D: Run its writes ahead of their order
        D-->>S: Done
    else It keeps the common order
        C->>S: RequestFsync, after everything sent before
        S->>S: RequestLane finishes everything before it
    end
    S->>D: ResponseFsyncJob
    D->>D: Sync the file, then the directory it is in
    D-->>C: ResponseFsync
    C-->>A: An earlier write error, else the result of the sync
```

- `ScheduleFsync` runs on the FUSE thread. So the request can fail even if the main queue is
  blocked because the server is gone.
- Overtaking saves the wait for the data of other files. When an `fsync` of a file must keep
  the common order is listed in [status.md](status.md). It
  also does so when only its own changes wait: there is nothing to overtake.
- The server takes these changes out of the `RequestLane` from the last to the first (`TakeAll`). Behind one that is
  taken out a write thread would find the next, run it too early, and leave old bytes where both wrote.
- An `fsync` of a directory overtakes only if the server has done all requests about the
  directory. It never takes changes along.
- Changes other than writes that are taken along, such as a create or a setattr, run on the
  server's main queue.
- `ResponseFsyncInJob` asks `ClientMetadata::TakeWriteError` first: each handle that was open
  when a confirmed write failed reports that once, even if this sync succeeded.
- If the server is silent for `--server-timeout`, the housekeeper replies `EIO`
  (`ClientTaskScheduler::FailSyncsIfServerIsGone`). An answer that comes later is ignored.

### Session

```mermaid
flowchart TD
    start["The client starts (SessionRecovery::Start)"] --> hello
    lost["The server was started anew (IsLost, Restart, OnServerRestarted)"] --> hello
    hello["RequestHello: for the earlier client whose journal is next, else for this one"] --> notify["NotifySession: boot ID, done, begun, share"]
    notify --> boot{"Has the server's boot ID changed?"}
    boot -->|"yes"| report["ReportLostWrites"] --> replay
    boot -->|"no"| replay{"Is a replay pending?"}
    replay -->|"yes"| share{"Is the share that of the journal?"}
    share -->|"no"| kept["Share differs: journal kept, not sent"] --> next["Go on with the next earlier client, if any"]
    share -->|"yes"| all{"Are all its changes done?"}
    all -->|"yes"| drop["Delete that journal"] --> next
    all -->|"no"| batch["Send the next batch"] -->|"hear what is done"| hello
    next --> hello
    replay -->|"no"| owner["SetOwner: the journal takes the changes of this client"]
    owner --> held{"Were requests held back?"}
    held -->|"no"| normal(["Normal work"])
    held -->|"yes"| recover["Recover"] --> normal
```

- **Repeated hello:** every hello tells the server whose requests follow, and its answer
  tells what of them is done. So the client says hello after each batch, and once more for
  itself.
- **Requests are held back** during a replay and after a restart of the server. They are in
  the `RequestLog`, but not sent before `Recover`.
- **`Recover`** tells the server the files the client knows, the renames that were begun and
  the open files. Then it sends all unanswered requests again, marked as repeated. The server
  only answers those it has done already (`RequestProgress`).
- **Share differs:** the share stands for the exported directory and its computer. It is 0 if
  the server has forgotten the earlier client. The log tells where the journal is kept.
- **A journal of another version** is deleted when the client starts, and logged. It is not
  converted, so changes in it that the server does not have are lost.
- **A progress file of another version** (`RequestProgress`) is reset when the server starts,
  and logged. The server then does not know which requests of a client that is still mounted
  were done: when they are repeated they count as "may be done", as after a crash of its
  operating system. Journals of earlier clients are kept, but not sent: the server has
  forgotten those clients.
- **During a replay** a change the server refuses is only logged: the application that made
  it is gone.
- **Unmount:** the client process waits until the server has answered all changes. After 30 s
  without an answer it gives up: it syncs the journal to the disk and exits with code 1. The
  next client sends what is left.

## Durability of file writes

What becomes of a write the application was told succeeded, if one of these crashes:

| State of the write | Client process | Client OS | Server process | Server OS |
|---|---|---|---|---|
| Not in the journal yet, not answered | May be lost, with all changes made after it | Lost, unless the server had it already | Kept: sent again | As in the next row |
| Journaled, not answered | Kept: the next client sends it, if the share is the same and the server remembers the earlier client | Lost, unless the server had it already | Kept: sent again | Sent again, unless the server had noted it as done. Then it may be lost: `EIO` once |
| Answered | Kept | Kept | Kept: in the page cache of the server's system | May be lost: `EIO` once |
| `fsync` succeeded | Kept | Kept | Kept | Kept |

"`EIO` once" means: from `fsync` or `close`, for each handle that is open when the client
learns of the crash. The client learns it from the boot ID in `NotifySession`.

- **Writes that are not journaled:** those to an open file whose name is gone. They are
  confirmed all the same, so they are lost with the client process if the server did not get
  them. If the server process is started anew, such a file is lost, and its `fsync` fails.
- **If the journal cannot be written** (the disk is full), changes wait for the server until
  it has all that could not be written: nothing later goes into the journal before.
- **Past `--max-unsynced`** the application waits, so the write is not confirmed yet and the
  table does not hold for it. With `--max-unsynced=0K` every write waits for its answer.
- **Metadata:** answered changes of names and attributes that are lost in a crash of the
  server's OS are not reported. So a rename or an unlink needs `fsync` of the directory.
  `fsync` of a file also syncs the directory the file is in, which is enough for a new file,
  but not those above it, nor the one the file was moved from.
- **If the client process ends too,** by a crash or an unmount, nobody is left to report what
  a crash of the server's OS lost. A replay also skips what the server had noted as done,
  without looking whether it is on the disk.

### Unconfirmed data in the cache file

Until the server has answered a write, its cache file may have the only copy. So:

- **The file stays** as long as a record needs it, also if the cache drops its data or the
  file is deleted: `BlockCache` and each record hold the `CacheFile`, and the last of them
  deletes it. The cache goes on with a new one. At its start the client keeps the files that
  journals of earlier clients need (`FileCache::RemoveLeftovers`).
- **Its space is not freed:** `BlockCache::GetFirstFreeable` leaves out blocks with a write
  that is not answered. They are at most as much as `--max-unsynced`, or what one write takes.
- **Only writes of the client change the bytes.** What the server sent fills the gaps between
  them. If the cache does not know the gaps any more, it does not go to that block at all
  (`BlockCache::MayStoreFetched`).
- **A later write may go over an earlier one.** Then the earlier one is sent again with the
  newer bytes. That is right, since the later one follows it. If the client crashed before
  the journal had the later one, the server may get its bytes, or a part of them, without the
  changes made between the two, as after a crash with local files that were not synced.
- **If the file is gone** when the next client starts, or too short, the write is not sent, and
  the log tells. If it cannot be read when a write is sent again, the server is made to refuse
  that write with `EIO` (`RequestWriteJob::Repeat`): `fsync` or `close` report it.

The states are kept by
[ChangeJournal](../SimpleNetworkProtocol/ProtocolClient/include/ChangeJournal.hpp) and
[RequestProgress](../SimpleNetworkProtocol/ProtocolServer/include/RequestProgress.hpp);
[NotifySessionJob](../SimpleNetworkProtocol/ProtocolClient/src/FileSystem/NotifySessionJob.cpp)
reports what may be lost. Some of the cases are tested in
[ServerRestartTest](../SimpleNetworkProtocol/test/ServerRestartTest.cpp) and
[ClientCrashTest](../SimpleNetworkProtocol/test/ClientCrashTest.cpp).

### Suspected: a lost write that fsync does not report

**Found by reading the code, not reproduced.** After a crash of the server's OS a later
`fsync` may succeed although data written before is missing:

- **The file was closed before the client learned of the crash.** The loss is noted for the
  file, but a handle opened later reports only what fails after its own open
  ([RequestOpenJob](../SimpleNetworkProtocol/ProtocolClient/src/FileSystem/RequestOpenFileJob.cpp)).
  Only the log tells.
- **The client had dropped the file's metadata.** `FileTree::DropUnusedLeaves` keeps a file
  with writes on their way, but not one with answered writes that no `fsync` covered
  ([FileTree](../SimpleNetworkProtocol/FileSystemCommon/src/FileTree.cpp)). Then
  `ReportLostWrites` does not find the file, not even for a handle opened since, and the log
  tells nothing. The file must have been unused for `--cache-lifetime` with its data still
  not on the server's disk, which is unlikely with the default of 30 minutes.

An application that calls `fsync` before it closes the file is not affected.

## Key abstractions

"Any" means that any thread may use it.

### Jobs and schedulers

| Class | Role | Queue | Header |
|---|---|---|---|
| `Job` | Base of all jobs. `Accept` hands it to the right queue | - | `ProtocolCommon/include/Job.hpp` |
| `TaskQueue` | One thread and its jobs | - | `ProtocolCommon/include/Queue.hpp` |
| `TaskSchedulerBase` | The queues both sides have | Any | `ProtocolCommon/include/TaskScheduler.hpp` |
| `ClientTaskScheduler` | Adds the client's jobs and the housekeeper; owns `RequestLog` and `SessionRecovery` | Any | `ProtocolClient/include/ClientTaskScheduler.hpp` |
| `ServerTaskScheduler` | Adds the server's jobs, the write queues, the writeback queue and the inotify queue; owns `RequestLane` and `RequestProgress` | Any | `ProtocolServer/include/ServerTaskScheduler.hpp` |
| `FuseNetworkJob` | Client: a FUSE request. Answers it, sends a message to the server, or both | Main | `ProtocolClient/include/FileSystem/FuseNetworkJob.hpp` |
| `ResponseFuseNetworkJob` | Server: does a request and writes the answer | Main | `ProtocolServer/include/FileSystem/ResponseFuseNetworkJob.hpp` |
| `ResponseDiskJob` | Server: the same for a request that may block on the disk | Disk, or a write queue if it changes files | `ProtocolServer/include/FileSystem/ResponseDiskJob.hpp` |
| `ResponseInFuseNetworkJob` | Client: applies a message of the server | Main | `ProtocolClient/include/FileSystem/ResponseInFuseNetworkJob.hpp` |
| `ReadReplyJob` | Client: replies to a large read with data in memory | Reply | `ProtocolClient/include/FileSystem/FileCache/ReadReplyJob.hpp` |
| `CacheTreeJob` | Works on the cached data of one file | The inode's `cacheTreeQueue` shard | `ProtocolCommon/include/FileSystem/FileCache/CacheTreeJob.hpp` |
| `DiskJob` | Reads or writes a file | Disk | `ProtocolCommon/include/DiskJob.hpp` |
| `MessageTypeReadJob` | Takes a message from the connection and makes the job for it; one subclass per side | Network read | `ProtocolCommon/include/MessageTypeReadJob.hpp` |
| `SendMessageJob` | Gives a message to the connection, at once | The queue that made the message | `ProtocolCommon/include/SendMessageJob.hpp` |

### Tree and cache

| Class | Role | Queue | Header |
|---|---|---|---|
| `FileTree` | The files one side knows; holds `CacheIndex`, `ServerFiles` and `ClientSession` | Main | `FileSystemCommon/include/FileTree.hpp` |
| `Leaf` | A file or directory in the tree: names, children, who refers to it | Main | `FileSystemCommon/include/Leaf.hpp` |
| `ClientMetadata` | Client: a file's attributes and the own changes the server has not confirmed | Main | `FileSystemCommon/include/ClientMetadata.hpp` |
| `ClientDirectory` | Client: which names a directory has and has not, and when the client asked | Main | `FileSystemCommon/include/ClientDirectory.hpp` |
| `ClientSession` | Client: requests on their way, open files, unsynced changes | Main | `FileSystemCommon/include/ClientSession.hpp` |
| `DirectoryReadAhead` | Client: which directories to ask for while an application walks through a tree | Main | `FileSystemCommon/include/DirectoryReadAhead.hpp` |
| `FileReadAhead` | Client: which small files to fetch while an application reads one after another | Main | `FileSystemCommon/include/FileReadAhead.hpp` |
| `UnsentNames` | Server: names in large directories the client got only the first parts of | Main | `FileSystemCommon/include/UnsentNames.hpp` |
| `WholeDirectories` | Part of it: directories whose files are read in no order | Main | `FileSystemCommon/include/WholeDirectories.hpp` |
| `ServerFiles` | Server: which file a `Leaf` is, the IDs given to the client, what the client holds. The open handles hold the names of directories being listed | Main | `FileSystemCommon/include/ServerFiles.hpp` |
| `ServerFileState` | Server: the device and inode of one file, its open handles and listings, its watch | Main | `FileSystemCommon/include/ServerFileState.hpp` |
| `BlockCache` | Client: the data of one file, in memory, in the cache file and on its way | Shard | `FileSystemCommon/include/BlockCache.hpp` |
| `BlockFetches` | Part of `BlockCache`: the blocks on their way and the reads that wait | Shard | `FileSystemCommon/include/BlockFetches.hpp` |
| `ReadAhead` | Part of `BlockCache`: how far ahead of the reader to fetch | Shard | `FileSystemCommon/include/ReadAhead.hpp` |
| `DiskBlocks` | Part of `BlockCache`: the space in the cache file and who uses it | Shard | `FileSystemCommon/include/DiskBlocks.hpp` |
| `PiecesStatus` | Part of `BlockCache`: the status of each block, kept as ranges, so that a sparse file of any size costs little | Shard | `FileSystemCommon/include/PiecesStatus.hpp` |
| `CacheIndex` | Client: which files have cached data, the limits, and what to evict | Shard; the limits any | `FileSystemCommon/include/CacheIndex.hpp` |
| `CacheFile` | Client: the name of a cache file, deleted with the last that needs it | Any | `FileSystemCommon/include/FileCache/CacheFile.hpp` |
| `FileCache` | Client: keeps the cache files open, at most about 100 | Any | `FileSystemCommon/include/FileCache/FileCache.hpp` |

### Client

| Class | Role | Queue | Header |
|---|---|---|---|
| `FileSystem` | FUSE daemon: mounts the given directory and runs the FUSE threads | - | `FileSystemClient/include/FileSystem.hpp` |
| `RemoteFileSystem` | Its operations: each makes a job | FUSE threads | `ProtocolClient/include/FileSystem/RemoteFileSystem.hpp` |
| `FuseNotifier` | Tells the kernel what to drop from its caches | Own thread; any may queue | `FileSystemClient/include/FuseNotifier.hpp` |
| `KernelReadAhead` | Has the kernel read parts of files before the application asks | Own threads; any may queue | `FileSystemClient/include/KernelReadAhead.hpp` |
| `KernelWindow` | Part of `ReadAhead`: which parts | Shard | `FileSystemCommon/include/KernelWindow.hpp` |
| `LocalChanges` | Changes of names and attributes made in the client's tree, without waiting | Main | `ProtocolClient/include/LocalChanges.hpp` |
| `RequestLog` | The requests the server has not answered, to send them again | Main | `ProtocolClient/include/RequestLog.hpp` |
| `WaitingRequest` | A request of the kernel without a reply yet. Destroyed with it, it replies `EIO` | That of its owner | `FileSystemClient/include/WaitingRequest.hpp` |
| `PendingRequests` | The requests of the kernel that wait for the server, by request ID. Those left when the client ends get `EIO` | Main | `FileSystemClient/include/PendingRequests.hpp` |
| `ChangeJournal` | The confirmed changes the server has not answered, in files that outlive the process | Main adds, own thread writes | `ProtocolClient/include/ChangeJournal.hpp` |
| `JournalSegments` | Part of `ChangeJournal`: the files it writes and the records in them | Journal's thread | `ProtocolClient/include/JournalSegments.hpp` |
| `UnfinishedChanges` | Part of `ChangeJournal`: reads what earlier clients left | Main | `ProtocolClient/include/UnfinishedChanges.hpp` |
| `JournalFormat` | The layout of the journal's files and its version (`Magic`) | - | `ProtocolClient/include/JournalFormat.hpp` |
| `JournalContext` | What a server that never heard of the client must be told before a change | Main | `ProtocolClient/include/JournalContext.hpp` |
| `SessionRecovery` | How a session begins: what a server started anew is told, and the changes an earlier client left in the journal | Main | `ProtocolClient/include/SessionRecovery.hpp` |

### Server

| Class | Role | Queue | Header |
|---|---|---|---|
| `RequestLane` | Keeps the order of the client's requests and of the answers, while writes to different files, and those of one file that bypass the page cache, run at the same time | Main; the write queues take its writes | `ProtocolServer/include/RequestLane.hpp` |
| `RequestProgress` | Which requests were done, in a file that outlives the process | Any | `ProtocolServer/include/RequestProgress.hpp` |
| `InotifyWatcher` | Watches the directories the client uses | Inotify | `FileSystemServer/include/InotifyWatcher.hpp` |

### Transport

| Class | Role | Thread | Header |
|---|---|---|---|
| `IConnection` | What the application sees of the transport | Any | `SimpleNetworkProtocolLib/include/IConnection.hpp` |
| `FastTransportContext` | Owns the connections, the sockets and the transport threads | Any | `SimpleNetworkProtocolLib/include/FastTransportProtocol.hpp` |
| `IncomingSyns` | Part of `FastTransportContext`: the SYNs that wait for `Accept`, limited in number and age | The receiver adds, the thread in `Accept` takes | `SimpleNetworkProtocolLib/include/IncomingSyns.hpp` |
| `Connection` | State machine of one connection, with the three queues below | `SendThread`, the receiver | `SimpleNetworkProtocolLib/include/Connection.hpp` |
| `SendQueue` | Messages and packets that wait to be sent | `SendThread` | `SimpleNetworkProtocolLib/include/SendQueue.hpp` |
| `InFlightQueue` | Packets sent and not acknowledged. Also keeps them in the order of sending, so that only the oldest are checked for loss | `SendThread`; acknowledgements come from the receiver | `SimpleNetworkProtocolLib/include/InFlightQueue.hpp` |
| `RecvQueue` | Puts received packets in order, but hands over whole answers to reads ahead of a gap; its window follows the packets given back, up to `--network-memory` | The receiver | `SimpleNetworkProtocolLib/include/RecvQueue.hpp` |
| `SpeedController` | Congestion control after BBR: how many packets may go now, and which are lost | `SendThread` | `SimpleNetworkProtocolLib/include/SpeedController.hpp` |
| `SendSignal` | What `SendThread` waits for: packets to send at once, acknowledgements once in an interval | Any thread notifies, `SendThread` waits | `SimpleNetworkProtocolLib/include/SendSignal.hpp` |
| `UDPQueue` | The sockets and their threads | `SendThread`, the receiver | `SimpleNetworkProtocolLib/include/UDPQueue.hpp` |
| `SendErrors` | Part of `UDPQueue`: when to log that sending fails, and that it works again | `WriteThread` x4, `SendThread` | `SimpleNetworkProtocolLib/include/SendErrors.hpp` |
| `ReceiveDrops` | Part of `UDPQueue`: when to log that the kernel dropped packets because the receive buffer of a socket was full. Once a second it is told the counters of the sockets, so the threads that receive do nothing for it | `RecvThread` | `SimpleNetworkProtocolLib/include/ReceiveDrops.hpp` |
| `MessageWriter`, `MessageReader` | `<<` and `>>` over the packets of a message. Reading past the end gives zeros and sets `IsBad` | The job that has it | `SimpleNetworkProtocolLib/include/MessageWriter.hpp`, `MessageReader.hpp` |

### Packets and basics

| Class | Role | Thread | Header |
|---|---|---|---|
| `IPacket` | The unit of the network: header (type, connection IDs, sequence and acknowledgement numbers) and payload | One holder at a time | `Packet/include/IPacket.hpp` |
| `DirectWrites` | Large writes of one open file on the server that go to the disk at once, not kept in its page cache | Any; it locks | `FileSystemCommon/include/DirectWrites.hpp` |
| `ConnectionLog` | With `--log-connection=10s` a line in the log each 10 s: speed, loss, round trip, and the share of time the sender waited for data, for the window of the receiver or for the speed of the link | `SendThread` | `SimpleNetworkProtocolLib/include/ConnectionLog.hpp` |
| `PacketPools` | The packets an application gives its connection, created at start; the programs take `--network-memory` for them | At start | `SimpleNetworkProtocolLib/include/PacketPools.hpp` |
| `SendPool` | The free packets for what the application sends | Any | `Packet/include/SendPool.hpp` |
| `FreePackets` | Free packets, the last used first; gives back the memory of those nobody needed for a minute. In `SendPool` and `UDPQueue` | Any, `ReleaseUnused`: `RecvThread` | `Packet/include/FreePackets.hpp` |
| `PacketMemory` | The memory of the packets created together; which of its pages the system may take | Any, each packet by one | `SimpleNetworkProtocolLib/include/PacketMemory.hpp` |
| `Sealer`, `Opener` | Compress (LZ4) and encrypt (AES-GCM) data in one pass, frame by frame, and the reverse. `SealedConnection` uses them | Each thread has its own | `PacketSealer/include/Sealer.hpp`, `Opener.hpp` |
| `FrameCipher` | AES-GCM for the frames of one message. Writes large parts past the CPU's cache on x86 (`StreamCopy`), as nobody reads them soon | One for each message | `PacketSealer/include/FrameCipher.hpp`, `StreamCopy.hpp` |
| `KeyChain`, `SentKeys`, `ReceivedKeys` | The keys of one session in one direction, one from the other, a new one every 2^22 frames. `SentKeys` also gives the frames their numbers, `ReceivedKeys` checks them (`ReplayWindow`) | `SentKeys` any, `ReceivedKeys` the network read queue | `PacketSealer/include/SessionKeys.hpp` |
| `FrameKey` | One key with the contexts of OpenSSL that have it. Wiped with the last message that needs it | Any | `PacketSealer/include/FrameKey.hpp` |
| `SealedConnection` | An `IConnection` that encrypts what goes through another one (`--key-file`) | Any thread sends; one receives | `SimpleNetworkProtocolLib/include/SealedConnection.hpp` |
| `CompressionRule` | Decides whether `SealedConnection` compresses (`--compression=auto`) | Any thread | `SimpleNetworkProtocolLib/include/CompressionRule.hpp` |
| `Handshake`, `KeyRing` | A new secret for each session (X25519) between two programs that have a key in common, and the file with such keys. `Connection` uses them | One; `Connection` locks it | `PacketSealer/include/Handshake.hpp`, `KeyRing.hpp` |
| `ReplayWindow` | Which frames came already | One | `PacketSealer/include/ReplayWindow.hpp` |
| `OrderedLane` | Passes on the results of several threads in the order the work was given out | Any | `SimpleNetworkProtocolLib/include/OrderedLane.hpp` |
| `WorkerPool` | A few threads for short work, here to seal and open messages | Any | `SimpleNetworkProtocolLib/include/WorkerPool.hpp` |
| `SharedPackets` | Packets of a message whose data is needed for more than sending it | Any | `Packet/include/SharedPackets.hpp` |
| `MultiList` | List of chunks of 32 elements, for handing over packets: whole chunks change lists, and only at the ends of what is moved up to a chunk is moved one by one. Its chunks come from `NodeAllocator`: each thread keeps those it freed | One holder at a time | `LockedList/include/MultiList.hpp` |
| `LockedList` | `MultiList` with a mutex and a condition variable | Any | `LockedList/include/LockedList.hpp` |
| `LOGGER`, `TRACE_LOGGER` | Lines with a timestamp on stdout, written whole (`std::osyncstream`). `TRACE_LOGGER` is on in Debug builds; `SNP_TRACE=0` or `1` overrides that | Any | `Logger/include/Logger.hpp` |

## Design decisions

"Rationale not recorded" means that neither the code nor the documents give a reason.

| Decision | Reason | Source |
|---|---|---|
| Changes are confirmed before the server has them | A file operation is mostly waiting for the server | [SKILL.md, Goal](../.claude/skills/architecture/SKILL.md#goal); "Decided by the user" in [status.md](status.md) |
| The cache is a working set, not a copy of the export | The export usually holds far more files than the client needs | The same |
| If a file changed on both sides, the ranges the client wrote win | A change the client has confirmed must not get lost | [SKILL.md, Goal](../.claude/skills/architecture/SKILL.md#goal); "Decided by the user (2026-12-24)" in [status.md](status.md) |
| State belongs to one queue | It needs no lock | [Threads and queues](#threads-and-queues); [SKILL.md, Threads](../.claude/skills/architecture/SKILL.md#extensibility-questions) |
| The journal is a mapped file, not synced per change | A record survives a crash of the client once it is copied. To survive one of the system is what `fsync` is for | [ChangeJournal](../SimpleNetworkProtocol/ProtocolClient/include/ChangeJournal.hpp); [status.md](status.md) |
| The journal refers to the data of a write in the cache file | It is there anyway, and as safe as in the journal: a second copy costs disk and memory bandwidth | [Unconfirmed data in the cache file](#unconfirmed-data-in-the-cache-file) |
| Only `fsync` waits (the user's decision, 2026-12-28) | A write need not wait for a disk to be read back right. A crash of the client may take the last changes, as one of the system does with local files | [What a write adds](#local-change-unlink) |
| The journal has its own thread | On a slow disk the copy may take seconds | [ChangeJournal](../SimpleNetworkProtocol/ProtocolClient/include/ChangeJournal.hpp) |
| Changes keep one common order | The recovery relies on it | [RequestOrder](../SimpleNetworkProtocol/FileSystemCommon/include/RequestOrder.hpp) |
| The server writes files on threads of their own, one file on one of them unless its writes go to the disk at once | The disk may be slow, and the main queue must not wait for it. Writing one file from several threads gains nothing through the page cache: the kernel locks it. If each write waits for the disk (`--direct-writes`) it does | [RequestLane](../SimpleNetworkProtocol/ProtocolServer/include/RequestLane.hpp) |
| A journal for another share, or of a client the server has forgotten, is kept but not sent | Changes made twice, or in another directory, could destroy files | [ResponseHelloJob](../SimpleNetworkProtocol/ProtocolServer/src/FileSystem/ResponseHelloJob.cpp) |
| Kernel notifications have their own thread | The kernel may block them until a job queue has sent a reply | [FuseNotifier](../SimpleNetworkProtocol/FileSystemClient/include/FuseNotifier.hpp) |
| The client opens its own files to fill the page cache, instead of putting the data there (`fuse_lowlevel_notify_store`) | That call overwrites what an application has just written and the client does not know of yet: writes were lost. It also waits for pages that are being read, and a client killed meanwhile never ended | [KernelReadAhead](../SimpleNetworkProtocol/FileSystemClient/include/KernelReadAhead.hpp) |
| The kernel's writeback cache is off | With it the kernel ignores the size the server reports. It was also slower: 225 s against 183 s | `FuseInit` in [FileSystem](../SimpleNetworkProtocol/FileSystemClient/src/FileSystem.cpp); [SKILL.md, Measuring](../.claude/skills/architecture/SKILL.md#measuring) |
| Only write-only files are written directly | Nobody reads through them. A file open for reading too gains from the page cache, and may be mapped | [DirectWrites](../SimpleNetworkProtocol/ProtocolClient/include/FileSystem/DirectWrites.hpp) |
| Congestion control follows BBR | Lost packets alone must not slow it down: a radio link loses some at any speed. Only what a round loses beyond the least of the last rounds counts, the start goes on while the speed grows, and begins again if it grows later. Several connections share a link about evenly: a slower one may have relatively more on its way, each empties its part of the queue after it has tried for more, and soon forgets a speed that it no longer reaches | [SpeedController](../SimpleNetworkProtocol/SimpleNetworkProtocolLib/include/SpeedController.hpp) |
| Packet numbers have 64 bits inside and 32 in the packet | A connection must not stop after 2^32 packets. The wire format stays, and 300 acknowledgements still fit into a packet | [PacketNumber](../SimpleNetworkProtocol/Packet/include/PacketNumber.hpp) |
| Only the answers to reads may come in another order | A lost packet held back all reads for a round trip or more, though they do not depend on each other. Other answers change the tree or the journal, or tell of an error an `fsync` must see | "Receiving" in [Data path](#data-path), `IsAnswerForAnyOrder` in [ResponseDiskJob](../SimpleNetworkProtocol/ProtocolServer/include/FileSystem/ResponseDiskJob.hpp) |
| Only `SYN` and `SYN-ACK` are filled up to the full size | The rest was up to 19 % of the traffic. But a wrong `--packet-size` must be found before the first request, not by a read that hangs | `GetDatagram` in [Socket](../SimpleNetworkProtocol/SimpleNetworkProtocolLib/include/Socket.hpp) |
| Custom UDP instead of TCP or QUIC | Rationale not recorded | - |
| The server connects, the client accepts | Rationale not recorded | - |
| A FUSE daemon instead of a kernel module | Rationale not recorded | - |
| Packets are created only at start | Rationale not recorded | The rule: "File data and packets" in [status.md](status.md) |
| Their memory comes when it is first used, and goes back after a minute | The pools are made for the worst link; most use a small part of them | [Packets and memory](performance.md) |

## Known limitations

Only the lasting ones. The gaps that change as work goes on are in
[status.md](status.md).

- It runs only on Linux.
- One server process serves one client.
- There is no protocol version, and without `--key-file` no encryption and no authentication.
- Messages carry raw structs such as `FileTree::ServerForget` and `fuse_direntplus`, so both sides
  must be builds with the same layout of these.
- After a restart the server must have the same address and port.
- The cached data does not survive a restart of the client.

## Build

CMake builds three executables:

- `SimpleNetworkProtocolServer`
- `SimpleNetworkProtocolClient`
- `SimpleNetworkProtocolTest`, if `ENABLE_TESTS` is on. It links the modules of both sides.

The reference toolchain is the Docker image defined in
[clang-tidy-docker/Dockerfile](../clang-tidy-docker/Dockerfile). The commands, the CMake
options and the arguments of the executables are in the [README](../README.md).
