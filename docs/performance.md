# Performance

What was measured, how, and on what. Numbers of different machines or days do not compare: the
same commit differs by 10 % and more from one day to another. To judge a change, measure both
versions in one run (`COMPARE`).

## How to run

```bash
SimpleNetworkProtocol/bench/run.sh                    # 5 rounds of all tests, packets of 1300 bytes
SimpleNetworkProtocol/bench/run.sh --packet-size 8K
SimpleNetworkProtocol/bench/run.sh --tests read,write --rounds 3

# Against another commit. Its binaries can lie anywhere; they are measured in turn with these.
COMPARE="41b12c7=/path/to/its/binaries" SimpleNetworkProtocol/bench/run.sh

# The server's files and both caches on a disk, in folders that are deleted afterwards.
SHARE_DIR=/a/folder SimpleNetworkProtocol/bench/run.sh --packet-size 8K --tests write --server-options=--direct-writes
```

`run.sh` builds the server and the client (RelWithDebInfo, no sanitizers, no tests) in
`SimpleNetworkProtocol/build-bench`, whose binaries can be kept for `COMPARE`, and the image
`snp-bench-image`. `bench.py` runs in a privileged container: it mounts FUSE and tmpfs, and
counts the memory traffic. Nothing else should run meanwhile, and 8 GB of memory must be free. One
version takes about 20 s per round.

Server and client run on one machine and talk over `127.0.0.1`. (For a network with delay and loss see "Over a slow link".) The exported files and both cache
folders are on tmpfs with huge pages (`huge=always`; for small files and the cache of random reads with
normal ones), so neither a disk nor a network limits
them, but they share the CPU and the memory. Each test starts with a new server and client. The
result is the median of the rounds, with the lowest and the highest value.

| Test | What it does |
|---|---|
| Read, `O_DIRECT` | `dd bs=1M iflag=direct` of a file of 1 GB. The client's cache is empty |
| The same again | The same file once more: with 512 MB of cache in memory (500 MB before `543eac6`, 13 MB in `41b12c7`) a half comes from there, the rest from the cache file |
| Read through the kernel's page cache | `dd bs=1M` of another file of 1 GB |
| Write + `fsync` | `dd bs=1M conv=fsync` of 1 GB into a new file |
| Write, `O_DIRECT` + `fsync` | The same with `oflag=direct`, since 2026-12-31 |
| Create files of 4 KB | 10,000 new files in one folder, one after another, until the last `close`. The server may still write the last ones |
| Random reads | 16 processes, 400 reads of 4 KB each, all in different blocks of 128 KB |
| Through the connection, MB/s | Payload that `Connection` received for the first time, both directions: compressed and encrypted, without what came twice. It is summed up from the lines of `--log-connection=1s` |
| On the network, MB/s; network bytes per byte | What went over `lo` in the same time, both directions with headers, acknowledgements and what was sent again. MB/s alone are bytes of the file: with compression fewer are sent |
| RAM bytes per byte | Read and written by the whole machine, without what it does when idle, per byte of the file; then each of the two alone. Counters of the memory controller, only on the CPU below |

### Over a slow link

```bash
SimpleNetworkProtocol/bench/run.sh link                    # read and write: 10 Gbit/s, 100 ms, 2 % loss each way, 3 rounds
SimpleNetworkProtocol/bench/run.sh link --rtt 50 --loss 0 --packet-size 8K --tests share-read,share-write
SimpleNetworkProtocol/bench/run.sh link --rate 1 --rtt 20 --loss 0 --tests tcp-first,tcp-late
```

Also on one machine, but server and client have a network namespace each, and `netem` between them delays and drops the packets.
At most two round trips of packets are in the link, those that wait included (`link.py`, `make_link`). `COMPARE` works as above,
`SHARE_DIR` does not. All files are on tmpfs, the client has `--cache-size=1G`. Up to `b787b63` it also had `--cache-memory=256M`, see "Mistakes when measuring".

| Test | What it does |
|---|---|
| `read`, `write` | `dd bs=1M` of one file of 1 GB, `O_DIRECT` or with `fsync`, the start of the transfer included. What was written is compared |
| `share-read`, `share-write` | Two servers with a client each use the same link for 12 s, the second begins 4 s later: which part of the link it gets |
| `tcp-first`, `tcp-late` | A write beside one TCP connection (`iperf3`) in the same direction for 16 s, which begins 1 s earlier or later: which part TCP gets in its second half |

Entries before 2027-01-02 that mention `netem` were made with scripts that are not in the repository. They did the same, but not each with these
settings, so measure the older version again (`COMPARE`) instead of comparing with their numbers.

## Results

### Machine

| | |
|---|---|
| CPU | AMD Ryzen 5 3600 (Zen 2), 6 cores, 12 threads, two L3 caches of 16 MB, governor `powersave`, `balance_performance` (`amd-pstate-epp`) |
| Memory | 32 GB DDR4-3200, gives 33-35 GB/s at most |
| Disk | Samsung 970 EVO Plus 1 TB (NVMe), btrfs with checksums and `compress=zstd:1` |
| System | Fedora 44, Linux 7.3.11-200.fc44, Docker 29.10.2 |
| Socket buffers | At first 4 MB (`net.core.rmem_max`, `wmem_max`): `sysctl.conf` was not applied. On 2026-12-31 it is: 80 MB, of which the programs ask for 10. Which entries had it was not noted |
| Build | clang 23.1.8, libstdc++ 16.2.1, libfuse 3.18.3, in `clang-tidy-image` (Fedora 45) |

### 2026-12-29, packets of 1300 bytes

`41b12c7` is `master` before pull request 112, `edbb236` is that pull request, and `60d7a60` adds
data that begins at a page. 5 rounds.

| Test | 41b12c7 | edbb236 | 60d7a60 |
|---|---|---|---|
| Read, O_DIRECT, MB/s | 1126 (1106-1257) | 2215 (2174-2244) | 2197 (2136-2231) |
| Read, O_DIRECT, RAM bytes per byte | 21.3 (21.1-21.5) | 13.4 (13.0-14.0) | 13.7 (13.1-14.2) |
| The same again, from the client's cache, MB/s | 10367 (9931-10734) | 8712 (8680-8939) | 8903 (8757-8988) |
| The same again, from the client's cache, RAM bytes per byte | 1.6 (1.5-1.6) | 1.7 (1.6-1.8) | 1.7 (1.6-1.8) |
| Read through the kernel's page cache, MB/s | 821 (820-837) | 1529 (1498-1541) | 1527 (1506-1570) |
| Read through the kernel's page cache, RAM bytes per byte | 28.1 (27.1-28.5) | 18.9 (18.8-19.5) | 19.1 (18.5-19.9) |
| Write + fsync, MB/s | 766 (758-771) | 1499 (1487-1509) | 1478 (1384-1481) |
| Write + fsync, RAM bytes per byte | 27.8 (27.2-27.9) | 17.3 (17.1-17.7) | 17.7 (17.6-19.2) |

**Reading a file again from the client's cache with `O_DIRECT` is slower than in `master`**, because
of the 500 MB of `--cache-memory`. The kernel hands out the pages of the cache file faster than the
client gathers packets of 1300 bytes from its memory. Medians of 5, `3126a86`:

| | Read again, `O_DIRECT`, MB/s | First read, MB/s |
|---|---|---|
| `41b12c7` | 10,253 (9057-10,534) | 1124 |
| `3126a86`, 500 MB in memory | 8426 (8190-8923) | 2230 |
| `--cache-memory=16M` | 10,957 (10,367-11,562) | 1857 |
| `--cache-memory=2000M`: all of the file | 7593 (7494-7671) | 2456 |

Through the page cache reading again is the same everywhere, about 2300 MB/s. The memory pays off when
the kernel does not hold the cache file any more, and for a first read.

### 2026-12-29, small files and random reads

`8681a5c` measures these on tmpfs with normal pages. 5 rounds.

| Test | Packets | 41b12c7 | edbb236 | 8681a5c |
|---|---|---|---|---|
| Create files of 4 KB, files/s | 1300 | 3823 (3731-3882) | 5022 (4896-5179) | 5123 (4958-5167) |
| | 8 KB | | 5061 (4966-5247) | 5128 (4975-5214) |
| Random reads of 4 KB, 16 processes, reads/s | 1300 | 9579 (9251-9641) | 17649 (17394-18054) | 17631 (17390-17651) |
| | 8 KB | | 20512 (20283-20749) | 20661 (20313-20883) |

With all of it on the NVMe disk (btrfs), 10,000 files, two runs: `41b12c7` 3495 and 3487, `3126a86`
5237 and 5205 files/s.

The first version of this test used huge pages here too and said 1085 files/s for `41b12c7` and 912
for `edbb236`, a slowdown where there is a gain. Each file took 2 MB, which the kernel cleared and,
once the space ran out, split again.

### 2026-12-30, random reads by many threads with a delay of 100 ms

Reads of 4 KB in a file of 256 MB that is not in the cache, client and server in one container, `lo` with `netem`, one run each.
The kernel sent at most 12 of them at once (`max_background`), now 256:

| | 12 at once | 256 at once | 12, 2 % loss each way | 256, 2 % loss |
|---|---|---|---|---|
| 1000 reads, 16 threads | 8.1 s | 6.2 s | 13.9 s | 8.6 s |
| 3000 reads, 64 threads | 13.2 s | 4.2 s | 18.5 s | 8.8 s |

NFS 4.2 took 6.2 s for the first row, and 8.2 s with loss. One thread takes one round trip for each read, as before.
Without a delay `bench/run.sh` (5 rounds, 8 KB packets) shows 24895 (24778-25005) reads/s against 22888 (22301-23068), and
the other tests are the same.

### 2026-12-29, packets of 8 KB

`master` has only packets of 1300 bytes. 5 rounds.

| Test | edbb236 | 60d7a60 |
|---|---|---|
| Read, O_DIRECT, MB/s | 2709 (2663-2776) | 2673 (2663-2738) |
| Read, O_DIRECT, RAM bytes per byte | 11.5 (11.3-11.6) | 11.4 (11.3-11.6) |
| The same again, from the client's cache, MB/s | 9530 (9192-9873) | 9745 (9452-9957) |
| The same again, from the client's cache, RAM bytes per byte | 1.6 (1.6-1.6) | 1.6 (1.6-1.7) |
| Read through the kernel's page cache, MB/s | 1627 (1600-1657) | 1649 (1611-1669) |
| Read through the kernel's page cache, RAM bytes per byte | 16.5 (16.3-16.6) | 16.2 (16.1-16.6) |
| Write + fsync, MB/s | 1731 (1693-1767) | 1774 (1740-1787) |
| Write + fsync, RAM bytes per byte | 15.6 (15.6-15.9) | 15.5 (15.4-15.6) |

### 2026-12-31, compression, on loopback

`22385f4`, tmpfs, no limit of the network, 3 rounds. In a cell: MB/s of the file / through the connection.
Text is C++ headers, which LZ4 makes 2.4 (8 KB) to 2.7 (1300 bytes) times smaller.

| Test | Packets | No key | Key, `never` | Key, `auto` | Key, `always` |
|---|---|---|---|---|---|
| Text: read, `O_DIRECT` | 8 KB | 2840 / 2843 | 2196 / 2208 | 2198 / 2169 | 1681 / 711 |
| | 1300 | 2312 / 2317 | 1717 / 1725 | 1703 / 1676 | 1536 / 566 |
| Text: read, page cache | 8 KB | 1659 / 1660 | 1508 / 1516 | 1545 / 1525 | 1567 / 663 |
| | 1300 | 1619 / 1623 | 1383 / 1389 | 1389 / 1370 | 1443 / 532 |
| Text: write + `fsync` | 8 KB | 1851 / 1851 | 1499 / 1505 | 1483 / 1463 | 1633 / 689 |
| | 1300 | 1549 / 1549 | 1222 / 1224 | 1237 / 1192 | 1428 / 522 |
| Random: read, `O_DIRECT` | 8 KB | 2858 / 2861 | 2208 / 2220 | 2209 / 2221 | |
| | 1300 | 2299 / 2305 | 1717 / 1725 | 1725 / 1732 | |
| Random: write + `fsync` | 8 KB | 1813 / 1813 | 1473 / 1479 | 1456 / 1462 | |
| | 1300 | 1499 / 1499 | 1228 / 1230 | 1217 / 1219 | |

- Next to nothing is sent twice: the network carries 0.5 % more than the connection with 8 KB, 2 % with 1300.
- `auto` does not compress here and costs nothing measurable. `always` slows reads with `O_DIRECT` by 11 to 24 %, but
  makes writes 9 to 17 % faster: fewer bytes go through the memory (18.4 for 23.7 with 1300).
- `O_DIRECT` does not make a write faster (1828 for 1851 without a key): `dd` opens the file for writing only, and since
  `3a447d1` such writes go past the page cache of the client anyway.
- No earlier version wrote faster. Without a key, 3 rounds in turn, `O_DIRECT` + `fsync`: with 8 KB `4a152a2` 1707, `3126a86` 1702,
  `4defaa4` 1684, `bbc533f` 1848, `22385f4` 1834; with 1300 bytes `41b12c7` 801, `60d7a60` 1452, `4a152a2` 1451, `bbc533f` 1550,
  `22385f4` 1538.
- At 1 Gbit/s (`--network 1gbit`, before the commit, the same code): text 100 to 117 with `never`, 270 to 278 with `auto`.

### 2027-01-02, packets take memory only when they are used

Before, all packets had their memory from the start. Now a packet gets it when it is first used, and gives it back after a minute without need
(`FreePackets`, `PacketMemory`). Before: master with "a read that asks further ahead", after: the commit that adds this. `RssAnon` in MB, client / server, the default
options, `bench/link.py` with 10 Gbit/s, one file for 8 s, one run each. "Before" was measured with `b787b63`, which takes the same memory, and "150 s later" with four
copies at the same time.

| | Before, 8 KB | After, 8 KB | Before, 1300 bytes | After, 1300 bytes |
|---|---|---|---|---|
| Idle | 1189 / 580 | 44 / 22 | 1382 / 654 | 260 / 125 |
| Read, no delay | 1212 / 600 | 583 / 70 | 1408 / 680 | 824 / 179 |
| Write, no delay | 1197 / 589 | 311 / 36 | 1399 / 663 | 546 / 146 |
| Read, 100 ms, 2 % loss | 1220 / 607 | 665 / 312 | 1411 / 703 | 976 / 423 |
| Write, 100 ms, 2 % loss | 1202 / 588 | 315 / 287 | 1421 / 666 | 569 / 404 |
| 150 s after that read | | 617 / 108 | | 871 / 268 |
| 150 s after that write | | 126 / 94 | | 353 / 236 |

- After a read the client keeps the data (`--cache-memory`), so this memory stays until `--cache-lifetime` ends.
- A writer takes the 256 MB of `--max-unsynced` on any link.
- The speed with 100 ms and 2 % loss is the same: read 823 (640-909) and 847 (732-885), 10 rounds, write 922 (733-990) and 970 (961-995), 4 rounds.
- **The first use of the memory now costs time during the transfer**, about 0.06 s for the first 0.5 GB: on loopback, where nothing else limits, the first GB of a
  file is read with 2674 instead of 3233 MB/s (8 KB, `O_DIRECT`, 8 rounds), the following six with the same speed. So the read of 1 GB in `bench/run.sh`
  falls from 2874 to 2458 (8 KB) and from 2294 to 2204 (1300 bytes). At 10 Gbit/s only the CPU time shows it: 2.02 to 2.13 s/GB on the client for a short file.
- Large pages (`MADV_HUGEPAGE`) did not help: 2648 against 2570 with 8 KB, 2175 against 2301 with 1300 bytes.
- When the disk of the cache was full (`ENOSPC` for each block), some long reads fell to 1200 MB/s for 3 GB, others to 1900, as before the change all did.
  The reason is not known. With room on the disk there is no difference.
- The server must not keep free packets outside of the pool: the first version did, and then used those before the ones that had just come back
  (`ServerOrderTest.PacketsUsedLastAreTakenFirst`).

### 2027-01-02, the kernel reads ahead on other threads

Before and after `KernelReadAhead`, on loopback, packets of 8 KB and 1300 bytes, a file of 400 MB on tmpfs, MB/s with the
lowest and highest of 5 rounds. "The client has it": the file was read before, and the kernel's pages were dropped.

| Read through the page cache | Before | After |
|---|---|---|
| From the server, 8 KB | 1726 (1720-1766) | 1953 (1928-1983) |
| The client has it, 8 KB | 2262 (2167-2428) | 5918 (5682-6021) |
| From the server, 1300 bytes | 1683 (1653-1704) | 1888 (1843-1895) |
| The client has it, 1300 bytes | 2355 (2251-2435) | 5860 (5765-6089) |

- The thread that reads was busy 98 % of the time before, also with everything in the client's memory: 34 % of it for adding
  pages to the cache one by one, 27 % for getting them (the kernel clears each, `init_on_alloc`), 18 % for copying. Now it
  is busy 46 to 51 %, and waits for the data. With `O_DIRECT` the client gives what it has at about 9200 MB/s.
- The client takes more CPU for it: 2.91 instead of 1.91 s per GB from the server with 8 KB, 3.24 instead of 2.24 with
  1300 bytes. The application takes less: together about a quarter more.
- At 10 Gbit/s nothing changes: 1239 MB/s with a round trip of 1 ms. With 2 % loss each way, the first 3 s and then, 8 and
  4 rounds: 100 ms 479 and 796 before, 503 and 852 after; 50 ms 956 and 1201, 970 and 1188. All within the noise.
- Writes, `O_DIRECT` reads, small files and random reads are as before. The first version began with the first read of a file, and
  random reads were 4 % slower (23992 against 24995 per second). Now it waits for 1 MB read in order: 25034 against 24946.
- A larger read-ahead of the kernel itself (`read_ahead_kb` of 512 KB to 16 MB instead of 128 KB) did not help: the same thread does the work.

### 2027-01-02, memory for more than 286 MB of writes

The client took at most 286 MB for what it sends, whatever `--max-unsynced` said. Before: `b787b63`, after: the commit that adds this. The link of
`bench/link.py`, 10 Gbit/s, packets of 8 KB, one file written 1 MB after the other. `--max-unsynced` of the client and `--network-memory` of the server were the same:

| Round trip, loss each way | Each | Before, MB/s | After, MB/s | |
|---|---|---|---|---|
| 1 s, no loss | 2 GB | 277 | 1126 | the last 20 of 40 s, 1 run |
| 1 s, 2 % | 2 GB | 127, 127, 127 | 420, 433, 637 | the same, each run |
| 100 ms, 2 % | 1 GB | 1186 (1185-1190) | 1186 (1180-1189) | after the first 3 s, 4 rounds |
| 50 ms, 2 % | 1 GB | 1191 (1190-1195) | 1194 (1190-1194) | the same, 3 rounds |

- So it matters only for very long round trips: up to 100 ms 286 MB are enough.
- With 100 ms and 2 % loss 512 MB on both sides gave 1184 instead of 933 even before (4 rounds). On the server alone they gave nothing (971 and 966, 5 rounds).
- With 1 s and loss the speed jumps between 0 and the full link: a packet lost twice holds back all after it for some seconds.
- The speed of the link is reached after about 11 s with a round trip of 1 s.

### 2027-01-02, a read that asks further ahead

The link of `bench/link.py` (10 Gbit/s, packets of 8 KB, files on tmpfs), one file read with `O_DIRECT`, 1 MB after the other. MB/s after the first 3 s,
median (lowest-highest). Before: `b787b63`, after: the commit that adds this. "More memory": the client with `--network-memory=640M --cache-memory=1G`,
the server with `--network-memory=512M`.

| Round trip, loss each way | Memory | Before | After | Rounds |
|---|---|---|---|---|
| 100 ms, 2 % | default | 857 (828-910) | 862 (846-882) | 5 |
| | more | 842 (811-880) | 1016 (996-1020) | 5 |
| | more, only the client | | 990 (953-1014) | 5 |
| 50 ms, 2 % | more | 1190 (1181-1196) | 1185 (1184-1192) | 5 |
| 100 ms, no loss | more | 1239 | 1239 | 3 |

- The server waited for requests half of the time: a reader that waits for a lost packet used up the 256 MB asked for ahead. More memory did not help, the
  limit was a constant. It is 512 MB now, and beyond 256 MB at most four times what the link holds.
- Without that second limit a read with 50 ms fell from 1190 to 1107. With three times instead of four it was the same.
- No thread was busy for more than 41 % of the time, and `iperf3` with UDP got 1254 MB/s through the same link with 2 % loss.
- Did not help: to repeat a packet after a 16th of a round trip instead of a quarter (842 and 814, 6 rounds, with 100 ms; 1195 and 1185 with 50 ms), or after
  a time that follows the deviation of the round trip.
- Writes with 100 ms and 2 % loss (954 and 972, 8 rounds) and loopback did not change.

### 2027-01-01, fewer acknowledgements

A receiver sent an acknowledgement for about every third packet, and each woke threads on both sides. They now leave at most once in 200 µs
(`SendSignal::AckInterval`), and the read threads wait in `recvmmsg` instead of calling `select` before it. Before: `b2034e7`, after: the
commit that adds this, no key. The link of `bench/link.py`, all files in memory, 1 CPU second per GB is one core at 1 GB/s.

10 Gbit/s, a round trip of 0.1 ms, no loss, 3 rounds, CPU seconds per GB. The speed was that of the link with 8 KB:

| Test | Client, before | Client, after | Server, before | Server, after |
|---|---|---|---|---|
| 8 KB, read, `O_DIRECT` | 2.44 | 2.12 | 1.63 | 1.26 |
| 8 KB, write + `fsync` | 1.90 | 1.38 | 1.65 | 1.27 |
| 1300 bytes, read, `O_DIRECT` | 5.38 | 4.74 | 2.75 | 2.58 |
| 1300 bytes, write + `fsync` | 3.10 | 2.86 | 4.57 | 3.91 |

The link joins no packets, so 1300 bytes cost more here than on a real network.

The rest was measured with a trial of the same change. With 2 % loss each way, a file of 1 GB, MB/s:

| Round trip, packets | Test | Before | After | Rounds |
|---|---|---|---|---|
| 50 ms, 1300 bytes | read | 457 (435-505) | 477 (405-526) | 9 |
| | write + `fsync` | 544 (536-607) | 551 (548-593) | 3 |
| 50 ms, 8 KB | read | 574 (546-684) | 637 (539-693) | 9 |
| | write + `fsync` | 819 (782-831) | 818 (719-830) | 10 |
| 100 ms, 1300 bytes | read | 252 (247-274) | 256 (255-262) | 4 |
| | write + `fsync` | 381 (350-410) | 367 (330-399) | 4 |
| 100 ms, 8 KB | read | 344 (279-369) | 320 (295-367) | 5 |
| | write + `fsync` | 541 (528-578) | 540 (528-544) | 5 |

- No difference beyond the noise, which would hide a few percent. The CPU time fell there too: writes with 8 KB and 50 ms from 1.89 to 1.33 on
  the client and from 1.52 to 1.08 on the server.
- Small operations, 8 KB, 0.1 ms, 4 rounds: a random read of 4 KB 329 and 323 µs, a write of 4 KB with `fsync` 307 and 300 µs, a file of 4 KB created in 165 and 158 µs.
- Loopback without a limit, 5 rounds, did not get slower: with 8 KB a read 2773 (2736-2790) and 2850 (2776-2891), a write 1826 (1773-1903) and 1900 (1842-1940) MB/s.
- 400 µs instead of 200 saved 1 or 2 % more at most, measured with 1300 bytes.

### 2027-01-01, packets that others overtake

Two machines in EC2 (r6idn.4xlarge: 16 CPUs, Xeon 8375C, 25 Gbit/s steady and more in bursts, a round trip of 0.1 ms, kernel 7.3.11), all
files in memory. Every second packet came twice: the network held back what went by one socket while the others passed, and the
server took those packets for lost. It now learns how late they come (`SpeedController::OnLate`), and the acknowledgement of a repeated
packet no longer counts as a fast round trip. Before: `281927f`, after: the commit that adds this, no key. A file of 4 GB, `O_DIRECT`, MiB/s,
each run:

| Packets | Before | After | NFS 4.2, `nconnect=8` |
|---|---|---|---|
| 8 KB | 2437, 2111 | 3171, 3221 | 2249, 2222 |
| 1300 bytes | 1486, 1442, 1810 | 1561, 1348, 2581 | |
| Came twice, all runs | 2.8 million | 25 thousand | |

- Packets of 1300 bytes show no clear gain, the runs differ too much.
- On the emulated link (10 Gbit/s, 50 ms, 2 % loss each way, 1300 bytes, 1 GB, 3 rounds) nothing changed beyond the noise: read 492 (435-517) before
  and 465 (413-511) after, write + fsync 586 (579-587) and 609 (587-610) MB/s.
- Did not help: to learn with a long round trip too (reads on that link 390 to 440 instead of 480 to 510 MB/s), and to count two
  acknowledgements of a packet as a sign that it was repeated in vain. The receiver tells each ack behind a gap twice, so the margin
  grew with every lost packet, and a read with 1300 bytes sank to 601 MB/s.
- All tests on this and three smaller types of machines are in the private repository `ec2-performance-tests`, in `results/`.

### 2027-01-01, connections share a link

Once the queue of a link is full, each connection gets a part of the link by what it has on its way, and that was twice what it had measured for itself: a fast
one stayed fast and a slow one slow. Now a slower one may have relatively more on its way, each empties its part of the queue after it has tried for
more, with random pauses between the tries, and remembers the speeds of two such turns, not of ten round trips (`SpeedController::UpdateCruise`,
`GetWindowGain`). Before: `098c47a`, after: the commit that adds this. RelWithDebInfo, no key.

Two pairs of programs on one link of 10 Gbit/s with a round trip of 50 ms, 8 KB, the second begins 4 s later. Its part of what both got in
its seconds 2 to 5, each run:

| Loss, test | Before | After |
|---|---|---|
| None, read | 17, 34, 19 % | 31, 36, 38 % |
| None, write | 17, 14, 21 % | 42, 33, 34 % |
| 2 %, read | 49, 50 % | 45, 45 % |
| 2 %, write | 29, 33 % | 37, 43 % |

Together 1180 to 1250 MB/s, before and after.

Beside one TCP connection (cubic, `iperf3`) at 1 Gbit/s, 1300 bytes, a write, the other begins 1 s later. The part of TCP in its seconds 9 to 16
(`run.sh link --tests tcp-first,tcp-late`, 3 rounds):

| Round trip | TCP first, before | after | TCP later, before | after |
|---|---|---|---|---|
| 20 ms | 19 % (18-20) | 32 % (32-33) | 38 % (37-38) | 62 % (61-63) |
| 50 ms | 38 % (34-40) | 38 % (37-50) | 36 % (31-37) | 70 % (69-70) |

- It depends much on who begins when. With 20 ms and both at almost the same time TCP got 67 and 44 % after the change and 28 and 30 % before if it was half a second
  earlier, but 19 % after and 39 % before if it was a moment later (2 rounds each).

On a link that lets bursts pass (`lo` with `tc tbf`, 1 Gbit/s, no delay, 1300 bytes, 512 MB, one run) much less is sent twice. MB/s, and bytes on the network per
byte of the file:

| Burst | Read, `O_DIRECT`, before | after | Write + fsync before | after | Write, `O_DIRECT` + fsync before | after |
|---|---|---|---|---|---|---|
| 128 KB | 54, 2.1 | 113, 1.0 | 113, 1.0 | 113, 1.0 | 113, 1.0 | 102, 1.1 |
| 1 MB | 52, 2.2 | 85, 1.3 | 101, 1.1 | 57, 1.5 | 89, 1.3 | 102, 1.1 |

One connection alone did not get slower. A file of 1 GB, 10 Gbit/s, 100 ms, the start included, MB/s, median (lowest-highest), one run without loss and 4 with:

| Packets, loss each way | Read, `O_DIRECT`, before | after | Write + fsync before | after |
|---|---|---|---|---|
| 1300 bytes, none | 463 | 464 | 494 | 496 |
| 1300 bytes, 2 % | 353 (332-355) | 371 (325-381) | 412 (403-414) | 425 (398-430) |
| 8 KB, none | 670 | 669 | 575 | 579 |
| 8 KB, 2 % | 427 (405-440) | 478 (444-488) | 535 (513-539) | 530 (517-542) |

- At 1 Gbit/s and 100 Mbit/s with 100 ms the time of a file is the same. Reads at 1 Gbit/s repeated 6400 packets instead of 4200 to 6100.
- Did not help, in a simulation with 18 kinds of links: to lower the window to the own part once in a turn (with a short queue the second one got nothing), and only
  a larger window for the slower one.
- To remember only one turn shares a bit faster, but with a short queue and random loss of 5 to 10 % the speed sank to a third
  (`ShortQueueWithRandomLoss` failed). So did a window that many lost packets may lower to what the link holds.

### 2027-01-01, the start doubles with each round trip

With a round trip of 100 ms and 10 Gbit/s the speed grew 1.6 times each round trip, not twice: 60, 97, 157, 254, 416 MB/s. The window grew once in
a round, when the first ack of the round came, and by then the acks of the round before had been counted: Fibonacci numbers. Now it grows with
each ack (`SpeedController::GrowStartupWindow`): 46, 92, 183, 366, 731. Before: `cade328`, after: the commit that adds this.
RelWithDebInfo, no key, one file of 1 GB in memory, the start included, MB/s, median (lowest-highest), in turn, 3 runs without loss and 6 with:

| Packets, loss each way | Read, `O_DIRECT`, before | after | Write + fsync before | after |
|---|---|---|---|---|
| 1300 bytes, none | 394 (389-394) | 442 (353-459) | 413 (413-420) | 494 (494-496) |
| 1300 bytes, 2 % | 309 (295-341) | 368 (353-386) | 348 (326-364) | 413 (395-430) |
| 8 KB, none | 569 (554-569) | 670 (669-670) | 573 (476-573) | 576 (576-577) |
| 8 KB, 2 % | 411 (366-443) | 433 (423-472) | 460 (421-477) | 509 (489-549) |

- The start does not overflow slower links more. 1300 bytes, a queue of one round trip, 3 runs: at 1 Gbit/s writes of 256 MB reached 90 instead of 83 MB/s and
  repeated 5700 packets instead of 8800; reads 84 instead of 82 and 9600 instead of 8900. At 100 Mbit/s both took 4.6 instead of 4.7 s and
  repeated 410 to 470 packets instead of 570 to 660.

Two pairs of programs on one such link with a round trip of 50 ms, 8 KB, 9 s each, MB/s from the third second on; one run before, two after:

| Loss, test | Before | After |
|---|---|---|
| None, read | 447 and 792 | 591 and 649, 571 and 668 |
| None, write | 545 and 696 | 584 and 657, 615 and 626 |
| 2 %, read | 538 and 554 | 534 and 552, 557 and 533 |
| 2 %, write | 498 and 698 | 569 and 620, 553 and 647 |

- If the second one begins 4 s later and nothing is lost, it mostly gets only 90 to 350 MB/s for about 6 s, before and after this change. The entry above this one is about the change that improved it.

### 2027-01-01, only the oldest packets are checked for loss

The `SendThread` of the sender took 80 to 97 % of a core with packets of 1300 bytes, a round trip of 50 ms and 10 Gbit/s, 71 % of that in
`InFlightQueue::CheckTimeouts` (`perf`): each time it looked at all packets on their way. Now they are kept in the order of sending, and the
search ends at the first that is not late. Before: `a6a6464`, after: the commit that adds this. RelWithDebInfo, 10 Gbit/s, 2 % loss
each way, no key, one file of 4 GB in memory, median (lowest-highest) of 4 runs in turn:

| Packets, round trip | Test | MB/s before | after | CPU s of the sender before | after |
|---|---|---|---|---|---|
| 1300 bytes, 50 ms | Read, `O_DIRECT` | 642 (634-652) | 698 (671-723) | 16.7 | 12.9 |
| | Write + fsync | 706 (680-716) | 763 (749-769) | 18.2 | 14.3 |
| 1300 bytes, 100 ms | Read, `O_DIRECT` | 464 (438-472) | 500 (489-512) | 18.8 | 13.9 |
| | Write + fsync | 549 (498-555) | 579 (563-613) | 19.5 | 14.6 |
| 8 KB, 100 ms | Read, `O_DIRECT` | 654 (578-714) | 651 (609-671) | 10.2 | 7.7 |
| | Write + fsync | 759 (737-788) | 747 (734-775) | 11.4 | 8.8 |

- The thread takes about a third of a core now.
- On loopback nothing changed (5 rounds, both sizes): few packets are on their way there.
- At 50 ms as many packets leave with 2 % loss as without, about 680,000/s, and no thread is busy all the time: the emulated link, which
  shares the processor with both programs, seems to be the limit with 1300 bytes. `iperf3` got 5.6 Gbit/s of UDP through it without loss, the
  programs 6.1.

### 2027-01-01, a receive queue sized in bytes

`RecvQueue` had 65536 slots whatever a packet carries: with 1300 bytes 85 MB may be on their way, less than a link of
10 Gbit/s needs with loss. `--log-connection` showed it: the sender waited for the receive window 98 to 100 % of the time. Now
`--network-memory` gives the number of slots, rounded up to a power of two: 262144 with 1300 bytes, with 8 KB 65536 on the client and 32768 on the server. Before:
`d3b3589`, after: the commit that adds this. RelWithDebInfo, 10 Gbit/s, 2 % loss each way, one file of 4 GB in memory, MB/s, median
(lowest-highest) of 4 runs in turn:

| Packets, round trip | Test | Before | After |
|---|---|---|---|
| 1300 bytes, 50 ms, with a key | Read, `O_DIRECT` | 471 (464-497) | 590 (572-607) |
| | Write + fsync | 475 (458-502) | 605 (598-613) |
| 1300 bytes, 100 ms | Read, `O_DIRECT` | 253 (226-268) | 466 (458-468) |
| | Write + fsync | 272 (265-283) | 498 (497-533) |
| 8 KB, 100 ms | Read, `O_DIRECT` | 667 (592-693) | 672 (627-685) |
| | Write + fsync | 683 (597-777) | 755 (640-787): within the noise |

- Trials with a fixed number, without a key, 50 ms, 5 runs: 65536 slots 474 and 489 (read and write), 131072 588 and 608, 262144 622 and
  684. At 100 ms 273 and 269, 422 and 394, 462 and 513.
- On loopback the trials were as fast as before with both sizes of packets (5 rounds): the longer queue costs the CPU's cache nothing that shows.
- It takes 3 MB more on each side. The packets are the same.
- Now the sender waits for data 66 to 100 % of the time, for the receive window at most 26 %.

### 2027-01-01, fewer packets for opened messages

With `--key-file` a program had as much memory for the messages it has opened as for those on their way
(`--network-memory`: 320 MB on the client, 256 MB on the server). Now at most 64 MB (`PacketPools::GetOpenedMemory`).
RelWithDebInfo, `f971de5` with the sizes set from outside, all with a key. RSS in MB after the mount:

| Opened messages | Client, 1300 bytes | Client, 8 KB | Server, 1300 bytes | Server, 8 KB |
|---|---|---|---|---|
| As before | 2118 | 1807 | 1056 | 920 |
| 64 MB | 1800 | 1542 | 818 | 721 |
| 32 MB | 1761 | 1509 | 779 | 688 |
| 64 MB, and the client has 128 MB for the sealed messages it sends | 1627 | 1397 | 818 | 721 |
| No key | 1386 | 1195 | 657 | 586 |

MB/s, median (lowest-highest). Loopback on tmpfs, 5 rounds; the long link has 10 Gbit/s, a round trip of 100 ms, packets of 8 KB
and one file of 4 GB, 3 runs without loss and 6 with, the first seconds included:

| Test | As before | 64 MB | 32 MB | 64 MB, less to send |
|---|---|---|---|---|
| Loopback, 8 KB: read, `O_DIRECT` | 2259 (2232-2267) | 2239 (2232-2276) | 2259 (2190-2313) | 2236 (2221-2262) |
| Write + fsync | 1539 (1509-1581) | 1539 (1477-1563) | 1506 (1494-1548) | 1533 (1489-1539) |
| Loopback, 1300 bytes: read, `O_DIRECT` | 1672 (1624-1707) | 1698 (1652-1714) | 1688 (1676-1725) | 1698 (1691-1709) |
| Write + fsync | 1213 (1197-1226) | 1211 (1174-1227) | 1200 (1173-1216) | 1206 (1195-1230) |
| Long link: read | 955 (942-955) | 952 (941-955) | 944 (942-955) | 954 (944-955) |
| Write + fsync | 889 (880-949) | 889 (889-944) | 946 (946-957) | 941 (934-942) |
| Long link, 2 % loss: read | 586 (570-677) | 614 (594-649) | 638 (585-669) | 605 (558-739) |
| Write + fsync | 732 (707-790) | 732 (707-792) | 757 (736-788) | 764 (707-797) |

- No size is slower beyond the noise, nor faster. The long link was not measured with 1300 bytes.
- 32 MB would save 40 MB more, but the changes an `fsync` hurries take 16 of them on the server.

### 2026-12-31, encrypted data written past the CPU's cache

An ordinary write to memory that is not in the cache reads it first. `FrameCipher::UpdatePastCache` encrypts, and
decrypts what was not compressed, into a buffer of 8 KB and copies it from there with `movntdq`, which does not
(`StreamCopy`). RelWithDebInfo on loopback, `--key-file --compression=never`. Before: `335ed90`, after: the commit that
adds this. Median (lowest-highest) of 5 rounds in turn on tmpfs, 3 on the disk (NVMe, btrfs with checksums):

| Test | MB/s before | after | RAM bytes per byte before | after |
|---|---|---|---|---|
| tmpfs, 8 KB: read, `O_DIRECT` | 2208 (2193-2218) | 2300 (2285-2303) | 13.7 (13.5-13.8) | 12.2 (12.1-12.3) |
| Read through the page cache | 1544 (1524-1552) | 1619 (1540-1636) | 18.0 (17.9-18.4) | 16.9 (16.7-18.7) |
| Write + fsync | 1503 (1486-1550) | 1594 (1568-1611) | 18.5 (18.2-18.7) | 17.4 (17.3-17.6) |
| tmpfs, 1300 bytes: read, `O_DIRECT` | 1726 (1706-1734) | 1728 (1705-1745) | 17.0 (16.9-17.2) | 16.5 (16.2-16.5) |
| Read through the page cache | 1377 (1368-1391) | 1415 (1401-1428) | 22.6 (22.4-22.8) | 21.6 (21.5-21.7) |
| Write + fsync | 1220 (1191-1238) | 1240 (1221-1247) | 23.4 (23.4-23.9) | 23.3 (23.1-23.5) |
| Disk, 8 KB: read, `O_DIRECT` | 1692 (1689-1698) | 1809 (1803-1810) | 18.6 (18.3-18.6) | 17.0 (16.9-17.0) |
| Read through the page cache | 1396 (1375-1415) | 1473 (1462-1479) | 22.3 (22.2-22.5) | 20.4 (20.4-20.5) |
| Write + fsync | 1347 (1319-1350) | 1405 (1401-1406) | 19.5 (19.4-19.9) | 18.4 (18.4-18.5) |

- With packets of 8 KB 4 to 7 % faster, with 1300 bytes only reads through the page cache (3 %). Small files and random reads
  did not change (3 rounds, tmpfs, 8 KB).
- What falls is what is read from RAM. The speed grows less than the traffic falls, see "What limits it".
- Only on x86. On ARM the data is encrypted straight into the packets as before, and nothing was measured.

### 2026-12-31, encryption, all files on a disk

`--key-file` (AES-256-GCM, no compression) on one thread for each direction (`bbc533f`) and on several
(`0330ab2`). The files of the server and both caches are on the disk above, 5 rounds, MB/s. `0330ab2` also has a
merge of `master`; without a key both are the same.

| Test | Packets | No key, `0330ab2` | Key, `bbc533f` | Key, `0330ab2` |
|---|---|---|---|---|
| Read, O_DIRECT | 1300 | 1884 (1869-1906) | 1220 (1196-1237) | 1450 (1443-1476) |
| | 8 KB | 2094 (2078-2126) | 1588 (1577-1614) | 1717 (1643-1727) |
| Read through the kernel's page cache | 1300 | 1455 (1443-1467) | 1008 (1006-1016) | 1215 (1195-1218) |
| | 8 KB | 1542 (1519-1562) | 1381 (1364-1402) | 1395 (1371-1408) |
| Write + fsync | 1300 | 1348 (1342-1373) | 974 (960-994) | 1112 (1106-1138) |
| | 8 KB | 1640 (1583-1669) | 1324 (1307-1337) | 1314 (1306-1323) |

The last row is of 6 rounds of their own: another container ran in some of the first ones. With other load on the
machine `0330ab2` lost more than `bbc533f` in that test, down to 968 MB/s.

`dd` with the same disk alone, one thread: 1780 MB/s to read (`O_DIRECT`), 1750 to write with `fsync`.

**Reads are limited by the memory**, with a key or without: 31-33.5 GB/s of the 33-35 it gives, while no
thread takes more than 65 % of a core. Encryption costs 4-5 bytes of traffic per byte of the file, so
more threads will not help, fewer passes over the data would. Writes take 26-28.5 GB/s; with
1300-byte packets and a key one queue of the server is at 87 % of a core.

### 2026-12-29, the server's files on a disk

Write + `fsync` of 1 GB with packets of 8 KB, MB/s, 5 rounds. `4a152a2` chooses the way of large
writes for each file. All on the disk above:

| | Way | `edbb236` | `60d7a60` | `4a152a2` |
|---|---|---|---|---|
| btrfs with checksums | page cache | 1600 (1558-1626) | 1619 (1595-1661) | 1580 (1543-1651) |
| | `--direct-writes` | 1745 (1663-1796) | 1517 (1497-1556) | 1726 (1320-1787) |
| btrfs without (`chattr +C` on the folder) | page cache | | 1676 (1596-1698) | 1696 (1591-1732) |
| | `--direct-writes` | | 1898 (1775-1922) | 1866 (1810-1944) |
| ext4, image | page cache | 1640 (983-1694) | | 1674 (1596-1739) |
| | `--direct-writes` | 1097 (1086-1114) | | 1859 (1837-1864) |
| XFS, image | page cache | 1672 (1645-1700) | | 1669 (1611-1695) |
| | `--direct-writes` | 1131 (1087-1148) | | 1852 (1786-1897) |

The images are files of 4 GB on that disk, behind loop devices with direct I/O. The script for them
is not in the repository. They have to be filled first, in a folder with `chattr +C`, and made
without discarding (`mkfs.ext4 -E nodiscard`, `mkfs.xfs -K`): in images with holes
`--direct-writes` gave only 1300 to 1400, less than the page cache. A loop device wants memory
aligned to 512 bytes, the disk itself only to 4, so on a partition `edbb236` may do better.

Other ways to write to btrfs with checksums, tried with 7 rounds: an `O_DIRECT` write, which it
copies, 1502; the page cache alone 1602; with `sync_file_range` after each write 1634; that and
dropping the pages (what `4a152a2` does) 1726; `RWF_DONTCACHE` 1092.

### 2026-12-30, NFS with a delay of 100 ms

One computer, client and server in a container, `lo` with an MTU of 1500 and `netem`, files on tmpfs, 1300-byte packets. NFS 4.2 of the
kernel, exported `async`, `rsize` and `wsize` of 1 MB, 8 server threads; the better one of 1 and 8 connections. Random order, a new mount for
each row, one run each. `~`: NFS was stopped after 25 s, the time is that for all. `880e280`; "from parts": the change after it.

| | Ours | NFS | Ours, 2 % loss each way | NFS, 2 % loss |
|---|---|---|---|---|
| read 1000 files of 1 to 16 KB | 6.4 s | ~209 s | 8.9 s | ~262 s |
| the same, 16 threads | 1.6 s | 12.9 s | 2.9 s | 20.9 s |
| read 2000 files of one directory, 16 threads | 2.5 s | ~26 s | 5.8 s | ~54 s |
| read the 1000 files again | 0.03 s | ~105 s | 0.03 s | ~123 s |
| overwrite them | 0.15 s | ~315 s | 0.16 s | ~430 s |
| `stat` of 300 of 15000 files | 1.7 s | ~30 s | 1.9 s | ~35 s |
| create 300 files of 4 KB | 2.5 s | ~94 s | 2.6 s | ~106 s |
| `ls -l` of 2000 files | 1.24 s | 0.92 s | 1.40 s | 2.28 s |
| the same, from parts | 0.33 s | | 0.38 s | |
| `ls -l` of 15000 files | 8.2 s | ~680 s | 8.9 s | ~2054 s |
| the same, from parts | 0.73 s | | 0.85 s | |
| 1000 random reads of 4 KB in 256 MB, 16 threads | 8.2 s | 6.2 s | 11.1 s | 8.2 s |
| 1000 random writes of 4 KB, then `fsync` | 1.0 s | 1.7 s | 1.3 s | 4.5 s |
| 200 `copy_file_range` of 4 KB | 0.01 s | 20.0 s | 0.01 s | 22.5 s |
| read 256 MB | 2.7 s | 13.5 s | | |
| write 256 MB and `fsync` | 3.4 s | 11.4 s | | |

After `close` the data of NFS is on its server. Ours may still be on its way: overwriting, creating and copying do not wait for it. With an
`fsync` they would wait for 0.1 s each. Without a delay NFS is faster for most operations on small files: 1000 files with 16 threads 0.04
against 0.10 s, `stat` 0.01 against 0.16 s, 1000 random reads 0.02 against 0.09 s; reading with one thread is the same (0.15 s), overwriting slower (0.28
against 0.20 s).

### 2026-12-29, two machines in EC2, with NFS

`7ab254e` on two `m7i-flex.large` (eu-central-1), one with the server and one with the client: 2 CPUs
of an Intel Xeon Platinum 8488C, 8 GB, Fedora 44, Linux 7.3.11, `sysctl.conf` applied, MTU 9001. The
files are on tmpfs. NFS 4.2 with `rsize` and `wsize` of 1 MB, exported `async`. Medians of 3 rounds,
files of 1 GB in MB/s; behind them the CPU of the whole client machine, of 200 %:

| Test | 1300 bytes | 8 KB | NFS, 1 connection | NFS, `nconnect=8` |
|---|---|---|---|---|
| Read, `O_DIRECT` | 570 (529-595), 176 % | 1167 (1141-1184), 191 % | 591 (591-591), 28 % | 994 (989-1009), 45 % |
| The same again | 4082 (3984-4162), 163 % | 4640 (4509-4696), 159 % | 591 (591-591), 29 % | 1000 (991-1003), 45 % |
| Read through the page cache | 564 (553-565), 193 % | 849 (846-862), 189 % | 591 (591-592), 39 % | 1431 (919-1476), 89 % |
| Write + `fsync` | 482 (473-485), 148 % | 980 (946-987), 197 % | 542 (541-542), 44 % | 1194 (1186-1196), 98 % |
| Create 5000 files of 4 KB, files/s | 4778-4877 | 4955-4977 | 2389-2453 | not measured |
| List and stat 3000 files, files/s | 98,138 | 103,827 | 217,374 | 220,761 |

The network alone (`iperf3`): 0.24 ms ping at best, 0.40 on average; 4.97 Gbit/s for one TCP flow and
12.4 for four; for four UDP flows with packets of 1300 bytes 5.3. So:

- **Packets of 1300 bytes are the limit of these machines**, not the program: reads reach what `iperf3`
  does with them. A fast network needs `--packet-size 8K`.
- **The CPU of the client is the limit with 8 KB**: both are full. Per byte
  NFS needs 2.4 to 3.6 times less, and is faster through the page cache and for writes with 8 connections.
- **Creating small files is twice as fast**, since the client does not wait for the server. The ping is
  short here; a longer one should widen the gap, which was not measured.
- Reading again comes from the client's cache. NFS asks its server each time with `O_DIRECT`, as it should.

These machines have no guaranteed network speed and only 2 CPUs, so this does not show what the program
can do at 40 Gbit/s. The scripts are in the private repository `ec2-performance-tests`; `measure.py`
there is a later rewrite of those that gave these numbers.

### 2026-12-29, the same with fewer wakeups of threads

`2a2f122` (PR 114) and `4defaa4` before it, on two new machines of the same type and set up in the same
way, with `measure.py`. All systems took turns in each of 3 rounds. Medians in MB/s (lowest-highest), and
the CPU of the whole client machine, of 200 %. Packets of 8 KB:

| Test | Before | `2a2f122` | NFS, 1 connection | NFS, `nconnect=8` |
|---|---|---|---|---|
| Read, `O_DIRECT` | 1086 (1056-1100), 195 % | 1135 (1083-1196), 192 % | 591 (591-591), 31 % | 988 (987-996), 47 % |
| The same again | 4406 (4365-4492), 166 % | 4389 (4388-4421), 167 % | 591 (591-591), 29 % | 994 (987-998), 45 % |
| Read through the page cache | 831 (811-842), 196 % | 854 (845-860), 194 % | 591 (591-591), 41 % | 1476 (1474-1476), 94 % |
| Write + `fsync` | 1125 (1078-1155), 196 % | 1134 (1124-1140), 198 % | 543 (540-543), 45 % | 1191 (1186-1191), 105 % |
| Create 5000 files of 4 KB, files/s | 4834 (4678-5021), 168 % | 5408 (5368-5412), 156 % | 2287 (2276-2349), 16 % | 2321 (2268-2329), 16 % |
| List and stat them, files/s | 105,624 (104,124-109,930), 62 % | 108,006 (106,209-108,757), 43 % | 222,300 (221,130-228,863), 44 % | 214,263 (208,717-221,427), 44 % |

Packets of 1300 bytes:

| Test | Before | `2a2f122` |
|---|---|---|
| Read, `O_DIRECT` | 605 (595-606), 177 % | 608 (597-608), 159 % |
| The same again | 3910 (3901-3938), 168 % | 4004 (4003-4008), 172 % |
| Read through the page cache | 576 (568-583), 192 % | 582 (580-586), 189 % |
| Write + `fsync` | 611 (610-611), 196 % | 612 (607-617), 196 % |
| Create 5000 files of 4 KB, files/s | 4591 (4354-4734), 172 % | 5170 (5003-5206), 161 % |
| List and stat them, files/s | 99,895 (98,819-104,593), 21 % | 103,370 (98,967-107,460), 40 % |

`iperf3` gave the same as in the entry before. CPU of the client machine in seconds per GB, from the medians:

| 8 KB | Before | `2a2f122` | NFS, 1 connection | NFS, `nconnect=8` |
|---|---|---|---|---|
| Read, `O_DIRECT` | 1.84 | 1.73 | 0.54 | 0.49 |
| Read through the page cache | 2.42 | 2.33 | 0.71 | 0.65 |
| Write + `fsync` | 1.78 | 1.79 | 0.85 | 0.90 |

- **Creating small files is 12 to 13 % faster**, with less CPU.
- **Reads take 3 to 6 % less CPU per byte**, with packets of 1300 bytes and `O_DIRECT` 11 %. Writes take
  the same here.
- **The CPU of the client is still the limit with 8 KB.** NFS needs 3.2 to 3.6 times less per byte for
  reads and 2.0 to 2.1 times less for writes. With 8 connections it is faster through the page cache
  (1.7 times) and a little for writes, and slower with `O_DIRECT`.

### 2026-12-29, two machines in EC2, with the shorter path of a read

`b43e2d6` (all of PR 114) and `4defaa4` before the PR, on two new machines, everything else as in the entry
above. The network was another one: `iperf3` gave 9.5 Gbit/s for one TCP flow, not 5, and 12.4 for four
again. So compare NFS only within this entry. Packets of 8 KB:

| Test | Before | `b43e2d6` | NFS, 1 connection | NFS, `nconnect=8` |
|---|---|---|---|---|
| Read, `O_DIRECT` | 1137 (849-1149), 189 % | 1057 (1056-1147), 185 % | 1134 (1134-1134), 44 % | 1472 (1471-1472), 56 % |
| The same again | 4512 (4471-4633), 163 % | 4618 (4402-4652), 159 % | 1134 (1134-1134), 43 % | 1477 (1477-1477), 58 % |
| Read through the page cache | 868 (857-887), 195 % | 913 (881-915), 193 % | 1135 (1135-1135), 64 % | 1364 (1253-1477), 84 % |
| Write + `fsync` | 1220 (1204-1254), 198 % | 1252 (1238-1274), 194 % | 968 (967-968), 76 % | 1198 (1189-1200), 106 % |
| Create 5000 files of 4 KB, files/s | 5101 (5072-5154), 173 % | 5878 (5858-6017), 153 % | 4490 (4414-4499), 22 % | 4431 (4308-4490), 23 % |
| List and stat them, files/s | 118,897 (118,164-119,411), 48 % | 118,185 (117,085-120,125), 47 % | 236,926 (229,302-241,951), 92 % | 238,909 (232,757-240,407), 93 % |

Packets of 1300 bytes:

| Test | Before | `b43e2d6` |
|---|---|---|
| Read, `O_DIRECT` | 603 (602-607), 170 % | 584 (581-602), 149 % |
| The same again | 4029 (3966-4046), 163 % | 4028 (3971-4048), 167 % |
| Read through the page cache | 580 (529-605), 191 % | 574 (528-598), 181 % |
| Write + `fsync` | 611 (611-615), 194 % | 614 (612-617), 195 % |
| Create 5000 files of 4 KB, files/s | 4898 (4760-5029), 174 % | 5630 (5616-5699), 160 % |
| List and stat them, files/s | 111,933 (105,012-114,901), 46 % | 118,088 (115,664-118,551), 46 % |

- **The PR gains far less here than on one machine at 10 Gbit/s**, where the client took 27 to 32 % less CPU
  for reads. Both versions fill the 2 CPUs here. Presumably threads that are always behind find more work at
  once and sleep less, so there is less to save: on one machine without a limit the gain is smaller too.
- **Creating small files is 15 % faster**, reads through the page cache 5 %, writes 3 %.
- **Reads with `O_DIRECT` did not get faster**: the medians are 7 % apart, but one of the rounds before the
  PR gave 849 MB/s, so 3 rounds do not tell.
- **NFS needs 3.4 to 4.6 times less CPU per byte for reads** and 1.8 to 2.0 times less for writes. With one
  connection it is as fast as `O_DIRECT` and 1.2 times as fast through the page cache.

### 2026-12-29, loss and a long round trip

One computer (the machine above), client and server in network namespaces, `netem` on the way between them, with
the loss in each direction and a queue of two round trips or more. Files in memory, RelWithDebInfo, default
settings; packets of 1300 bytes at 1 Gbit/s and of 8 KB at 10 Gbit/s. Before: master with PR 114. After: with PR 115.
First a read with `O_DIRECT` for 12 s or 1 GB, then a write of another file for 8 s or 512 MB with
`fsync`, both with the time to reach the speed. Medians of 3 runs in MB/s (lowest-highest):

| Link, loss each way, round trip | Read before | Read after | Write before | Write after |
|---|---|---|---|---|
| 1 Gbit/s, 1 %, 100 ms | 31.7 (30.2-43.3) | 89.0 (87.9-89.7) | 6.3 (5.8-12.9) | 73.2 (68.4-74.8) |
| 1 Gbit/s, 2 %, 100 ms | 17.5 (15.2-21.0) | 85.8 (77.7-86.6) | 4.1 (3.3-16.1) | 69.0 (68.0-69.0) |
| 1 Gbit/s, 5 %, 100 ms | 2.8 (2.6-3.0) | 66.6 (64.3-69.0) | 1.3 (1.2-1.8) | 52.1 (34.3-52.9) |
| 1 Gbit/s, 2 %, 20 ms | 98.6 (92.6-102.8) | 106.6 (105.1-107.4) | 81.2 (76.7-84.6) | 106.6 (105.2-107.2) |
| 10 Gbit/s, 2 %, 100 ms | 44.3 (42.9-49.9) | 162 (157-188) | 24.8 (24.3-30.8) | 96.6 (88.8-98.3) |
| 10 Gbit/s, 2 %, 20 ms | 260 (244-261) | 483 (398-644) | 257 (255-261) | 438 (418-458) |

All files written were right. A link of 1 Gbit/s carries 113 MB/s of data. In the second half of the read, without the start, it was 96 to 111
after the change at 1 Gbit/s, and 274 and 629 at 10 Gbit/s with 100 and 20 ms. `--max-unsynced` limits the writes over 100 ms: see below.

Others on the link of 1 Gbit/s with 2 % and 100 ms, memory to memory: TCP with CUBIC, which NFS uses, 0.2 with one
connection and 1.5 with 8; QUIC (`quinn-perf`, `72f03d4`, 32 streams, windows of 64 MB) with CUBIC 0.1, with BBR 107, later 118.
With one stream `quinn` closed the connection ("too many gaps in stream buffer"). NFS itself was not measured, nor TCP with BBR.

A link that loses packets only because it is full (round trip 40 ms, no queue, 49 MB/s at most): reads 41 on
both, a write 40 on both, a write right after a read 27 to 32 on master and 39 on the branch.

After merging PR 114, a link of 10 Gbit/s with packets of 8 KB, medians of 3 runs (lowest-highest). A read of 1 GB, a
write of 512 MB with `fsync`. With a long round trip much of the time goes to the start:

| Round trip, loss each way | Read | Its second half | Write | Write, `--max-unsynced=256M` |
|---|---|---|---|---|
| 1 ms, 0 % | 1178 (1178-1178) | 1186 | 1167 (1166-1169) | 1168 (1163-1168) |
| 100 ms, 0 % | 385 (378-389) | 710 | 291 (290-293) | 362 (342-584) |
| 100 ms, 2 % | 154 (128-166) | 265 | 98 (92-100) | 237 (226-245) |

The tables above are from before these further changes. Files of 3 GB (read for at most 12 s, as the write), 10 Gbit/s, 8 KB, a round trip of 100 ms, 2 % each way,
`--max-unsynced=256M`, and after the change `--network-memory=512M`. Medians of 3 runs in MB/s (lowest-highest):

| | Read | Its second half | Write |
|---|---|---|---|
| Master with PR 114 | 45 (28-46) | 62 | 51 (42-53) |
| The speed control and the larger pools | 289 (272-308) | 460 | 496 (486-514) |
| and acks repeated | 141 (119-286) | 212 | 485 (477-494) |
| and a second copy of repeated packets | 384 (364-394) | 630 | 595 (585-600) |
| and one slow block does not narrow `ReadAhead` | 383 (365-411) | 627 | 629 (590-631) |

- A block took 0.45 s on average: each time a packet gets lost all after it wait 125 ms, and among so many there is
  nearly always one that is lost two or three times in a row.
- Repeated acks bring the packets that arrive twice from 2 % to 0, the copies bring them back to 2 %.
- Reads sometimes fell to 119 to 144 without the last two changes: `ReadAhead` asked for a quarter after one slow block. With the
  copies alone that did not happen in 3 runs, so the last change is covered by its unit test, not by these numbers.
- With `--max-unsynced=512M --network-memory=1G` a write reached 770 and 807 (2 runs).

Without loss and delay nothing changed against master with PR 114 (before the further changes, not measured again), packets of 8 KB: 5 rounds at 10 Gbit/s and 6 at
full speed, speed and CPU are within the noise.

### 2026-12-30, the start of a large read with a long round trip

`netem` on one machine (its CPU and kernel: see "Machine"), 10 Gbit/s, packets of 8 KB, a round trip of 100 ms, loss each way, a file of 1 GB read once
with `O_DIRECT`, default settings. RelWithDebInfo, before: master `b8722da`. MB/s, median (lowest-highest); 6 runs of the read with loss, 3 of the others:

| | Before | After | Second half, before | after |
|---|---|---|---|---|
| Read, 2 % | 225 (217-237) | 319 (294-333) | 407 | 541 |
| Read, no loss | 440 (399-447) | 544 (530-544) | 808 | 1070 |
| Write of 512 MB with `fsync`, 2 % | 118 (116-121) | 121 (116-121) | | |

- A log line each 100 ms showed the server waiting for requests most of the time at the start. The read-ahead grew when the reader came to its end,
  and a lost packet stopped the reader for one or more round trips.
- Growing with the blocks that arrive gave about 260 instead of 225, twice as fast 272. The rest came from the send window, which
  did not grow in a round in which the server ran out of data once, even if the window had been full.
- Doubling after an eighth of the blocks instead of a quarter was not faster. A read-ahead of 128 MB from the start gave 320 without the
  change of the send window, but it would fetch that much for a reader of the first kilobytes.
- Loopback did not change (5 rounds, all within the noise).

### 2026-12-30, more unsynced data for writes with a long round trip

`netem` on one machine, packets of 8 KB, a round trip of 100 ms, loss each way. One file of up to 2 GB, written for at most 12 s, then `fsync`; MB/s
with the `fsync`. RelWithDebInfo, master `336b23c` with its default `--max-unsynced` of 32 MB against 256 MB, 3 runs (1 at 100 Mbit/s):

| | 32 MB | 256 MB |
|---|---|---|
| 10 Gbit/s, 2 % | 132 (131-132) | 412 (396-426) |
| 10 Gbit/s, no loss | 291 (291-291) | 748 (748-748) |
| 100 Mbit/s, no loss | 11.6 | 11.6 |
| The `fsync` alone, 100 Mbit/s | 2.7 s | 22 s |

- With 32 MB the client waited for data 100 % of the time after the first 0.7 s, with half of the send window empty: the application waited for answers.
- 64 MB gave 242 and 499 (2 % and no loss, 1 run each), 128 MB 351 and 748, 512 MB no more than 256: then the server's receive window
  is the limit (`--network-memory`).
- The client takes 1134 MB at start instead of 918. Loopback did not change (5 rounds, all within the noise).

### 2026-12-30, what holds a large file back with 2 % loss

`netem` on one machine, 10 Gbit/s, packets of 8 KB, a round trip of 100 ms, loss each way. A file of 4 GB, the client's cache on disk limited to
1 GB, server and cache on a RAM disk. One thread reads or writes 1 MB after the other, a read with `O_DIRECT`. A write was compared whole
with the file on the server, of a read the first 8 bytes and the last 4 KB of each MB. RelWithDebInfo, before: `9b02576`. MB/s (10^6 bytes), medians of 5 runs with loss, both of 2 without:

| | Before | After | After the first 2 s, before | after |
|---|---|---|---|---|
| Read, 2 % | 479 (448-495) | 569 (510-607) | 565 | 676 |
| Write + `fsync`, 2 % | 499 (493-504) | 736 (698-775) | 562 | 930 |
| Read, no loss | 958, 958 | 943, 957 | 1240 | 1239 |
| Write + `fsync`, no loss | 930, 942 | 915, 925 | 1176 | 1142 |

- Among the 15000 packets of a round trip some are always lost, and what comes after waits about 125 ms for the next try. So
  data is on its way for 225 ms, not 100: about 280 MB at 10 Gbit/s.
- The server received into half of `--network-memory`, 128 MB, and the client waited for its window all the time. Now all of it: 256 MB.
- A read waited for its requests too: a lost one holds up all after it. They go twice now (`InFlightQueue::SmallPayload`), before only while at most
  32 packets were on their way.
- `--network-memory` and `--max-unsynced` of 512 MB gave 760 for a write, of 1 GB 811 (1 run each, before the change). A read did not gain from
  512 MB alone (1 run): `--cache-memory` limits it too, see the next entry.
- Loopback did not change (5 rounds, all within the noise).

### 2026-12-30, more memory for reads on the client

The same setup. Before: `430c512`, `--network-memory` of 256 MB and `--cache-memory` of 500 MB by default. After: 320 MB and 512 MB, so that a read may
have 256 MB on its way (`ReadAhead::Max`), not 205. MB/s, medians of 5 runs of a read with loss, both of 2 for the rest:

| | Before | After | After the first 2 s, before | after |
|---|---|---|---|---|
| Read, 2 % | 479 (463-485) | 542 (517-556) | 560 | 674 |
| Read, no loss | 946, 946 | 946, 957 | 1240 | 1240 |
| Write + `fsync`, 2 % | 495, 497 | 495, 496 | 570 | 568 |
| Client's RSS at start, packets of 1300 bytes / 8 KB, MB | 1351 / 1167 | 1450 / 1250 | | |

- With the changes of the entry before, set by options: 523 (498-545) before and 571 (549-696) after, 5 runs each.
- With 2 % loss the client had as much on its way as it may nearly all the time.
- `--network-memory=512M --cache-memory=1G` gave 667 against 582 (3 runs each). `ReadAhead::Max` of 512 MB on top gave 688: within the noise.
- A third copy of lost packets did not help reads. Copies of requests also while there is more to send made some runs collapse to 90 to 180 MB/s.
- Loopback did not change (5 rounds, all within the noise).

### 2026-12-31, reads that do not wait for a lost packet of another one

`netem` on the loopback interface of one machine (see "Machine"), 10 Gbit/s, packets of 8 KB, a round trip of 100 ms, 2 % loss each way,
`O_DIRECT`, default settings but `--cache-size=1G`, files and cache on a RAM disk, 8 s for each test with a new server and client. All bytes were
compared with the server's file: no mistake. RelWithDebInfo, before: master `8a516d1`, after: `bd7ebf1`. Median (lowest-highest) of 5 rounds, taken in turn;
MB/s are after the first 2 s:

| | Before | After |
|---|---|---|
| Random reads of 4 KB, 16 threads, mean time | 129 ms (123-131) | 104 ms (102-105) |
| The same, 95 % take less than | 230 ms (227-230) | 107 ms (106-110) |
| 8 files of 384 MB at once, a process each | 683 MB/s (639-715) | 847 MB/s (756-887) |
| Random reads of 4 KB, 4 threads, while a large file is read: mean time | 203 ms (178-234) | 173 ms (145-189) |
| The same, 95 % take less than | 608 ms (562-785) | 457 ms (346-545) |
| The large file meanwhile | 740 MB/s (679-853) | 718 MB/s (684-887) |
| One file of 3 GB, one thread | 700 MB/s (627-819) | 763 MB/s (722-874) |

- One reader in order gains nothing that can be told from the noise: it stands at the lost block anyway. Two runs of another script with 4 GB gave
  651 and 681 MB/s before, 662 and 671 after (from the start).
- Without loss, the same link, 3 rounds of the version before the next point: nothing changed (one file 1178 and 1219 MB/s, random reads 100 ms).
- Loopback, 5 rounds: with packets of 1300 bytes `O_DIRECT` reads 2383 (2344-2391) before, 2330 (2313-2373) MB/s after; 9 rounds before
  that 2349 (2308-2378) and 2330 (2304-2356). So it may cost 1 or 2 %. With 8 KB 2867 and 2865. The other tests are within the noise.
  To look at every packet for a message out of order, and to count those of each message also when nothing was lost, cost 2.4 %.
- A script that compares the data with Python's `memoryview` reads at most 400 MB/s: compare with `memcmp`.

### Small operations with delay and loss

`netem` on one machine, packets of 1300 bytes, a round trip of 100 ms, 2 % lost each way; 20 to 30 operations in a run, 2 runs with
loss and 1 without. Mean in ms, and the worst with loss. Before: master `737c28d`. After: all blocks of a read asked for at once, and packets of small messages
sent twice.

| | No loss | 2 % loss | Worst |
|---|---|---|---|
| Read 60 KB over the end of a block | 203 → 103 | 264 → 124 | 583 → 233 |
| Read 60 KB within a block | 103 → 103 | 128 → 126 | 482 → 249 |
| Read 32 KB | 100 → 100 | 118 → 101 | 351 → 110 |
| Read 4 KB | 100 → 100 | 113 → 101 | 351 → 110 |
| Copy 20 KB (`copy_file_range`) | 100 → 100 | 111 → 101 | 261 → 109 |
| Write 4 KB and `fsync` | 100 → 100 | 120 → 101 | 351 → 108 |

The client knows the zeros its own truncate leaves, so a read of them does not wait for the server. A round trip of 100 ms without
loss, before (master `89f56e3`) and after this change alone. `fsx` does random operations on one file and compares every read:

| | Before | After |
|---|---|---|
| 1000 operations of `fsx` with `O_DIRECT`, without `copy_file_range` (2 seeds) | 6.5 s, 6.6 s | 0.2 s, 0.4 s |
| generic/075, one run | 199 s | 181 s |
| generic/112, one run | 207 s | 171 s |
| generic/263, one run | 361 s | 280 s |
| generic/760, one run | 322 s | 244 s |
| generic/091, one run | 645 s | 479 s |

What is left there is mostly `copy_file_range`, which waits for the server, then reads of what was copied, and `msync`. Without delay these
tests take 2 to 9 s.

Copies of up to 128 KB the client has the bytes of are ordinary writes. Same conditions, before (the change above) and after:

| | Before | After |
|---|---|---|
| 1000 operations of `fsx` with `O_DIRECT` (2 seeds) | 10.2 s, 9.6 s | 0.5 s, 0.3 s |
| generic/075, one run | 181 s | 70 s |
| generic/112, one run | 171 s | 72 s |
| generic/263, one run | 280 s | 119 s |
| generic/760, one run | 244 s | 4 s |
| generic/091, one run | 479 s | 6 s |

075, 112 and 263 write through `mmap` too and call `msync`, which has to wait for the server: that is what is left. Without delay a
copy of up to 20 KB takes 0.1 ms, before and after.

A directory with more than 1000 entries is sent in parts, as the application looks up names in it. No listing before, files of 16 KB (read) and
100 bytes, random order, one run each, `b17ac3c` against the change:

| | Before | After | No delay, before | after |
|---|---|---|---|---|
| read 300 of 2000 files | 60.2 s | 4.5 s | | |
| read 2000 of 2000 files | 200 ms each | 4.4 s | 0.69 s | 0.33 s |
| the same, 16 threads | more than 150 s | 2.5 s | 0.39 s | 0.31 s |
| the same, 16 threads, 2 % loss each way | more than 150 s | 5.7 s | | |
| `stat` of 300 of 15000 files | 30.1 s | 1.7 s | 39 ms | 153 ms |
| `stat` of 3000 of 15000 files, 16 threads | more than 150 s | 1.8 s | 0.37 s | 0.24 s |
| create 100 files among 15000 | 10.5 s | 2.2 s | 34 ms | 167 ms |
| first `ls -l` of 2000 files | 1.26 s | 1.25 s | 61 ms | 56 ms |
| first `ls -l` of 15000 files | 8.0 s | 8.0 s | 0.31 s | 0.31 s |

The first `ls -l` comes from these parts since the change after it, one run each, `880e280` against the change:

| | Before | After | 2 % loss each way, after | No delay, before | after |
|---|---|---|---|---|---|
| 2000 files | 1.24 s | 0.33 s | 0.38 s | 57 ms | 43 ms |
| 15000 files | 8.0 s | 0.73 s | 0.85 s | 308 ms | 156 ms |

All 15000 names cost about 0.12 s once. That is what the few operations without delay pay for.

Then the server asked for the entries by their names in the open directory instead of by the whole path (`1202616` against the change,
no delay, 3 runs each, medians, Linux 7.3):

| | Before | After |
|---|---|---|
| `stat` of 300 of 15000 files | 155 ms | 126 ms |
| first `ls -l` of 2000 files | 42 ms | 36 ms |
| first `ls -l` of 15000 files | 154 ms | 144 ms |
| CPU time of the server's main queue for 180000 entries, 2 runs | 989, 998 ms | 739, 746 ms |

With a round trip of 100 ms the difference is within the noise.

A program that only creates files in a directory nobody looked at: a create by the server made the client forget the directory's
mode, which it needs to create the next one itself. 4 KB files right after the mount, `f1f3e85` against the change, two runs each (one
for the second row):

| | Before | After | No delay, before | after |
|---|---|---|---|---|
| 1000 files, 16 threads | 0.90, 0.90 s | 0.30, 0.30 s | 267, 264 ms | 166, 144 ms |
| 300 files (1000 without delay), one thread | 0.84 s | 0.24 s | 277, 275 ms | 188, 185 ms |

The client keeps the attributes a listing brings, so the kernel's `getattr` after a read does not go to the server. A round trip of
100 ms without loss, one run each, before and after this change alone:

| | Before | After |
|---|---|---|
| Read 20 small files of a listed directory, one after another | 4.0 s | 2.0 s |
| `ls -l` of 50 symbolic links | 9.5 s | 5.5 s |
| `cp -r` of 20 small files, both on the mount | 3.9 s | 2.6 s |

A listing also brings the targets of symbolic links: `ls -l` of 50 links goes from 5.5 s to 0.5 s, same conditions.

The first lookup in a directory brings everything in it (at most 1000 entries). Files of 4 KB, the application's time, same conditions:

| | Before | After |
|---|---|---|
| Create 50 files in a directory the client does not know | 5.1 s | 0.21 s |
| Read 20 small files of such a directory, one after another | 4.1 s | 2.2 s |
| Append to a file there, change 100 bytes, rename it | 0.1 s each | below 1 ms each |
| Write a new file, `fsync`, rename it over another | 0.2 s | 0.1 s |

A notification brings the attributes the file has now. `stat` of 20 files, one after another, a second after they changed on the
server: 2.0 s before, 1 ms after, both for changed files, for a `chmod` and for new files (2.1 s before). Reading them
still takes a round trip each.

A directory whose names the client knows is listed without the server. Same conditions, the second time and later:

| | Before | After |
|---|---|---|
| `ls` of 1000 files | 0.71 s | 3 ms |
| `ls -l` of them | 0.73 s | 16 ms |
| `ls` of 200 files and 100 directories | 0.41 s | 2 ms |
| `ls -l` of them, the attributes of the directories are asked for | 0.41 s | 0.11 s |
| `ls` of 3000 files | 1.7 s | 6 ms |
| `ls -l` of 1000 files after a `stat` of one | 0.73 s | 17 ms |

The first listing brings the whole directory with the `opendir`, and a walk through a tree brings the next directories in
advance. Same conditions, nothing known to the client (one run before, three after, within 2 %):

| | Before | After |
|---|---|---|
| `find`, 20 directories with 10 files each | 8.1 s | 0.41 s |
| `ls -lR` of the same | 8.1 s | 0.21 s |
| `find`, a tree of 69 directories, 3 levels | 22.9 s | 0.94 s |
| first `ls` of 300 files | 0.51 s | 0.11 s |
| first `ls` of 1000 files | 0.82 s | 0.23 s |
| first `ls` of 3000 files, too many to be sent at once | 1.9 s | 1.9 s |

Small files that are read one after another are fetched in advance. Same conditions, one run each (the last row before all of these changes: 7.4 s):

| | Before | After |
|---|---|---|
| read 200 files of 4 KB | 20.3 s | 1.2 s |
| `grep -r`, 20 directories with 10 files each | 20.4 s | 1.1 s |
| read 20 files of 100 KB | 2.5 s | 0.93 s |
| `cp -r` from the server, 5 directories with 10 small files each | 5.3 s | 0.63 s |

The same for files that are read in no order. 10 directories with 100 files of 1 to 16 KB, each file read once, RTT 100 ms, packets of
8 KB, `0164728` (master) against the change, one run of each:

| | Before | After |
|---|---|---|
| 1000 files, one after another | 101.8 s | 6.5 s |
| 1000 files, 16 threads | 6.6 s | 1.6 s |
| 100 files of one directory, one after another | 10.1 s | 0.92 s |
| 1000 files, 16 threads, 2 % loss each way | 13.1 s | 3.2 s |
| 2000 files of 16 KB in one directory (after a listing), one after another | 100 ms each | 4.6 s |
| the same, 16 threads | 12.8 s | 2.2 s |
| 20 files out of 1000 in a directory (nothing is fetched for them) | 2.1 s | 2.1 s |

Without delay, the 1000 files one after another take 0.20 s instead of 0.26 s. With 16 threads they take 133 ms instead of 98 ms (mean of
6) on a new connection, which has not found its speed when 1 MB is asked for at once, and 102 instead of 90 ms after 200 MB.

A large file is as fast as before all of this. 3 GB, 10 Gbit/s, packets of 8 KB, 2 % loss each way, `--max-unsynced=256M
--network-memory=512M`, server and cache on a RAM disk, mean of 3 runs in turn, `9f361de` against `737c28d` (master):

| | Before | After |
|---|---|---|
| read, RTT 100 ms | 369 MB/s | 390 MB/s |
| write with `fsync`, RTT 100 ms | 472 MB/s | 475 MB/s |
| read, RTT 20 ms | 940 MB/s | 973 MB/s |
| write with `fsync`, RTT 20 ms | 1056 MB/s | 1059 MB/s |

Nor did anything get slower without a network. `bench/run.sh`, 5 rounds, `3bd2bf3` against `737c28d` (master), median:

| | 1300 bytes, before | after | 8 KB, before | after |
|---|---|---|---|---|
| Read, `O_DIRECT`, MB/s | 2338 | 2357 | 2805 | 2848 |
| Read through the page cache, MB/s | 1603 | 1609 | 1674 | 1649 |
| Write + `fsync`, MB/s | 1558 | 1570 | 1890 | 1877 |
| Create files of 4 KB, files/s | 5946 | 6096 | 6099 | 6380 |
| Random reads of 4 KB, reads/s | 19899 | 19755 | 23359 | 23466 |

The same two versions over loopback, median of 3 runs in turn:

| | Before | After |
|---|---|---|
| `ls -lR`, 40 directories with 100 files each | 128 ms | 78 ms |
| the same again | 109 ms | 61 ms |
| read 2000 files of 4 KB in order | 387 ms | 218 ms |
| read 2000 other files in random order | 381 ms | 379 ms |
| read the first 2000 again | 266 ms | 120 ms |

A read of more than 32 KB brings its whole block of 128 KB, about 100 packets: too many for copies.

## What limits it

On one machine it is mostly the memory: client, server and the "network" share it. Reading 1 GB
with `O_DIRECT` and packets of 8 KB, files on tmpfs, with stages left out one after the other
(trial builds of the code of `edbb236`), in bytes per byte of the file:

| | MB/s | Read from RAM | Written to RAM |
|---|---|---|---|
| Everything | 2672 | 8.4 | 3.7 |
| The server does not read the file | 3234 | 6.8 | 2.7 |
| ... and the client writes no cache file | 3675 | 5.7 | 2.2 |
| ... and the reply is not copied from the packets | 4060 | 4.7 | 2.1 |

- The kernel of this CPU copies with `rep movsq`, which writes freshly written data to RAM even if
  it fits the CPU's cache.
- Through the page cache the kernel gives one thread of a FUSE file about 2300 MB/s at most: it adds
  pages of 4 KB one by one. `KernelReadAhead` does it on other threads for a reader that goes through a file in order.
- Client and application on one half of the CPU and the server on the other: writes are about 18 %
  faster than with everything shared, since each half has an L3 cache of its own.

### How many bytes of RAM a byte of the file takes

`22385f4` without a key, 2026-12-31, read + written by the whole machine; how many rounds was not noted. On the disk
(NVMe, btrfs with checksums) also both caches:

| Test | tmpfs, 8 KB | tmpfs, 1300 | Disk, 8 KB | Disk, 1300 |
|---|---|---|---|---|
| Read, `O_DIRECT` | 11.2 | 13.1 | 14.4 | 17.2 |
| Read through the page cache | 16.1 | 18.4 | 19.4 | 22.1 |
| Write + `fsync` | 14.6 | 17.1 | 15.9 | 18.0 |

- Encryption added 2.3 to 4.6 to reads and 3.8 to 6.5 to writes, before data was written past the cache.
- 1.6 bytes of a write are `dd` itself, which reads the source file. From a buffer in the CPU's cache a write takes 13.0 (8 KB,
  2318 MB/s) and 15.6 (1300 bytes, 1786 MB/s).
- Checksums of btrfs cost some speed. Without them (`chattr +C`) and with, 8 KB: read `O_DIRECT` 2372 and 2063 MB/s, page cache
  1615 and 1529, write 1728 and 1625. All other entries with btrfs have them.

### With a key it is no longer only the memory

`O_DIRECT` reads on tmpfs, 8 KB packets, `--compression=never`, 2 runs that differ by less than 2 %. "After" is a
trial build: past the cache, and with the packets taken late (see "What did not help"), so the committed code is a
little slower:

| | MB/s | RAM, GB/s | RAM bytes per byte | CPU cycles per byte | Instructions per cycle |
|---|---|---|---|---|---|
| No key | 2760 | 33.8 | 11.7 | 13.5 | 0.29 |
| Key, before | 2140 | 32.4 | 14.4 | 18.1 | 0.56 |
| Key, after | 2290 | 29.9 | 12.4 | 16.9 | 0.63 |
| Key, after, two readers together | 2230 | 34.5 | 14.7 | | 0.57 |

- 14 % less traffic gave 7 % more speed. One reader no longer uses all the memory gives (33 to 35 GB/s).
- The speed now follows the cycles per byte. The 12 hardware threads (6 cores) are about 80 % busy in all three cases,
  and few instructions per cycle suggest that they mostly wait for the memory: its delay remains when there is less traffic.
- No single thread is the limit: the busiest takes 64 % of a core, and a second reader does not add speed.
- So the next gain has to save cycles too. A key adds 3.4 per byte: AES on both sides, the copy out of the buffer, passing work
  between threads. How they share it was not measured.
- With server and client on two machines each has a CPU and memory of its own, so none of this need hold there.

### Mistakes when measuring

- `tc tbf` with a `burst` of 1 MB lets `SpeedController` see 20 times the real speed, and most of what is sent twice comes
  from that. With 128 KB it does not.
- A comparison after a failed build measures the old program twice. Compare the binaries (`cmp`) first.
- The same program measured against itself differed by up to 2 %.
- Up to `b787b63` the client of `link.py` ran with `--cache-memory=256M`, half the default, and a read asks for at most half of that
  ahead. So it measured reads with a long round trip too slow: both versions of a comparison alike, but not what a user gets. Writes do not
  depend on it. The same program (`b787b63`), 10 Gbit/s, 2 % loss each way, a file of 1 GB with the start, MB/s, 5 rounds:

  | Round trip, packets | With 256 MB | With the default of 512 MB |
  |---|---|---|
  | 50 ms, 8 KB | 671 (549-692) | 734 (714-804) |
  | 50 ms, 1300 bytes | 528 (477-535) | 539 (475-584) |
  | 100 ms, 8 KB | 340 (319-363) | 446 (427-482) |
  | 100 ms, 1300 bytes | 294 (282-310) | 377 (361-382) |

  Without the first 3 s a read with 8 KB and 100 ms gives about 830 MB/s with the default (6 rounds), and about 430 with 256 MB (one run).

## What did not help

Trials that are not in the code, measured on the machine above between 2026-12-24 and 2027-01-01 with
the code of that day. Compare only the numbers within one line.

| Trial | Result |
|---|---|
| Data put into the page cache by 4 threads of the client (`fuse_lowlevel_notify_store`) | 4396 against 2365 MB/s if the client has the data, 2059 against 1828 from the server. But 2 of 32,000 writes beside a reader were lost, and 6 of 16 clients killed while a file was read hung in the kernel |
| FUSE over io_uring (libfuse built with liburing) | One file about 1410 against 1450 MB/s, read again from the client's cache 1463 against 2355 MB/s, small files 4489 against 4822 per second. Each CPU has a thread and buffer of its own, and the scheduler moves the application |
| Reading from `/dev/fuse` straight into the packets (`readv`) | 1091 against 1340 MB/s with a buffer; with packets of 8 KB 1806 against 1964. It saves a copy, but the kernel pins the memory of each piece anew, and the buffer is warm |
| Replies straight from packets of 8 KB, not gathered first | 2092 against 2359 MB/s with `O_DIRECT` |
| Replies from memory where a block lies in one piece, or in pieces of 56 KB, as if packets were received that way (simulated with other memory) | At 10 Gbit/s 1.71 to 1.73 against 1.72 s of CPU per GB through the page cache, 1.38 to 1.39 against 1.35 with `O_DIRECT`. The copy that gathers the packets costs because the data is not in the CPU's cache; without it the kernel's copy pays for that |
| `O_DIRECT` for the client's cache file | The first read of 2 GB 10 to 30 % faster on ext4, XFS and btrfs without checksums, the same with them. Reading again falls from 10,700 to between 2300 and 3800 MB/s |
| `RWF_DONTCACHE` for the server's writes on btrfs | 1092 against 1602 MB/s |
| Several threads writing one file through the page cache | The same: the kernel lets in one at a time |
| Blocks that wait for the cache file and follow each other, written with one call of up to 1 MB | 1015 instead of 128 KB per call, but the same speed (`O_DIRECT` 2747 against 2768 MB/s with 8 KB, 2265 against 2286 with 1300 bytes) and the same load of the thread, about 49 % of a CPU. The copy costs, not the calls. The disk gets the same requests, 125 KB each (btrfs) |
| A shorter queue on a link of 10 Gbit/s with a round trip of 0.1 ms, which grows to 2 to 3 ms under load: a smaller reserve for the threads (`ProcessingTime` in `SpeedController`, 2 ms) | With 1 ms the round trip halves, but reads with 1300 bytes fall from 856 to 797 MB/s, with 0.5 ms to 608. Without the gain of the window two connections no longer share the link evenly: the second got 32 to 74 % |
| The same: the speed measured over at least 5 ms, not over one round trip | The window is 20 % smaller with 1300 bytes (the speed is taken for 1.1 instead of 1.5 times the real one), the throughput the same. But with 2 ms and 2 % loss writes fall from 735 to 608 MB/s: a try for more speed (`CruiseStep::Try`) is shorter than that. Over 2 ms the window is 8 % smaller, and the round trip within the noise |
| The client's cache of one file in several files | At most 11 % faster, for a rework of journal, recovery and eviction |
| Less read-ahead, so that the data stays in the CPU's cache | 4 MB instead of up to 24: 6 to 7 % less traffic to the memory, the same speed. 1 or 2 MB are slower |
| Requests and blocks of 1 MB | 1534 against 1359 MB/s in order, but random reads took 2.4 times as long |
| A futex of our own in `LockedList` and for `SendThread` instead of `std::condition_variable_any` | 222 instead of 240 system calls per MB, but the same CPU per byte: those calls wake nobody and cost little |
| The shard replies to a read itself when nothing else waits for it | The client takes 3 % more CPU per byte at 10 Gbit/s with `O_DIRECT` and through the page cache, `O_DIRECT` at full speed 2582 against 2684 MB/s. It does not save sleeps |
| Larger steps of glibc's heap (`top_pad`, `trim_threshold`) | The same CPU per byte, though the heap makes 6 `mprotect` calls per MB |
| With a key, the server takes packets for the answer to a read just before it reads the file, so that they are still in the CPU's cache | 2.5 to 3.5 % faster `O_DIRECT` reads, 0.5 to 0.9 fewer bytes of RAM per byte (3 rounds). Left out: the scheduler would have to work in two ways |
| The kernel's writeback cache | `basic.list` of xfstests took 225 instead of 183 s |

`MSG_ZEROCOPY` cannot be judged here: over loopback the kernel copies anyway.

## Not measured

- Writes past the CPU's cache on ARM (`STNP`, `DC ZVA`), and with compression.
- Which stage of a write takes how much of its 17 to 18 bytes of RAM with a key.
- A real network with delay or loss: all of that was `netem` on one computer.
- How more than two connections share a link (only simulated), and the part of TCP at 10 Gbit/s or with BBR instead of cubic.
- ZFS, and ext4 or XFS on a partition of their own.

## A new entry

Commit first, so that the hash in the head of the table tells what was measured (`-dirty`: it does
not). Add the date, the options, and the machine if it is another one. Keep the old entries.
