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

# The server's files on a disk, in a folder that is deleted afterwards.
SHARE_DIR=/a/folder SimpleNetworkProtocol/bench/run.sh --packet-size 8K --tests write --server-options=--direct-writes
```

`run.sh` builds the server and the client (RelWithDebInfo, no sanitizers, no tests) in
`SimpleNetworkProtocol/build-bench`, whose binaries can be kept for `COMPARE`, and the image
`snp-bench-image`. `bench.py` runs in a privileged container: it mounts FUSE and tmpfs, and
counts the memory traffic. Nothing else should run meanwhile, and 8 GB of memory must be free. One
version takes about 20 s per round.

Server and client run on one machine and talk over `127.0.0.1`. The exported files and both cache
folders are on tmpfs with huge pages (`huge=always`; for small files and the cache of random reads with
normal ones), so neither a disk nor a network limits
them, but they share the CPU and the memory. Each test starts with a new server and client. The
result is the median of the rounds, with the lowest and the highest value.

| Test | What it does |
|---|---|
| Read, `O_DIRECT` | `dd bs=1M iflag=direct` of a file of 1 GB. The client's cache is empty |
| The same again | The same file once more: with 500 MB of cache in memory (13 MB in `41b12c7`) a half comes from there, the rest from the cache file |
| Read through the kernel's page cache | `dd bs=1M` of another file of 1 GB |
| Write + `fsync` | `dd bs=1M conv=fsync` of 1 GB into a new file |
| Create files of 4 KB | 10,000 new files in one folder, one after another, until the last `close`. The server may still write the last ones |
| Random reads | 16 processes, 400 reads of 4 KB each, all in different blocks of 128 KB |
| RAM bytes per byte | Read and written by the whole machine, without what it does when idle, per byte of the file. Counters of the memory controller, only on the CPU below |

## Results

### Machine

| | |
|---|---|
| CPU | AMD Ryzen 5 3600 (Zen 2), 6 cores, 12 threads, two L3 caches of 16 MB, governor `powersave`, `balance_performance` (`amd-pstate-epp`) |
| Memory | 32 GB DDR4-3200, gives 33-35 GB/s at most |
| Disk | Samsung 970 EVO Plus 1 TB (NVMe), btrfs with checksums and `compress=zstd:1` |
| System | Fedora 44, Linux 7.3.11-200.fc44, Docker 29.10.2 |
| Socket buffers | 4 MB (`net.core.rmem_max`, `wmem_max`): `sysctl.conf` was not applied |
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
- Through the page cache the kernel gives one reader of a FUSE file about 2300 MB/s at most: it adds
  pages of 4 KB one by one.
- Client and application on one half of the CPU and the server on the other: writes are about 18 %
  faster than with everything shared, since each half has an L3 cache of its own.

## What did not help

Trials that are not in the code, measured on the machine above between 2026-12-24 and 2026-12-29 with
the code of that day. Compare only the numbers within one line.

| Trial | Result |
|---|---|
| FUSE over io_uring (libfuse built with liburing) | One file about 1410 against 1450 MB/s, read again from the client's cache 1463 against 2355 MB/s, small files 4489 against 4822 per second. Each CPU has a thread and buffer of its own, and the scheduler moves the application |
| Reading from `/dev/fuse` straight into the packets (`readv`) | 1091 against 1340 MB/s with a buffer; with packets of 8 KB 1806 against 1964. It saves a copy, but the kernel pins the memory of each piece anew, and the buffer is warm |
| Replies straight from packets of 8 KB, not gathered first | 2092 against 2359 MB/s with `O_DIRECT` |
| `O_DIRECT` for the client's cache file | The first read of 2 GB 10 to 30 % faster on ext4, XFS and btrfs without checksums, the same with them. Reading again falls from 10,700 to between 2300 and 3800 MB/s |
| `RWF_DONTCACHE` for the server's writes on btrfs | 1092 against 1602 MB/s |
| Several threads writing one file through the page cache | The same: the kernel lets in one at a time |
| The client's cache of one file in several files | At most 11 % faster, for a rework of journal, recovery and eviction |
| Less read-ahead, so that the data stays in the CPU's cache | 4 MB instead of up to 24: 6 to 7 % less traffic to the memory, the same speed. 1 or 2 MB are slower |
| Requests and blocks of 1 MB | 1534 against 1359 MB/s in order, but random reads took 2.4 times as long |
| The kernel's writeback cache | `basic.list` of xfstests took 225 instead of 183 s |

`MSG_ZEROCOPY` cannot be judged here: over loopback the kernel copies anyway.

## Not measured

- Two machines. On one, client and server share the memory, which limits large reads.
- A network with delay or loss.
- NFS on the same machine, the reference for the goal of this project.
- ZFS, and ext4 or XFS on a partition of their own.

## A new entry

Commit first, so that the hash in the head of the table tells what was measured (`-dirty`: it does
not). Add the date, the options, and the machine if it is another one. Keep the old entries.
