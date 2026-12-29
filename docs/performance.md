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
folders are on tmpfs with huge pages (`huge=always`), so neither a disk nor a network limits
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
| Create files of 4 KB, files/s | 1085 (1061-1112) | 912 (895-968) | 923 (913-979) |
| Random reads of 4 KB, 16 processes, reads/s | 9588 (9408-9709) | 16842 (16388-17120) | 16819 (16383-17264) |

**Two things are slower than in `master`**, and it is not known why: files of 4 KB are created
about 15 % slower, and a file is read again from the client's cache about 15 % slower.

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
| Create files of 4 KB, files/s | 949 (925-974) | 962 (903-967) |
| Random reads of 4 KB, 16 processes, reads/s | 18454 (17977-18644) | 18533 (18425-18672) |

### 2026-12-29, the server's files on a disk

Write + `fsync` of 1 GB with packets of 8 KB, MB/s, 5 rounds. On the disk above, btrfs with checksums:

| | `edbb236` | `60d7a60` |
|---|---|---|
| Through the page cache | 1559 (1508-1637) | 1557 (1369-1603) |
| `--direct-writes` | 1714 (1682-1761) | 1497 (1159-1504) |

Other file systems, in images of 4 GB on the same disk (loop devices with direct I/O), medians of
5. The script that made the images is not in the repository. A loop device wants memory aligned to
512 bytes, the disk itself only to 4, so on a partition `edbb236` may do better:

| | `edbb236`, page cache | `edbb236`, `--direct-writes` | `60d7a60`, page cache | `60d7a60`, `--direct-writes` |
|---|---|---|---|---|
| XFS | 1664 | 1123 | 1696 | 1850 |
| ext4 | 1647 | 1106 | 1642 | 1862 |
| btrfs with checksums | 1576 | 1690 | 1537 | 1439 |

btrfs with checksums copies the data of a direct write into a buffer of its own, and then the
page cache is faster.

## Not measured

- Two machines. On one, client and server share the memory, which limits large reads.
- A network with delay or loss.
- NFS on the same machine, the reference for the goal of this project.
- ZFS.

## A new entry

Commit first, so that the hash in the head of the table tells what was measured (`-dirty`: it does
not). Add the date, the options, and the machine if it is another one. Keep the old entries.
