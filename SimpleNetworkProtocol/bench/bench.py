#!/usr/bin/env python3
"""Performance tests: a server and a client on 127.0.0.1. Files are on tmpfs.

Runs inside snp-bench-image as root; start it through run.sh. Each round starts a new
server and client for each binary and test, and the binaries take turns, so that a slow
phase of the machine hits all of them. The result is the median of the rounds, with the
lowest and the highest value.
"""

import argparse
import os
import platform
import random
import re
import shutil
import signal
import statistics
import subprocess
import sys
import time
from pathlib import Path

# tmpfs with huge pages: with normal ones it is the limit of large reads and writes.
ROOT = Path("/bench")
# tmpfs with pages of 4 KB, for small files and sparse ones: in the other each file or piece
# takes 2 MB, which the kernel clears, and splits again when the space runs out.
SMALL_ROOT = Path("/bench-small")
# On a disk, if run.sh was given one.
ON_DISK = os.path.ismount("/disk")
SHARE = Path("/disk/snp-bench") if ON_DISK else ROOT / "share"
SMALL_SHARE = SHARE if ON_DISK else SMALL_ROOT / "share"
DISK_CACHES = Path("/disk/snp-bench-caches")
MOUNT = Path("/mnt/snp-bench")
KEY_FILE = Path("/tmp/bench.keys")
# In the name of what is measured with --key-file.
ENCRYPTED = "+encryption"
# And with this value of --compression.
COMPRESSED = "+compression="
# Of both directions, with headers, acknowledgements and what was sent again.
LOOPBACK_BYTES = Path("/sys/class/net/lo/statistics/tx_bytes")
MIB = 1 << 20
FILE_MIB = 1024
SMALL_FILES = 10_000
RANDOM_READERS = 16
READS_PER_READER = 400
PAGE = 4096

# Of the memory controllers of AMD Zen 2; other CPUs have others, and get no such line.
READ_FROM_RAM, WRITTEN_TO_RAM = "0x20", "0x08"  # checked with a program that only reads, or only writes
MEMORY_EVENTS = ",".join(
    f"amd_df/event={event},umask={umask}/" for umask in (READ_FROM_RAM, WRITTEN_TO_RAM) for event in ("0x07", "0x47")
)


class MemoryTraffic:
    """Bytes read from and written to RAM by the whole machine, as a pair."""

    def __init__(self):
        self.available = Path("/sys/bus/event_source/devices/amd_df").exists() and "Ryzen 5 3600" in cpu_model()
        self.idle = (0.0, 0.0)
        if self.available:
            counts = [self._count(lambda: time.sleep(0.5)) for _ in range(5)]
            self.idle = tuple(statistics.median(kind) / 0.5 for kind in zip(*counts))

    @staticmethod
    def _count(action):
        output = Path("/tmp/perf")
        with subprocess.Popen(
            ["perf", "stat", "-a", "-x,", "-o", output, "-e", MEMORY_EVENTS],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        ) as perf:
            time.sleep(0.2)
            action()
            perf.send_signal(signal.SIGINT)
        counts = [line.split(",")[0] for line in output.read_text().splitlines() if "amd_df" in line]
        numbers = [int(count) * 64 if count.isdigit() else 0 for count in counts]
        return sum(numbers[:2]), sum(numbers[2:])

    def measure(self, action):
        """The seconds `action` took, and the bytes or None."""
        seconds = 0.0

        def timed():
            nonlocal seconds
            start = time.monotonic()
            action()
            seconds = time.monotonic() - start

        if not self.available:
            timed()
            return seconds, None
        traffic = self._count(timed)
        return seconds, tuple(count - idle * seconds for count, idle in zip(traffic, self.idle))


def cpu_model():
    for line in Path("/proc/cpuinfo").read_text().splitlines():
        if line.startswith("model name"):
            return line.split(":")[1].strip()
    return platform.machine()


class Daemons:
    """A server and a client that has mounted its files."""

    port = 30000

    def __init__(self, binaries, options, server_options, test):
        # The client's cache of a file read here and there is sparse.
        root = DISK_CACHES if ON_DISK else SMALL_ROOT if test in ("small", "random") else ROOT
        if ON_DISK:
            os.sync()  # what the last test left would slow this one down
            for name in "ab":
                forget(SHARE / name)
        share = SMALL_SHARE if test == "small" else SHARE
        Daemons.port += 10
        server, client = str(Daemons.port), str(Daemons.port + 1000)
        for name in ("client-cache", "server-cache"):
            for old in (ROOT, SMALL_ROOT, DISK_CACHES):
                shutil.rmtree(old / name, ignore_errors=True)
            (root / name).mkdir(parents=True)
        self._log = open(ROOT / "log", "w+", encoding="utf-8")
        self._processes = [
            self._start(binaries / "SimpleNetworkProtocolClient", "127.0.0.1", client, MOUNT, root / "client-cache", "fsname=bench", *options),
            self._start(binaries / "SimpleNetworkProtocolServer", "127.0.0.1", server, "127.0.0.1", client, share, root / "server-cache", *options, *server_options),
        ]

    def _start(self, *command):
        return subprocess.Popen([str(part) for part in command], stdin=subprocess.DEVNULL, stdout=self._log, stderr=self._log)

    def count_received(self):
        """What the connections of both sides have received until now, without what came twice. None
        without --log-connection, or if the version does not tell."""
        time.sleep(1.3)  # the line about the last second
        # Not self._log: the processes write where it stands.
        numbers = re.findall(r" (\d+) new bytes,", Path(self._log.name).read_text(encoding="utf-8", errors="replace"))
        return sum(map(int, numbers)) if numbers else None

    def __enter__(self):
        deadline = time.monotonic() + 15
        while not os.path.ismount(MOUNT):
            if time.monotonic() > deadline or any(process.poll() is not None for process in self._processes):
                self._log.seek(0)
                sys.exit(f"error: no mount\n{self._log.read()[-2000:]}")
            time.sleep(0.05)
        os.listdir(MOUNT)
        time.sleep(0.5)
        return self

    def __exit__(self, *_):
        subprocess.run(["umount", MOUNT], check=False)
        for process in self._processes:
            process.kill()
            process.wait()
        self._log.close()


def forget(path):
    """The next read comes from the disk, not from the kernel's page cache."""
    descriptor = os.open(path, os.O_RDONLY)
    os.fsync(descriptor)
    os.posix_fadvise(descriptor, 0, 0, os.POSIX_FADV_DONTNEED)
    os.close(descriptor)


def dd(*arguments):
    subprocess.run(["dd", "bs=1M", "status=none", *arguments], check=True)


def read_headers():
    """Text of whole MiB, longer than what LZ4 looks back at."""
    text = b"".join(path.read_bytes() for path in sorted(Path("/usr/include").rglob("*.h")) if path.is_file())
    return text[: len(text) // MIB * MIB]


class Bench:
    def __init__(self):
        self.memory = MemoryTraffic()
        self.daemons = None
        self.results = {}

    def note(self, name, binary, value):
        self.results.setdefault(name, {}).setdefault(binary, []).append(value)

    def _copy(self, name, binary, *arguments):
        before = self.daemons.count_received()
        sent = int(LOOPBACK_BYTES.read_text(encoding="ascii"))
        seconds, traffic = self.memory.measure(lambda: dd(*arguments))
        sent = int(LOOPBACK_BYTES.read_text(encoding="ascii")) - sent
        received = self.daemons.count_received()
        self.note(f"{name}, MB/s", binary, FILE_MIB / seconds)
        if received is not None:
            self.note(f"{name}, through the connection, MB/s", binary, (received - (before or 0)) / MIB / seconds)
        self.note(f"{name}, on the network, MB/s", binary, sent / MIB / seconds)
        self.note(f"{name}, network bytes per byte", binary, sent / (FILE_MIB * MIB))
        if traffic is not None:
            read, written = (count / (FILE_MIB * MIB) for count in traffic)
            self.note(f"{name}, RAM bytes per byte", binary, read + written)
            self.note(f"{name}, read from RAM, bytes per byte", binary, read)
            self.note(f"{name}, written to RAM, bytes per byte", binary, written)

    def read(self, binary):
        self._copy("Read, O_DIRECT", binary, f"if={MOUNT}/a", "of=/dev/null", "iflag=direct")
        self._copy("The same again, from the client's cache", binary, f"if={MOUNT}/a", "of=/dev/null", "iflag=direct")
        self._copy("Read through the kernel's page cache", binary, f"if={MOUNT}/b", "of=/dev/null")

    def write(self, binary):
        if ON_DISK:
            dd(f"if={SHARE}/a", "of=/dev/null")  # reading it is not a part of the test
        self._copy("Write + fsync", binary, f"if={SHARE}/a", f"of={MOUNT}/written", "conv=fsync")
        (MOUNT / "written").unlink()
        self._copy("Write, O_DIRECT + fsync", binary, f"if={SHARE}/a", f"of={MOUNT}/written", "oflag=direct", "conv=fsync")

    def small(self, binary):
        """What the application waits for: the server may still write the last files."""
        data = os.urandom(PAGE)
        folder = MOUNT / "small"
        start = time.monotonic()
        folder.mkdir()
        for number in range(SMALL_FILES):
            (folder / str(number)).write_bytes(data)
        self.note("Create files of 4 KB, files/s", binary, SMALL_FILES / (time.monotonic() - start))

    def random(self, binary):
        descriptor = os.open(MOUNT / "b", os.O_RDONLY)
        os.posix_fadvise(descriptor, 0, 0, os.POSIX_FADV_RANDOM)
        places = random.Random(1).sample(range(FILE_MIB * MIB // (32 * PAGE)), RANDOM_READERS * READS_PER_READER)
        start = time.monotonic()
        children = []
        for reader in range(RANDOM_READERS):
            child = os.fork()
            if child == 0:
                for place in places[reader::RANDOM_READERS]:
                    os.pread(descriptor, PAGE, place * 32 * PAGE)
                os._exit(0)
            children.append(child)
        failed = any(os.waitpid(child, 0)[1] != 0 for child in children)
        seconds = time.monotonic() - start
        os.close(descriptor)
        if failed:
            sys.exit("error: a random read failed")
        self.note(f"Random reads of 4 KB, {RANDOM_READERS} processes, reads/s", binary, len(places) / seconds)

    def print(self, names):
        print(f"| Test | {' | '.join(names)} |")
        print(f"|---|{'---|' * len(names)}")
        for test, values in self.results.items():
            digits = 1 if "per byte" in test else 0
            cells = [f"{statistics.median(values[name]):.{digits}f} ({min(values[name]):.{digits}f}-{max(values[name]):.{digits}f})" for name in names]
            print(f"| {test} | {' | '.join(cells)} |")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bin", action="append", required=True, metavar="NAME=DIR", help="binaries to measure; may be given more than once")
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--packet-size", default="1300")
    parser.add_argument("--server-options", default="", help='more options of the server, such as "--direct-writes"')
    parser.add_argument("--encryption", action="store_true", help="measure the binaries with --key-file too, in turn with the others; not for versions before that option")
    parser.add_argument("--compression", default="", help="with --encryption, a list of values of the option --compression, each measured in turn with the others")
    parser.add_argument("--data", choices=("random", "text"), default="random", help="text: C++ headers, which can be compressed")
    parser.add_argument("--no-connection-log", action="store_true", help="for versions before the option --log-connection: what went through the connection is not counted")
    parser.add_argument("--network", metavar="RATE", help="limit the network, both directions together, such as 1gbit")
    parser.add_argument("--file-size", type=int, default=FILE_MIB, metavar="MIB", help="size of the large files")
    parser.add_argument("--tests", default="read,write,small,random", help="a list of: read, write, small, random")
    arguments = parser.parse_args()
    globals()["FILE_MIB"] = arguments.file_size
    binaries = dict(entry.split("=", 1) for entry in arguments.bin)
    names = list(binaries)
    if arguments.encryption:
        KEY_FILE.touch(mode=0o600)
        KEY_FILE.write_text(f"1 {os.urandom(32).hex()}\n", encoding="ascii")
        kinds = [ENCRYPTED + COMPRESSED + value for value in arguments.compression.split(",") if value] or [ENCRYPTED]
        binaries |= {name + kind: path for kind in kinds for name, path in binaries.items()}
        names = list(binaries)
    # Versions before this option have only that size.
    options = [] if arguments.packet_size == "1300" else [f"--packet-size={arguments.packet_size}"]

    if not arguments.no_connection_log:
        options.append("--log-connection=1s")
    SHARE.mkdir()
    SMALL_SHARE.mkdir(exist_ok=True)
    MOUNT.mkdir(parents=True, exist_ok=True)
    block = os.urandom(MIB) if arguments.data == "random" else read_headers()
    for name in "ab":
        with open(SHARE / name, "wb") as file:
            for number in range(FILE_MIB):
                file.write(block[number * MIB % len(block) :][:MIB])
    if arguments.network:
        # With a burst of 1 MB, which passes at the speed of the memory, the sender took the link for a
        # much faster one, and sent up to twice as much as arrived.
        subprocess.run(["tc", "qdisc", "add", "dev", "lo", "root", "tbf", "rate", arguments.network, "burst", "128kb", "latency", "20ms"], check=True)

    bench = Bench()
    for current in range(arguments.rounds):
        for test in arguments.tests.split(","):
            for name in names[current % len(names):] + names[:current % len(names)]:
                keys = [f"--key-file={KEY_FILE}"] if ENCRYPTED in name else []
                if COMPRESSED in name:
                    keys.append(f"--compression={name.split(COMPRESSED)[1]}")
                with Daemons(Path(binaries[name]), options + keys, arguments.server_options.split(), test) as bench.daemons:
                    getattr(bench, test)(name)
                # Not before: the server may still have been writing.
                shutil.rmtree(SMALL_SHARE / "small", ignore_errors=True)
                (SHARE / "written").unlink(missing_ok=True)
    shutil.rmtree(SHARE)
    shutil.rmtree(DISK_CACHES, ignore_errors=True)
    print(f"CPU: {cpu_model()}, kernel: {platform.release()}, packets: {arguments.packet_size}, files on {"a disk" if ON_DISK else "tmpfs"}, {arguments.data} data, network: {arguments.network or "lo"}, rounds: {arguments.rounds}: median (lowest-highest)\n")
    bench.print(names)


if __name__ == "__main__":
    main()
