#!/usr/bin/env python3
"""Performance tests over a link with a speed, a round trip and loss.

Runs inside snp-bench-image as root; start it with "run.sh link". The client and the server have
a network namespace each, and what goes from one to the other passes this one, where netem
delays and drops it. Files are on tmpfs. The binaries take turns in each round. The result is
the median of the rounds, with the lowest and the highest value.
"""

import argparse
import json
import mmap
import os
import platform
import shutil
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path

ROOT = Path("/bench")
SHARE = ROOT / "share"
MOUNTS = Path("/mnt")
MIB = 1 << 20
MB = 1_000_000
# Written again from the start after that, so that the memory suffices.
WRITTEN_MIB = 1024
CLIENT, SERVER = "client", "server"
ADDRESSES = {CLIENT: "10.0.1.2", SERVER: "10.0.2.2"}
# Not less --cache-memory than the default: it limits how far ahead a read asks.
CLIENT_OPTIONS = ("--cache-size=1G",)
# When the second of two begins, and what its part of the link is measured over.
LATE = 4
SHARE_SECONDS = 12
TCP_SECONDS = 16
# A TCP connection fills a long link only with buffers as large as that.
TCP_BUFFER = 64 * MIB


def run(*command):
    subprocess.run([str(part) for part in command], check=True, stdout=subprocess.DEVNULL)


def inside(name):
    # Not "ip netns exec": that gives a mount namespace too, and nobody else would see the mount.
    return ("nsenter", f"--net=/run/netns/{name}")


def make_link(arguments, mtu):
    """Returns how many packets wait or are on their way in each direction at most."""
    packets = arguments.rate * 1e9 / 8 * max(0.02, arguments.rtt / 1000) / mtu
    limit = max(1000, int(2 * packets))
    Path("/proc/sys/net/ipv4/ip_forward").write_text("1", encoding="ascii")
    for number, name in enumerate((CLIENT, SERVER), 1):
        run("ip", "netns", "add", name)
        run("ip", "-n", name, "link", "set", "lo", "up")
        run("ip", "link", "add", f"to-{name}", "type", "veth", "peer", "name", "eth0", "netns", name)
        run("ip", "link", "set", f"to-{name}", "mtu", mtu, "up")
        run("ip", "addr", "add", f"10.0.{number}.1/24", "dev", f"to-{name}")
        run("ip", "-n", name, "link", "set", "eth0", "mtu", mtu, "up")
        run("ip", "-n", name, "addr", "add", f"{ADDRESSES[name]}/24", "dev", "eth0")
        run("ip", "-n", name, "route", "add", "default", "via", f"10.0.{number}.1")
        # Otherwise netem counts up to 64 KB as one packet.
        for prefix, device in (((), f"to-{name}"), (inside(name), "eth0")):
            run(*prefix, "ethtool", "-K", device, "tso", "off", "gso", "off", "gro", "off", "tx-udp-segmentation", "off")
        for setting in ("tcp_rmem", "tcp_wmem"):
            run(*inside(name), "sysctl", "-w", f"net.ipv4.{setting}=4096 131072 {TCP_BUFFER}")
    loss = ("loss", f"{arguments.loss}%") if arguments.loss else ()
    for name in (CLIENT, SERVER):
        run("tc", "qdisc", "add", "dev", f"to-{name}", "root", "netem", "delay", f"{arguments.rtt / 2}ms", *loss, "rate", f"{arguments.rate}gbit", "limit", limit)
    return limit


class Pairs:
    """Servers with a client each, which has mounted the files of its server."""

    port = 20000

    def __init__(self, binaries, options, shares):
        self.mounts = []
        self._processes = []
        self._log = open(ROOT / "log", "w+", encoding="utf-8")
        for number, share in enumerate(shares):
            Pairs.port += 10
            server, client = Pairs.port, Pairs.port + 20000
            mount = MOUNTS / str(number)
            caches = [ROOT / f"{name}-cache-{number}" for name in (CLIENT, SERVER)]
            for cache in caches:
                shutil.rmtree(cache, ignore_errors=True)
                cache.mkdir()
            share.mkdir(exist_ok=True)
            mount.mkdir(exist_ok=True)
            self.mounts.append(mount)
            self._start(CLIENT, binaries / "SimpleNetworkProtocolClient", ADDRESSES[CLIENT], client, mount, caches[0], "fsname=bench", *CLIENT_OPTIONS, *options)
            self._start(SERVER, binaries / "SimpleNetworkProtocolServer", ADDRESSES[SERVER], server, ADDRESSES[CLIENT], client, share, caches[1], *options)

    def _start(self, name, *command):
        self._processes.append(subprocess.Popen([*inside(name), *map(str, command)], stdin=subprocess.DEVNULL, stdout=self._log, stderr=self._log))

    def __enter__(self):
        deadline = time.monotonic() + 20
        while not all(map(os.path.ismount, self.mounts)):
            if time.monotonic() > deadline or any(process.poll() is not None for process in self._processes):
                self._log.seek(0)
                sys.exit(f"error: no mount\n{self._log.read()[-2000:]}")
            time.sleep(0.05)
        for mount in self.mounts:
            os.listdir(mount)
        time.sleep(0.5)
        return self

    def __exit__(self, *_):
        for mount in self.mounts:
            subprocess.run(["umount", "--lazy", mount], check=False)
        for process in self._processes:
            process.kill()
            process.wait()
        self._log.close()


class Copy(threading.Thread):
    """Reads or writes one file from `start` to `end`, a MiB at a time, and notes when each was done."""

    def __init__(self, path, writes, start, end):
        super().__init__()
        self._path, self._writes, self._start, self._end = path, writes, start, end
        self.times = []
        self.failure = None
        self.start()

    def run(self):
        try:
            self._copy()
        except OSError as error:
            self.failure = error

    def _copy(self):
        buffer = mmap.mmap(-1, MIB)  # begins at a page, as O_DIRECT needs
        buffer[:] = os.urandom(MIB)
        descriptor = os.open(self._path, os.O_WRONLY | os.O_CREAT if self._writes else os.O_RDONLY | os.O_DIRECT, 0o644)
        time.sleep(max(0, self._start - time.monotonic()))
        number = 0
        while time.monotonic() < self._end:
            if self._writes:
                os.pwritev(descriptor, [buffer], number % WRITTEN_MIB * MIB)
            else:
                os.preadv(descriptor, [buffer], number * MIB)
            self.times.append(time.monotonic())
            number += 1
        os.close(descriptor)

    def finish(self):
        self.join()
        if self.failure is not None:
            sys.exit(f"error: {self._path}: {self.failure}")

    def speed(self, start, end):
        """MB/s between two times."""
        return sum(start <= when < end for when in self.times) * MIB / MB / (end - start)


class Bench:
    def __init__(self, file_mib):
        self._file_mib = file_mib
        self._congestion = Path("/proc/sys/net/ipv4/tcp_congestion_control").read_text(encoding="ascii").strip()
        self.results = {}

    def note(self, name, binary, value):
        self.results.setdefault(name, {}).setdefault(binary, []).append(value)

    def _one(self, name, binary, pairs_of, source, target, *flags):
        with pairs_of(SHARE) as pairs:
            start = time.monotonic()
            run("dd", "bs=1M", "status=none", f"if={source(pairs)}", f"of={target(pairs)}", *flags)
            self.note(name, binary, self._file_mib * MIB / MB / (time.monotonic() - start))

    def read(self, binary, pairs_of):
        self._one("Read, O_DIRECT, MB/s", binary, pairs_of, lambda pairs: pairs.mounts[0] / "a", lambda _: "/dev/null", "iflag=direct")

    def write(self, binary, pairs_of):
        self._one("Write + fsync, MB/s", binary, pairs_of, lambda _: SHARE / "a", lambda pairs: pairs.mounts[0] / "written", "conv=fsync")
        run("cmp", SHARE / "a", SHARE / "written")
        (SHARE / "written").unlink()

    def _share(self, kind, binary, pairs_of, writes):
        shares = [ROOT / "share-0", ROOT / "share-1"] if writes else [SHARE, SHARE]
        with pairs_of(*shares) as pairs:
            start = time.monotonic() + 0.5
            path = "written" if writes else "sparse"
            copies = [Copy(mount / path, writes, start + number * LATE, start + SHARE_SECONDS) for number, mount in enumerate(pairs.mounts)]
            for copy in copies:
                copy.finish()
        # Without its first second. The rest is halved: the part grows.
        late = start + LATE
        for first, last in ((1, 5), (5, SHARE_SECONDS - LATE)):
            speeds = [copy.speed(late + first, late + last) for copy in copies]
            self.note(f"{kind}, second pair {LATE} s later: its part of the link in its seconds {first + 1} to {last}, %", binary, 100 * speeds[1] / max(sum(speeds), 1))
        self.note(f"{kind}, both pairs together, MB/s", binary, sum(copy.speed(late + 1, start + SHARE_SECONDS) for copy in copies))
        for share in shares:
            (share / "written").unlink(missing_ok=True)

    def share_read(self, binary, pairs_of):
        self._share("Read", binary, pairs_of, False)

    def share_write(self, binary, pairs_of):
        self._share("Write", binary, pairs_of, True)

    def _beside_tcp(self, binary, pairs_of, tcp_first):
        """A write beside a TCP connection in the same direction; the other begins a second later."""
        half = TCP_SECONDS // 2
        with pairs_of(SHARE) as pairs, subprocess.Popen([*inside(SERVER), "iperf3", "--server", "--one-off"], stdout=subprocess.DEVNULL):
            time.sleep(0.5)
            start = time.monotonic() + 0.5
            ours, theirs = (start + 1, start) if tcp_first else (start, start + 1)
            copy = Copy(pairs.mounts[0] / "written", True, ours, start + TCP_SECONDS + 1)
            time.sleep(theirs - time.monotonic())
            report = subprocess.run([*inside(CLIENT), "iperf3", "--client", ADDRESSES[SERVER], "--time", str(TCP_SECONDS), "--json"], capture_output=True, text=True, check=True)
            copy.finish()
        seconds = [entry["sum"]["bits_per_second"] / 8 / MB for entry in json.loads(report.stdout)["intervals"]][half:TCP_SECONDS]
        tcp, own = statistics.mean(seconds), copy.speed(theirs + half, start + TCP_SECONDS)
        name = f"Write beside TCP ({self._congestion}), which begins 1 s {'earlier' if tcp_first else 'later'}"
        self.note(f"{name}: the part of TCP in its seconds {half + 1} to {TCP_SECONDS}, %", binary, 100 * tcp / max(tcp + own, 1))
        self.note(f"{name}, together, MB/s", binary, tcp + own)
        (SHARE / "written").unlink()

    def tcp_first(self, binary, pairs_of):
        self._beside_tcp(binary, pairs_of, True)

    def tcp_late(self, binary, pairs_of):
        self._beside_tcp(binary, pairs_of, False)

    def print(self, names):
        print(f"| Test | {' | '.join(names)} |")
        print(f"|---|{'---|' * len(names)}")
        for test, values in self.results.items():
            cells = [f"{statistics.median(values[name]):.0f} ({min(values[name]):.0f}-{max(values[name]):.0f})" for name in names]
            print(f"| {test} | {' | '.join(cells)} |")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bin", action="append", required=True, metavar="NAME=DIR", help="binaries to measure; may be given more than once")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--packet-size", default="1300")
    parser.add_argument("--rate", type=float, default=10, metavar="GBIT", help="speed of the link in Gbit/s, each direction")
    parser.add_argument("--rtt", type=float, default=100, metavar="MS", help="round trip without a queue, in ms")
    parser.add_argument("--loss", type=float, default=2, metavar="PERCENT", help="of the packets in each direction")
    parser.add_argument("--file-size", type=int, default=1024, metavar="MIB", help="size of the file of read and write")
    parser.add_argument("--tests", default="read,write", help="a list of: read, write, share-read, share-write, tcp-first, tcp-late")
    arguments = parser.parse_args()
    binaries = dict(entry.split("=", 1) for entry in arguments.bin)
    names = list(binaries)

    SHARE.mkdir()
    block = os.urandom(MIB)
    with open(SHARE / "a", "wb") as file:
        for _ in range(arguments.file_size):
            file.write(block)
    with open(SHARE / "sparse", "wb") as file:
        file.truncate(1 << 40)
    limit = make_link(arguments, 1500 if arguments.packet_size == "1300" else 9000)

    bench = Bench(arguments.file_size)
    for current in range(arguments.rounds):
        for test in arguments.tests.split(","):
            for name in names[current % len(names):] + names[:current % len(names)]:
                getattr(bench, test.replace("-", "_"))(name, lambda *shares, directory=Path(binaries[name]): Pairs(directory, [f"--packet-size={arguments.packet_size}"], shares))
    print(f"CPU: {cpu_model()}, kernel: {platform.release()}, packets: {arguments.packet_size}, files on tmpfs, {arguments.rate:g} Gbit/s, round trip {arguments.rtt:g} ms, loss {arguments.loss:g} % each way, at most {limit} packets in the link, rounds: {arguments.rounds}: median (lowest-highest)\n")
    bench.print(names)


def cpu_model():
    for line in Path("/proc/cpuinfo").read_text(encoding="utf-8").splitlines():
        if line.startswith("model name"):
            return line.split(":")[1].strip()
    return platform.machine()


if __name__ == "__main__":
    main()
