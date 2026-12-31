#!/usr/bin/env python3
"""Kills the server about once a second while six files are written through the mount.

Each file gets streams of whole pages, which the server may write several at a time, begun
again and again over earlier ones, with small writes over their ends in between. After about
every third stream comes an fsync, and the server's file must hold everything then: at the end
alone, later writes would hide a lost one. Finally the files are compared through the mount too.
Runs inside snp-bench-image as root; start it through run.sh.
"""

import argparse
import mmap
import os
import random
import subprocess
import sys
import threading
import time
from pathlib import Path

BINARIES = Path("/binaries")
WORK = Path("/work")
MOUNT = Path("/mnt/snp-killtest")
FILES = 6
MIB = 1 << 20
BLOCK = 64 * 1024
CLIENT_PORT = "31200"


class Writer(threading.Thread):
    """Writes one file and remembers what it must hold."""

    def __init__(self, number, stop):
        super().__init__(daemon=True)
        self.path = f"file{number}"
        self.expected = bytearray()
        self.writes = 0
        self.checks = 0
        self.wrong = None
        self.error = None
        self._random = random.Random(number)
        self._stop_event = stop
        # Whole pages of memory: otherwise the kernel cuts the writes at odd places.
        self._memory = mmap.mmap(-1, MIB)

    def _write(self, file, offset, size):
        data = self._random.randbytes(size)
        self._memory[:size] = data
        if os.pwrite(file, memoryview(self._memory)[:size], offset) != size:
            raise OSError("short write")
        if len(self.expected) < offset + size:
            self.expected.extend(bytes(offset + size - len(self.expected)))
        self.expected[offset : offset + size] = data
        self.writes += 1

    def _sync_and_compare(self, file):
        os.fsync(file)
        self.checks += 1
        self.wrong = self.wrong or self.compare("server", WORK / "share")

    def compare(self, side, root):
        """What is wrong, or None."""
        content = (root / self.path).read_bytes()
        if content == self.expected:
            return None
        differences = (i for i, (is_there, expected) in enumerate(zip(content, self.expected)) if is_there != expected)
        place = next(differences, min(len(content), len(self.expected)))
        return f"wrong on the {side} at check {self.checks}: {len(content)} of {len(self.expected)} bytes, the first difference at {place}"

    def run(self):
        try:
            file = os.open(MOUNT / self.path, os.O_CREAT | os.O_WRONLY, 0o644)
            while not self._stop_event.is_set() and self.wrong is None:
                offset = self._random.randrange(64) * BLOCK
                for _ in range(self._random.randrange(4, 24)):
                    size = self._random.choice((MIB, MIB, MIB // 2, MIB // 8))
                    self._write(file, offset, size)
                    offset += size
                    if self._random.random() < 0.1:
                        self._write(file, max(0, offset - self._random.randrange(1, 9000)), self._random.choice((100, 5000)))
                    if self._stop_event.is_set():
                        break
                if self._random.random() < 0.3:
                    self._sync_and_compare(file)
            self._sync_and_compare(file)
            os.close(file)
        except OSError as error:
            self.error = error


def start(name, *arguments):
    with open(WORK / f"{name}.log", "a", encoding="utf-8") as log:
        return subprocess.Popen([str(BINARIES / name), *arguments], stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT)


def check(writer):
    problems = []
    if writer.is_alive():
        problems.append("a write or the fsync hangs")
    elif writer.error is not None:
        problems.append(f"error: {writer.error}")
    else:
        problems = [problem for problem in (writer.wrong, writer.compare("mount", MOUNT)) if problem is not None]
    print(f"{writer.path}: {writer.writes} writes, {writer.checks} checks, {len(writer.expected)} bytes, {'; '.join(problems) or 'right'}")
    return not problems


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--packet-size", default="8K")
    parser.add_argument("--seconds", type=float, default=35)
    parser.add_argument("--server-options", default="--direct-writes")
    parser.add_argument("--encryption", action="store_true", help="with --key-file on both sides")
    arguments = parser.parse_args()
    for name in ("client-cache", "server-cache", "share"):
        (WORK / name).mkdir()
    MOUNT.mkdir(parents=True)
    options = [f"--packet-size={arguments.packet_size}"]
    if arguments.encryption:
        keys = WORK / "keys"
        keys.touch(mode=0o600)
        keys.write_text(f"1 {os.urandom(32).hex()}\n", encoding="ascii")
        options.append(f"--key-file={keys}")

    def start_server():
        return start("SimpleNetworkProtocolServer", "127.0.0.1", "31100", "127.0.0.1", CLIENT_PORT, str(WORK / "share"), str(WORK / "server-cache"), *options, *arguments.server_options.split())

    client = start("SimpleNetworkProtocolClient", "127.0.0.1", CLIENT_PORT, str(MOUNT), str(WORK / "client-cache"), "fsname=killtest", *options)
    server = start_server()
    deadline = time.monotonic() + 15
    while not os.path.ismount(MOUNT):
        if time.monotonic() > deadline:
            sys.exit("error: no mount")
        time.sleep(0.05)
    os.listdir(MOUNT)

    stop = threading.Event()
    writers = [Writer(number, stop) for number in range(FILES)]
    for writer in writers:
        writer.start()
    pause = random.Random(5)
    kills = 0
    end = time.monotonic() + arguments.seconds
    while time.monotonic() < end:
        time.sleep(pause.uniform(0.3, 1.5))
        server.kill()
        server.wait()
        kills += 1
        time.sleep(0.1)
        server = start_server()
    stop.set()
    deadline = time.monotonic() + 40
    for writer in writers:
        writer.join(max(0.0, deadline - time.monotonic()))

    print(f"The server was killed {kills} times.")
    results = [check(writer) for writer in writers]
    client_lives = client.poll() is None
    if not client_lives:
        print("The client has ended.")
    if not all(results) or not client_lives:
        for name in ("SimpleNetworkProtocolClient", "SimpleNetworkProtocolServer"):
            print(f"--- {name}\n{(WORK / f'{name}.log').read_text(errors='replace')[-3000:]}")
        # Not a clean end: a thread may still hang in a write. The container ends with it.
        sys.stdout.flush()
        os._exit(1)
    subprocess.run(["umount", MOUNT], check=True)
    server.kill()
    client.kill()


if __name__ == "__main__":
    main()
