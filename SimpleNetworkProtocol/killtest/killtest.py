#!/usr/bin/env python3
"""Kills the server about once a second while six files are written through the mount.

Each file gets streams of whole pages, which the server may write several at a time, begun
again and again over earlier ones, with small writes over their ends in between. After about
every third stream comes an fsync, and the server's file must hold everything then: at the end
alone, later writes would hide a lost one. Finally the files are compared through the mount too.
With --forge the server lives, and only sessions end.
Runs inside snp-bench-image as root; start it through run.sh.
"""

import argparse
import mmap
import os
import queue
import random
import socket
import struct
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


class Forger(threading.Thread):
    """Watches the packets, as somebody on the way could, and sends wrong ones between them."""

    HEADER = struct.Struct("<ihHHIIH")  # Header in HeaderBuffer.hpp
    DATA = 4
    CLOSE = 32
    THREADS = 4  # each program uses as many ports in a row

    def __init__(self):
        super().__init__(daemon=True)
        self._raw = socket.socket(socket.AF_INET, socket.SOCK_RAW, socket.IPPROTO_RAW)
        self._requests = queue.SimpleQueue()
        self.sent = 0

    def forge(self, from_port):
        """After the next packet with data from this program."""
        self._requests.put(from_port)

    def run(self):
        while True:
            first = self._requests.get()
            # A new one each time: in an older one wait packets from long ago.
            with socket.socket(socket.AF_PACKET, socket.SOCK_RAW, socket.htons(0x0800)) as wire:
                wire.bind(("lo", 0))
                self._forge(first, wire)
            self.sent += 1

    def _forge(self, first, wire):
        while True:
            datagram = wire.recv(200)[14:]
            if datagram[9] != socket.IPPROTO_UDP:
                continue
            source, target = struct.unpack("!HH", datagram[20:24])
            if not first <= source < first + self.THREADS or len(datagram) < 28 + self.HEADER.size:
                continue
            magic, kind, sender, receiver, number, _, _ = self.HEADER.unpack_from(datagram, 28)
            if kind != self.DATA:
                continue
            # Every second time that the program does not know the connection.
            forged = self.DATA if self.sent % 2 == 0 else self.CLOSE
            payload = os.urandom(64) if forged == self.DATA else b""
            # A little ahead: the true ones with these numbers come later, and are dropped.
            for ahead in range(1, 6000, 100):
                packet = self.HEADER.pack(magic, forged, sender, receiver, (number + ahead) % (1 << 32), 0, len(payload)) + payload
                udp = struct.pack("!HHHH", source, target, 8 + len(packet), 0) + packet
                ip = struct.pack("!BBHHHBBH4s4s", 0x45, 0, 20 + len(udp), 0, 0, 64, socket.IPPROTO_UDP, 0, datagram[12:16], datagram[16:20])
                self._raw.sendto(ip + udp, (socket.inet_ntoa(datagram[16:20]), 0))
            return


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
    parser.add_argument("--forge", action="store_true", help="do not kill the server: send wrong packets in the name of one of the programs, which must only end the session; with --encryption, as nobody notices wrong data without it")
    arguments = parser.parse_args()
    arguments.encryption = arguments.encryption or arguments.forge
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
    forger = Forger() if arguments.forge else None
    if forger is not None:
        forger.start()
    end = time.monotonic() + arguments.seconds
    while time.monotonic() < end:
        time.sleep(pause.uniform(0.3, 1.5))
        if forger is not None:
            forger.forge(pause.choice((31100, int(CLIENT_PORT))))
            continue
        server.kill()
        server.wait()
        kills += 1
        time.sleep(0.1)
        server = start_server()
    stop.set()
    deadline = time.monotonic() + 40
    for writer in writers:
        writer.join(max(0.0, deadline - time.monotonic()))

    if forger is not None:
        ended = (WORK / "SimpleNetworkProtocolClient.log").read_text(errors="replace").count("a new session with the server begins")
        print(f"Wrong packets were sent {forger.sent} times, {ended} sessions ended.")
        if ended < 3 or server.poll() is not None:
            sys.exit("error: they did not end sessions, or the server has ended")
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
