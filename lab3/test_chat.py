"""End-to-end tests: real peers (subprocesses) on this computer, real UDP.

    python -m unittest -v test_chat.py      (about 30 s; one test waits 15 s)
"""

import json
import os
import queue
import random
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
CHAT = os.path.join(HERE, "chat.py")
GROUP = "239.255.42.99"


class PeerProcess:
    """One running chat.py, its stdin and the lines it prints."""

    def __init__(self, name, port, passphrase="secret", workdir=None):
        self.name = name
        self.lines = queue.Queue()
        self.seen = []
        self.workdir = workdir
        self.proc = subprocess.Popen(
            [sys.executable, "-u", CHAT, name, str(port), passphrase],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, cwd=workdir, bufsize=1)
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        for line in self.proc.stdout:
            self.lines.put(line.rstrip("\n"))

    def type(self, line):
        self.proc.stdin.write(line + "\n")
        self.proc.stdin.flush()

    def expect(self, text, timeout=3.0):
        """Wait for a printed line that contains text."""
        deadline = time.monotonic() + timeout
        for line in self.seen:
            if text in line:
                self.seen.remove(line)
                return line
        while time.monotonic() < deadline:
            try:
                line = self.lines.get(timeout=max(0.01, deadline - time.monotonic()))
            except queue.Empty:
                break
            if text in line:
                return line
            self.seen.append(line)
        raise AssertionError("%s never printed %r; it printed %r" % (self.name, text, self.seen))

    def never(self, text, wait=1.0):
        time.sleep(wait)
        while not self.lines.empty():
            self.seen.append(self.lines.get())
        bad = [line for line in self.seen if text in line]
        if bad:
            raise AssertionError("%s printed %r" % (self.name, bad))

    def count(self, text, wait=1.0):
        time.sleep(wait)
        while not self.lines.empty():
            self.seen.append(self.lines.get())
        return sum(text in line for line in self.seen)

    def log(self):
        with open(os.path.join(self.workdir, "chat-" + self.name + ".log"), encoding="utf-8") as f:
            return f.read()

    def stop(self):
        if self.proc.poll() is None:
            try:
                self.type("/quit")
                self.proc.wait(timeout=3)
            except (OSError, subprocess.TimeoutExpired):
                self.proc.kill()
                self.proc.wait()
        for stream in (self.proc.stdin, self.proc.stdout):
            try:
                stream.close()
            except OSError:
                pass


class ChatTest(unittest.TestCase):

    def setUp(self):
        self.port = random.randint(20000, 40000)  # a fresh chat for every test
        self.dir = tempfile.mkdtemp(prefix="chat-test-")
        self.peers = []

    def tearDown(self):
        for p in self.peers:
            try:
                p.stop()
            except Exception:
                pass

    def start(self, name, passphrase="secret"):
        p = PeerProcess(name, self.port, passphrase, self.dir)
        self.peers.append(p)
        return p

    def joined(self, *names):
        ps = []
        for n in names:
            p = self.start(n)
            p.expect("you joined the chat as " + n)
            ps.append(p)
        return ps

    # ---- Task 1

    def test_general_channel_reaches_everybody_once(self):
        ana, ion, maria = self.joined("Ana", "Ion", "Maria")
        ana.type("hello everyone")
        for p in (ana, ion, maria):
            p.expect("[general] Ana: hello everyone")
        self.assertEqual(ana.count("hello everyone"), 0)  # the author too, but only once

    def test_message_longer_than_500_is_refused(self):
        ana, ion = self.joined("Ana", "Ion")
        ana.type("x" * 501)
        ana.expect("at most 500 characters")
        ion.never("xxxx")

    def test_unicode_message(self):
        ana, ion = self.joined("Ana", "Ion")
        ana.type("bună ziua, ștefan 👋")
        ion.expect("[general] Ana: bună ziua, ștefan 👋")

    # ---- Task 2

    def test_new_peer_sees_who_is_online_within_a_second(self):
        self.joined("Ana", "Ion")
        t0 = time.monotonic()
        maria = self.start("Maria")
        maria.expect("you joined the chat as Maria")
        maria.expect("online: 3")
        maria.expect("Ana")
        maria.expect("Ion")
        self.assertLess(time.monotonic() - t0, 2.5)

    def test_others_see_join_and_quit(self):
        ana, ion = self.joined("Ana", "Ion")
        ana.expect("* Ion joined the chat")
        ion.type("/quit")
        ana.expect("* Ion left the chat")
        ana.type("/users")
        ana.expect("online: 1")

    def test_name_in_use_is_refused(self):
        ana, = self.joined("Ana")
        twin = self.start("Ana")
        twin.expect("already used")
        self.assertEqual(twin.proc.wait(timeout=3), 1)
        ana.never("joined the chat")

    def test_same_name_at_the_same_moment(self):
        a, b = self.start("Dan"), self.start("Dan")
        time.sleep(2.5)
        alive = [p for p in (a, b) if p.proc.poll() is None]
        self.assertEqual(len(alive), 1, "exactly one Dan stays")

    def test_killed_peer_is_gone_after_15_seconds(self):
        ana, ion = self.joined("Ana", "Ion")
        os.kill(ion.proc.pid, signal.SIGKILL)
        t0 = time.monotonic()
        ana.expect("* Ion left the chat (not heard for 15 s)", timeout=25)
        self.assertGreater(time.monotonic() - t0, 9)  # 15 s since the last heartbeat

    # ---- Task 3

    def test_private_message_reaches_only_its_receiver(self):
        ana, ion, maria = self.joined("Ana", "Ion", "Maria")
        time.sleep(0.3)
        ana.type("/msg Ion see you at five")
        ion.expect("[private] Ana: see you at five")
        ana.expect("[private to Ion] see you at five")
        maria.never("see you at five")
        self.assertNotIn(" priv ", maria.log())  # Maria did not even receive the datagram

    def test_private_message_to_nobody(self):
        ana, = self.joined("Ana")
        ana.type("/msg Ghost hi")
        ana.expect("Ghost is not online")

    # ---- Task 4

    def test_private_message_is_encrypted_and_other_key_cannot_read(self):
        ana, ion = self.joined("Ana", "Ion")
        # an eavesdropper that knows Ion's endpoint but not the passphrase
        eve = self.start("Eve", passphrase="wrong guess")
        eve.expect("you joined the chat as Eve")
        time.sleep(0.3)
        ana.type("/msg Eve the secret is 42")
        ana.expect("[private to Eve]")
        eve.never("the secret is 42")
        self.assertIn("cannot decrypt", eve.log())
        ana.type("/msg Ion the secret is 42")
        ion.expect("[private] Ana: the secret is 42")
        self.assertNotIn("the secret is 42", ion.log())  # only sizes in the log

    def test_changed_ciphertext_is_dropped(self):
        ana, ion = self.joined("Ana", "Ion")
        # find Ion's private endpoint from Ana's /users
        ana.type("/users")
        line = ana.expect("  Ion ")  # a /users line: "  Ion   192.168.1.20:51234"
        ip, port = line.split()[-1].split(":")
        # a forged datagram: right format, random ciphertext
        forged = json.dumps({"v": 1, "type": "priv", "id": "x", "name": "Ana", "to": "Ion",
                             "nonce": "AAAAAAAAAAAAAAAA", "ct": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"})
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.sendto(forged.encode(), (ip, int(port)))
        s.close()
        ion.never("[private]")
        self.assertIn("cannot decrypt", ion.log())

    # ---- bad datagrams

    def test_garbage_is_dropped_and_logged(self):
        ana, ion = self.joined("Ana", "Ion")
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 1)
        for data in [os.urandom(100), b"{}", b"[1,2]", b'{"v":1,"type":"msg","id":"z","name":"X"}',
                     b'{"v":1,"type":"msg","id":"z","name":"X","seq":1,"text":"' + b"a" * 600 + b'"}',
                     b"x" * 5000, b"\xff\xfe", b'{"v":1,"type":"msg","id":"z","name":"a b","seq":1,"text":"t"}']:
            s.sendto(data, (GROUP, self.port))
        s.close()
        time.sleep(0.5)
        ana.type("still alive")
        ion.expect("[general] Ana: still alive")
        log = ion.log()
        for reason in ("not JSON", "not our format", "missing or bad field", "text too long",
                       "too long", "bad name"):
            self.assertIn(reason, log)
        self.assertGreaterEqual(log.count("DROP"), 8)

    def test_log_has_a_line_per_datagram(self):
        ana, ion = self.joined("Ana", "Ion")
        ana.type("hi")
        ion.expect("[general] Ana: hi")
        log = ana.log()
        self.assertIn("SEND", log)
        self.assertIn("RECV", log)
        self.assertRegex(log, r"\d\d:\d\d:\d\d\.\d{3} SEND 239\.255\.42\.99:\d+ +msg +\d+ B")


if __name__ == "__main__":
    unittest.main()
