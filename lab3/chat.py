#!/usr/bin/env python3
"""Lab 3 - a chat for the local network over UDP, without a server.

Every running copy is a peer. It uses two UDP sockets:

  group socket    bound to 0.0.0.0:<chat port>, joined to the multicast group.
                  Receives the general channel and the presence messages.
                  Every peer of the chat (even several on one computer) shares
                  this port, and each of them gets a copy of every datagram
                  sent to the group.
  private socket  bound to 0.0.0.0:<a free port the OS picks>. Every datagram
                  of this peer is SENT from it, so the source endpoint the others
                  see (IP + this port) is unique to this peer: private messages
                  and answers are sent back to it, and only this peer gets them.

Usage:  python chat.py NAME PORT PASSPHRASE [--group 239.255.42.99]
                                            [--iface IP] [--broadcast ADDR]
"""

import argparse
import base64
import collections
import hashlib
import json
import os
import re
import select
import socket
import struct
import sys
import threading
import time

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

try:
    import readline  # lets us redraw the line the user is typing
except ImportError:  # Windows
    readline = None

# ---------------------------------------------------------------- constants

VERSION = 1
MAX_TEXT = 500            # characters in one message
MAX_DATAGRAM = 4096       # bytes; anything longer is not one of our messages
PROBE_TIME = 1.0          # seconds a new peer waits for answers to "hello"
HEARTBEAT_EVERY = 5.0     # seconds between two "here" of the same peer
GONE_AFTER = 15.0         # seconds of silence after which a peer is gone
KDF_ITERATIONS = 200_000  # PBKDF2-HMAC-SHA256 rounds
NAME_RE = re.compile(r"^[\w.-]{1,20}$")  # letters, digits, _ . -  (no spaces)

# The kinds of datagrams and the fields each one must have (name -> type).
KINDS = {
    "hello": {"name": str},             # group: "I want to join with this name"
    "here":  {"name": str},             # answer to hello (unicast) and heartbeat (group)
    "taken": {"name": str},             # unicast: "this name is already used"
    "join":  {"name": str},             # group: "I have joined"
    "bye":   {"name": str},             # group: "I am leaving"
    "msg":   {"name": str, "seq": int, "text": str},          # general channel
    "priv":  {"name": str, "to": str, "nonce": str, "ct": str},  # private, encrypted
}


class BadDatagram(Exception):
    """A datagram that is not a valid message of this chat."""


# ---------------------------------------------------------------- crypto

def derive_key(passphrase, port):
    """Task 4: the same passphrase gives every peer the same 256-bit key.

    PBKDF2 is slow on purpose (200 000 rounds of HMAC-SHA256), so guessing the
    passphrase by trying words is slow too. The salt is fixed for one chat
    (it must be the same for every peer, or the keys would differ)."""
    salt = b"lan-chat-lab3/port=" + str(port).encode()
    return hashlib.pbkdf2_hmac("sha256", passphrase.encode("utf-8"), salt,
                               KDF_ITERATIONS, dklen=32)


def associated_data(sender, receiver):
    """Authenticated but not encrypted: who sent it to whom. Changing the names
    in the datagram makes the decryption fail."""
    return ("priv|" + sender + "|" + receiver).encode("utf-8")


def encrypt(aes, sender, receiver, text):
    nonce = os.urandom(12)  # 96 random bits, a new one for every message
    ct = aes.encrypt(nonce, text.encode("utf-8"), associated_data(sender, receiver))
    return base64.b64encode(nonce).decode(), base64.b64encode(ct).decode()


def decrypt(aes, sender, receiver, nonce_b64, ct_b64):
    try:
        nonce = base64.b64decode(nonce_b64, validate=True)
        ct = base64.b64decode(ct_b64, validate=True)
    except ValueError:
        raise BadDatagram("bad base64")
    if len(nonce) != 12:
        raise BadDatagram("bad nonce")
    try:
        plain = aes.decrypt(nonce, ct, associated_data(sender, receiver))
    except InvalidTag:
        raise BadDatagram("cannot decrypt (other passphrase or changed datagram)")
    text = plain.decode("utf-8", errors="strict")
    if len(text) > MAX_TEXT:
        raise BadDatagram("text too long")
    return text


# ---------------------------------------------------------------- datagrams

def encode(kind, my_id, **fields):
    """One message = one datagram = one JSON object in UTF-8."""
    message = {"v": VERSION, "type": kind, "id": my_id}
    message.update(fields)
    return json.dumps(message, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def decode(data):
    """Bytes -> dict, or BadDatagram with the reason. Never anything else."""
    if len(data) > MAX_DATAGRAM:
        raise BadDatagram("too long")
    try:
        message = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        raise BadDatagram("not JSON")
    if not isinstance(message, dict) or message.get("v") != VERSION:
        raise BadDatagram("not our format")
    kind = message.get("type")
    if kind not in KINDS:
        raise BadDatagram("unknown type")
    if not isinstance(message.get("id"), str) or not 1 <= len(message["id"]) <= 64:
        raise BadDatagram("bad id")
    for field, ftype in KINDS[kind].items():
        # bool is a subclass of int in Python: refuse it explicitly
        if not isinstance(message.get(field), ftype) or isinstance(message.get(field), bool):
            raise BadDatagram("missing or bad field '" + field + "'")
    if not NAME_RE.match(message["name"]):
        raise BadDatagram("bad name")
    if kind == "msg" and len(message["text"]) > MAX_TEXT:
        raise BadDatagram("text too long")
    return message


# ---------------------------------------------------------------- the peer

class Peer:
    """What we know about another member of the chat."""

    def __init__(self, name, peer_id, endpoint):
        self.name = name
        self.id = peer_id
        self.endpoint = endpoint          # (ip, port) of its private socket
        self.last_seen = time.monotonic()


class Chat:
    def __init__(self, name, port, passphrase, group, iface, broadcast):
        self.name = name
        self.port = port
        self.id = os.urandom(8).hex()     # tells our own datagrams from the others'
        self.aes = AESGCM(derive_key(passphrase, port))
        self.iface = iface or "0.0.0.0"
        # where general-channel datagrams go: the multicast group, or a broadcast address
        self.channel = (broadcast or group, port)

        self.peers = {}                   # name -> Peer
        self.lock = threading.Lock()      # protects self.peers (two threads use it)
        self.joined = False               # False while we are still checking our name
        self.taken_by = None              # set if somebody tells us our name is taken
        self.running = True
        self.seq = 0                      # number of our general messages
        self.seen = collections.deque(maxlen=1000)  # (id, seq) already shown
        self.next_heartbeat = 0.0

        self.log_file = open("chat-" + name + ".log", "a", encoding="utf-8")
        self.print_lock = threading.Lock()
        self.interactive = sys.stdin.isatty()
        self.prompt = "> " if self.interactive else ""

        self.group_sock = self.open_group_socket(group, broadcast)
        self.priv_sock = self.open_private_socket()
        self.my_port = self.priv_sock.getsockname()[1]

    # ---- sockets

    def open_group_socket(self, group, broadcast):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        # Several peers on one computer bind the same port: allow it.
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if hasattr(socket, "SO_REUSEPORT"):   # macOS, Linux (not Windows)
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
        s.bind(("0.0.0.0", self.port))       # all the addresses of the computer
        if not broadcast:
            # join the multicast group on the chosen interface (0.0.0.0 = let the OS pick)
            membership = struct.pack("4s4s", socket.inet_aton(group),
                                     socket.inet_aton(self.iface))
            s.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, membership)
        return s

    def open_private_socket(self):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.bind(("0.0.0.0", 0))               # port 0: the OS gives a free, unique port
        s.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        s.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 1)   # stay in the LAN
        s.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1)  # peers on this computer too
        if self.iface != "0.0.0.0":
            s.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton(self.iface))
        return s

    # ---- output

    def log(self, action, endpoint, kind, size, note=""):
        """One line for every datagram sent, received or dropped."""
        stamp = time.strftime("%Y-%m-%d %H:%M:%S") + ".%03d" % (time.time() % 1 * 1000)
        line = "%s %-4s %-21s %-5s %4d B" % (stamp, action, "%s:%d" % endpoint, kind, size)
        if note:
            line += "  " + note
        self.log_file.write(line + "\n")
        self.log_file.flush()

    def show(self, text):
        """Print a line above the one the user is typing, then redraw it."""
        with self.print_lock:
            if self.interactive and readline is not None:
                typed = readline.get_line_buffer()
                if typed.endswith("\n"):
                    # macOS (libedit) still returns the line already sent, with its
                    # Enter, until the next key is pressed: nothing is being typed
                    typed = ""
                sys.stdout.write("\r\033[K" + text + "\n" + self.prompt + typed)
            else:
                sys.stdout.write(text + "\n")
            sys.stdout.flush()

    # ---- sending

    def send(self, kind, endpoint, **fields):
        data = encode(kind, self.id, name=self.name, **fields)
        try:
            self.priv_sock.sendto(data, endpoint)
            self.log("SEND", endpoint, kind, len(data))
        except OSError as error:
            self.log("FAIL", endpoint, kind, len(data), str(error))
            self.show("! cannot send: " + str(error))

    def send_general(self, text):
        self.seq += 1
        self.send("msg", self.channel, seq=self.seq, text=text)

    def send_private(self, to, text):
        with self.lock:
            peer = self.peers.get(to)
        if peer is None:
            self.show("! " + to + " is not online (see /users)")
            return
        nonce, ct = encrypt(self.aes, self.name, to, text)
        self.send("priv", peer.endpoint, to=to, nonce=nonce, ct=ct)
        self.show("[private to " + to + "] " + text)

    # ---- receiving (network thread)

    def network_loop(self):
        """One thread waits on both sockets with select() and also does the timers."""
        while self.running:
            try:
                ready, _, _ = select.select([self.group_sock, self.priv_sock], [], [], 0.5)
            except (OSError, ValueError):  # sockets closed by /quit
                break
            for sock in ready:
                try:
                    data, sender = sock.recvfrom(65535)
                except OSError:
                    continue
                self.handle(data, sender, sock is self.priv_sock)
            if self.joined:
                self.timers()

    def handle(self, data, sender, private):
        try:
            message = decode(data)
        except BadDatagram as error:
            self.log("DROP", sender, "?", len(data), str(error))
            return
        kind = message["type"]
        if message["id"] == self.id and kind != "msg":
            return  # our own presence datagram, come back through the group
        self.log("RECV", sender, kind, len(data))
        try:
            getattr(self, "on_" + kind)(message, sender, private)
        except BadDatagram as error:
            self.log("DROP", sender, kind, len(data), str(error))

    def on_hello(self, message, sender, private):
        name = message["name"]
        if name == self.name:
            # Two peers want the same name. If we are already in the chat, it is ours.
            # If we are both still checking, the smaller id keeps it.
            if self.joined or self.id < message["id"]:
                self.send("taken", sender)
            else:
                self.taken_by = sender
            return
        if self.joined:
            self.send("here", sender)  # answer at once, straight to the new peer

    def on_taken(self, message, sender, private):
        if not self.joined:
            self.taken_by = sender

    def on_here(self, message, sender, private):
        self.saw(message, sender)

    def on_join(self, message, sender, private):
        self.saw(message, sender)

    def saw(self, message, sender):
        """A peer is alive: add it if it is new, otherwise refresh it."""
        name = message["name"]
        if name == self.name:
            return
        with self.lock:
            peer = self.peers.get(name)
            is_new = peer is None
            if is_new:
                self.peers[name] = Peer(name, message["id"], sender)
            else:
                peer.id, peer.endpoint, peer.last_seen = message["id"], sender, time.monotonic()
        if is_new and self.joined:
            self.show("* " + name + " joined the chat")

    def on_bye(self, message, sender, private):
        with self.lock:
            peer = self.peers.get(message["name"])
            if peer is None or peer.id != message["id"]:
                return
            del self.peers[message["name"]]
        self.show("* " + message["name"] + " left the chat")

    def on_msg(self, message, sender, private):
        key = (message["id"], message["seq"])
        if key in self.seen:
            return  # already shown (the same datagram twice)
        self.seen.append(key)
        if message["id"] != self.id:
            self.saw(message, sender)
        self.show("[general] " + message["name"] + ": " + message["text"])

    def on_priv(self, message, sender, private):
        if not private or message["to"] != self.name:
            raise BadDatagram("private message not for us")
        text = decrypt(self.aes, message["name"], self.name, message["nonce"], message["ct"])
        self.saw(message, sender)
        self.show("[private] " + message["name"] + ": " + text)

    def timers(self):
        now = time.monotonic()
        if now >= self.next_heartbeat:
            self.next_heartbeat = now + HEARTBEAT_EVERY
            self.send("here", self.channel)
        gone = []
        with self.lock:
            for name, peer in list(self.peers.items()):
                if now - peer.last_seen > GONE_AFTER:
                    del self.peers[name]
                    gone.append(name)
        for name in gone:
            self.show("* " + name + " left the chat (not heard for %d s)" % GONE_AFTER)

    # ---- joining and leaving

    def join(self):
        """Task 2: say hello, wait one second for answers, then join (or give up)."""
        threading.Thread(target=self.network_loop, daemon=True).start()
        self.send("hello", self.channel)
        deadline = time.monotonic() + PROBE_TIME
        while time.monotonic() < deadline and self.taken_by is None:
            time.sleep(0.05)
        if self.taken_by is not None:
            self.show("! the name %s is already used by %s:%d - choose another one"
                      % ((self.name,) + tuple(self.taken_by)))
            return False
        self.next_heartbeat = time.monotonic() + HEARTBEAT_EVERY  # before joined: no extra "here"
        self.joined = True
        self.send("join", self.channel)
        self.show("* you joined the chat as " + self.name + " (port %d)" % self.port)
        self.show_users()
        return True

    def show_users(self):
        with self.lock:
            peers = sorted(self.peers.values(), key=lambda p: p.name.lower())
        self.show("online: %d" % (len(peers) + 1))
        self.show("  %-20s (you, private port %d)" % (self.name, self.my_port))
        for p in peers:
            self.show("  %-20s %s:%d" % (p.name, p.endpoint[0], p.endpoint[1]))

    def close(self):
        if self.joined:
            self.send("bye", self.channel)
        self.running = False
        self.group_sock.close()
        self.priv_sock.close()
        self.log_file.close()

    # ---- the user (main thread)

    def command(self, line):
        """Return False when the user leaves."""
        if not line.startswith("/"):
            if len(line) > MAX_TEXT:
                self.show("! at most %d characters (this one has %d)" % (MAX_TEXT, len(line)))
            elif line.strip():
                self.send_general(line)
            return True
        parts = line.split(" ", 2)
        cmd = parts[0]
        if cmd == "/quit":
            return False
        if cmd == "/users":
            self.show_users()
        elif cmd == "/msg":
            if len(parts) < 3 or not parts[2].strip():
                self.show("! usage: /msg name text")
            elif parts[1] == self.name:
                self.show("! that is you")
            elif len(parts[2]) > MAX_TEXT:
                self.show("! at most %d characters (this one has %d)" % (MAX_TEXT, len(parts[2])))
            else:
                self.send_private(parts[1], parts[2])
        else:
            self.show("! commands: /msg name text, /users, /quit")
        return True

    def run(self):
        while True:
            try:
                line = input(self.prompt)
            except (EOFError, KeyboardInterrupt):
                break
            if self.interactive:
                # input() leaves the typed line on screen; the chat shows it again when it
                # comes back from the network, so remove it (cursor up, erase line)
                sys.stdout.write("\033[A\033[K")
                sys.stdout.flush()
            if not self.command(line.rstrip("\r\n")):
                break


def main():
    parser = argparse.ArgumentParser(description="A UDP chat for the local network.")
    parser.add_argument("name", help="your name in the chat (unique, no spaces)")
    parser.add_argument("port", type=int, help="the port of the chat, the same for every peer")
    parser.add_argument("passphrase", help="secret of the chat; private messages are encrypted with it")
    parser.add_argument("--group", default="239.255.42.99", help="multicast group (default %(default)s)")
    parser.add_argument("--iface", help="IP of the local network card to use (default: the OS picks)")
    parser.add_argument("--broadcast", metavar="ADDR",
                        help="use broadcast to ADDR (e.g. 192.168.1.255) instead of multicast")
    args = parser.parse_args()

    if not NAME_RE.match(args.name):
        parser.error("the name must be 1-20 letters, digits, '_', '.' or '-'")
    if not 1 <= args.port <= 65535:
        parser.error("the port must be between 1 and 65535")

    chat = Chat(args.name, args.port, args.passphrase, args.group, args.iface, args.broadcast)
    if not chat.join():
        chat.close()
        sys.exit(1)
    try:
        chat.run()
    finally:
        chat.close()
        print("* you left the chat")


if __name__ == "__main__":
    main()
