# Laboratory Work 3 – A Local Network Chat (report)

A peer-to-peer chat over UDP in Python. No server: each running `chat.py` is a
peer. Build and run instructions are in [README.md](README.md).

| Task | Status | Where in `chat.py` |
|---|---|---|
| 1. General channel (one datagram for everybody) | done | `open_group_socket`, `send_general`, `on_msg` |
| 2. Who is online (no server) | done | `join`, `on_hello`, `on_taken`, `saw`, `on_bye`, `timers` |
| 3. Private messages (one peer only) | done | `open_private_socket`, `send_private`, `on_priv` |
| 4. Secure private messages | done | `derive_key`, `encrypt`, `decrypt` |
| Log file, bad datagrams dropped and logged | done | `log`, `decode`, `handle` |

## 1. Design

```
                     ┌─────────────────────────── peer "Ana" ───────────────────────────┐
  multicast 239.255.42.99:5000 ──► group socket   0.0.0.0:5000  (SO_REUSEADDR/PORT,     │
  (general + presence)             │              joined to the group)                  │
                                   ▼                                                     │
                            network thread: select() on both sockets ── show() ──► screen│
                                   ▲              + heartbeat every 5 s, timeout 15 s    │
  unicast to 192.168.1.20:51234 ─► private socket 0.0.0.0:51234 (port chosen by the OS)  │
  (private + answers)              │  every datagram of Ana is SENT from this socket     │
                                   └──────────── main thread: input() → command() ───────┘
```

- **Two sockets.** The group socket is bound to `0.0.0.0:PORT`, shared by all
  peers of the computer (`SO_REUSEADDR`, `SO_REUSEPORT`), and joined to the
  multicast group with `IP_ADD_MEMBERSHIP`. The private socket is bound to
  `0.0.0.0:0`: the OS gives it a free port, different for every peer. All
  datagrams are sent from the private socket, so the source endpoint that the
  others see in `recvfrom` is unique to the sender, and that is where private
  messages and answers go.
- **Two threads.** The main thread reads the keyboard (`input`). The network
  thread waits on both sockets with `select` (0.5 s timeout) and also sends the
  heartbeat and removes silent peers. The table of peers is protected by a lock.
- **Display while typing.** `show()` erases the current line (`\r\033[K`),
  prints the message and redraws the prompt and what the user had typed
  (`readline.get_line_buffer()`).
- **Robustness.** `decode()` checks every datagram: size ≤ 4096 B, UTF-8, JSON
  object, `v == 1`, known `type`, every field with the right type, a valid
  name, text ≤ 500 characters. Anything else raises `BadDatagram`, which is
  logged as `DROP` with the reason; nothing else can come out of it, so the
  chat never crashes on a datagram.

### Joining (Task 2)

```
 new peer Maria                      Ana, Ion (already in the chat)
   hello{name:Maria} ── group ──►    (name free) here ── unicast ──► Maria: adds Ana, Ion silently
                                     (name = mine) taken ── unicast ──► Maria: "name already used", exit 1
   ... waits 1 s ...
   join{name:Maria}  ── group ──►    add Maria, print "* Maria joined the chat"
   here  every 5 s   ── group ──►    refresh last_seen
   bye on /quit      ── group ──►    remove, print "* Maria left the chat"
   (killed: silence) ─────────────►  after 15 s without a datagram: "* Maria left the chat (not heard for 15 s)"
```

### Datagram sizes

Measured with `chat.encode` / `chat.encrypt`, with a 19-character name:

| 500 characters of | general (`msg`) | private (`priv`) |
|---|---|---|
| ASCII (`a`) | 596 B | 824 B |
| Romanian letters (`ș`, 2 bytes in UTF-8) | 1 096 B | 1 492 B |
| emoji (4 bytes in UTF-8) | 2 096 B | 2 824 B |

A `here` heartbeat is 58 B. PBKDF2 with 200 000 iterations takes 49 ms on this
computer, once at start.

## 2. Tests

`test_chat.py` starts real peers (`chat.py` processes) on a fresh port, types
into their standard input and reads what they print and log.

```
test_changed_ciphertext_is_dropped ... ok
test_garbage_is_dropped_and_logged ... ok
test_general_channel_reaches_everybody_once ... ok
test_killed_peer_is_gone_after_15_seconds ... ok
test_log_has_a_line_per_datagram ... ok
test_message_longer_than_500_is_refused ... ok
test_name_in_use_is_refused ... ok
test_new_peer_sees_who_is_online_within_a_second ... ok
test_others_see_join_and_quit ... ok
test_private_message_is_encrypted_and_other_key_cannot_read ... ok
test_private_message_reaches_only_its_receiver ... ok
test_private_message_to_nobody ... ok
test_same_name_at_the_same_moment ... ok
test_unicode_message ... ok
----------------------------------------------------------------------
Ran 14 tests in 57.1s
OK
```

Also checked by hand on macOS: the broadcast mode with `255.255.255.255` and
with the subnet broadcast address (general and private messages both work),
and, in a pseudo-terminal, that a message arriving while the user is typing is
printed above the half-typed line, which stays editable.

A session with three peers on one computer: Ana starts, then Ion, then Maria,
who types `hello everyone` and `/msg Ion see you at five` and quits; then Ion
types `/msg Ghost hi`. Ion's output:

```
* you joined the chat as Ion (port 5000)
online: 2
  Ion                  (you, private port 55125)
  Ana                  172.18.14.254:53600
* Maria joined the chat
[general] Maria: hello everyone
[private] Maria: see you at five
* Maria left the chat
! Ghost is not online (see /users)
* Ana left the chat
* you left the chat
```

Ana's output – she sees the general message but not the private one:

```
* you joined the chat as Ana (port 5000)
online: 1
  Ana                  (you, private port 53600)
* Ion joined the chat
* Maria joined the chat
[general] Maria: hello everyone
* Maria left the chat
* you left the chat
```

Garbage sent to the chat port is dropped and logged (from a peer's log):

```
2026-11-30 13:25:01.050 DROP 172.18.14.254:51341   ?      100 B  not JSON
2026-11-30 13:25:01.050 DROP 172.18.14.254:51341   ?        2 B  not our format
2026-11-30 13:25:01.051 DROP 172.18.14.254:51341   ?      658 B  text too long
2026-11-30 13:25:01.051 DROP 172.18.14.254:51341   ?     5000 B  too long
2026-11-30 13:25:01.051 DROP 172.18.14.254:51341   ?       61 B  bad name
2026-11-30 13:25:01.557 RECV 172.18.14.254:49203   msg     86 B
```

The defense needs at least three peers on at least two computers: see
"Two or more computers" in the README (use a phone hotspot if the Wi-Fi blocks
multicast).

## 3. Questions for the defense

### Task 1: The general channel

**1. Why is the socket bound to 0.0.0.0, and not to the IP address or 127.0.0.1?**
A general message is addressed to the multicast group (or a broadcast address),
not to the IP of the computer. A socket bound to `192.168.1.20` only accepts
datagrams whose destination is `192.168.1.20`, so it would not receive the
group traffic. `127.0.0.1` exists only inside the computer: nothing from the
network reaches it. `0.0.0.0` means "any address of this computer": unicast,
broadcast and multicast datagrams for that port, on every network card, and it
keeps working when DHCP gives the computer another IP.

**2. How can several peers on the same computer bind the same port? Which of them receive a general message?**
Each sets `SO_REUSEADDR` (and `SO_REUSEPORT` on macOS/Linux) before `bind`; without
it the second `bind` fails with "Address already in use". For multicast and
broadcast datagrams the kernel gives a copy to **every** socket bound to that
port (and member of the group), so all the peers receive the general channel.
A unicast datagram to the shared port reaches only one of them – that is why
private messages use a second socket (Task 3).

**3. Your own message comes back to you. How does your chat recognise it?**
Each peer picks a random 64-bit `id` at start (`os.urandom(8)`) and puts it in
every datagram. Presence datagrams (`hello`, `here`, `join`, `bye`) with our
own `id` are ignored. For general messages the chat does **not** print the line
when sending it: it prints it when it comes back from the group
(`IP_MULTICAST_LOOP` = 1), so the author sees it exactly once and in the same
order as the others. The pair (`id`, `seq`) of the last 1000 messages is kept,
so even a datagram received twice is shown once. The name or the IP would not
be enough: several peers can share an IP, and the name is only checked at join.

**4. Why at most 500 characters? What would happen to 100 000 characters?**
500 characters keep a message in one small datagram: 596 B in ASCII, at most
2 824 B for a private message of emoji, all far below the UDP limit and the
4 096 B the receivers accept; ordinary text fits in one Ethernet frame (1 500 B)
without IP fragmentation. 100 000 characters are at least 100 000 bytes, more
than a UDP datagram can carry (65 507 B of data over IPv4): `sendto` fails with
`EMSGSIZE` "Message too long". On macOS the limit is even lower
(`net.inet.udp.maxdgram = 9216`: 9 217 bytes already fail, checked). Splitting
it into many datagrams would need numbering, reassembly and retransmission –
rebuilding TCP. Our chat refuses lines over 500 characters before sending, and
the receivers drop datagrams over 4 096 bytes as "too long".

### Task 2: Who is online

**1. How does a new peer learn who is already online, and how long does it take?**
It sends `hello` to the group. Every peer already in the chat answers at once
with `here`, sent by unicast to the endpoint the `hello` came from. The new
peer collects the answers for 1 second (`PROBE_TIME`), then sends `join` to the
group and prints the list. On a LAN the answers arrive in a few milliseconds;
the new peer waits the whole second because it cannot know how many peers
there are, nor whether somebody will answer `taken`. A peer whose answer was
lost is learned from its next heartbeat (≤ 5 s).

**2. A peer is killed. How and when do the others notice? Why not at once, like TCP?**
A killed peer sends no `bye`. The others see that its heartbeats stop: the
network thread removes a peer not heard from for 15 s (`GONE_AFTER`), checked
every ≤ 0.5 s. Since the last heartbeat was 0–5 s before the kill, the others
notice 10–15.5 s after it (the test measured ~10–15 s). UDP has no connection:
the kernels keep no state about the other side, so when the process dies its
OS sends nothing to anybody. With TCP the OS of the killed process closes the
connection and sends a FIN (or RST), so the server's `recv` returns at once.
For UDP, silence because of death, a lost datagram or a slow network look the
same; only a timeout can decide.

**3. Two peers start with the same name at the same moment. What happens?**
Both send `hello`; neither has joined yet. Each receives the other's `hello`
with its own name: the peer with the smaller `id` (random) keeps the name and
answers `taken`; the peer with the bigger `id` gives up as soon as it sees
the other's `hello` (or the `taken`). So exactly one of them joins (test
`test_same_name_at_the_same_moment`), the other prints "the name … is already
used" and exits with code 1. If a `hello` were lost, both could join; the chat
would then send private messages to whichever endpoint it heard last.

### Task 3: Private messages

**1. Several peers on one computer share the chat port. How does a private message reach the right one?**
It is not sent to the shared port. Each peer has its own private socket,
bound to `0.0.0.0:0`, so the OS gives each peer a different port. Every
datagram of a peer is sent from that socket, so the others learn its endpoint
(IP + private port) from `recvfrom` (`/users` shows it). A private message is
one `sendto` to that endpoint, and only that one socket has that port.

**2. Why is a private message not sent to everybody, with the receiver's name inside?**
Then every peer would receive it, and "do not show it" would be only a
promise of the other programs: a changed program or Wireshark on any computer
would read it. It would also cost every peer a datagram for nothing. Sent by
unicast, the other peers never receive it (`test_private_message_reaches_only_its_receiver`
checks that Maria's log has no `priv` line). It still crosses the network,
where somebody could capture it – that is what Task 4 is for.

**3. What happens to a private message sent to a peer that left a second ago?**
If it left with `/quit`, its `bye` removed it, so the chat answers
"X is not online". If it was killed, it stays in the table for up to 15 s; the
datagram is sent to a port where nobody listens, the receiving OS drops it
(and may answer with an ICMP "port unreachable", which an unconnected UDP
socket ignores; on Windows `recvfrom` raises an error, which the chat catches).
The sender gets no error: the message is lost silently.

**4. UDP can lose a private message. How could the sender know that it arrived?**
With acknowledgements: give each private message a number; the receiver
answers with `ack{number}` to the sender's endpoint; the sender keeps the
message until the ack arrives, sends it again after a timeout (e.g. 500 ms),
and after a few tries tells the user "Ion did not receive it". The receiver
remembers the numbers it has shown, so a message sent again because its ack
was lost is not shown twice. (Not implemented: the lab does not ask for it.)

### Task 4: Secure private messages

**1. Why is the key derived with a KDF, and not taken from the bytes of the passphrase?**
AES-256 needs exactly 32 bytes, and a passphrase has any length and is made
of a few printable characters, far from 256 random bits. A KDF turns any
passphrase into 32 uniformly distributed bytes. PBKDF2-HMAC-SHA256 with
200 000 iterations is also slow on purpose (49 ms here): somebody who captured
datagrams and tries passphrases from a dictionary needs 200 000 HMACs per
guess, not one. The salt (`"lan-chat-lab3/port=" + port`) must be the same for
every peer, because the peers exchange nothing before they share the key.

**2. Which algorithm encrypts your messages? Why must its nonce never repeat, and where do yours come from?**
AES-256-GCM (from the `cryptography` package). GCM is counter mode: the
ciphertext is the plaintext XOR a keystream made from (key, nonce). The same
nonce twice with the same key gives the same keystream, so the XOR of the two
ciphertexts is the XOR of the two plaintexts (knowing one reveals the other),
and the authentication key can be computed, which allows forgeries. Our nonces
are 12 random bytes from `os.urandom` (the OS's cryptographic generator), a
new one per message, sent in the datagram. With 96 random bits a repetition is
negligible for far more messages than a chat sends (NIST's limit is 2³²
messages per key). A counter would repeat after a restart, and the peers do
not coordinate theirs, so random is simpler and safe here.

**3. Who can read a private message between Ana and Ion? What would be needed so that only they can?**
Everybody who knows the passphrase: every member of the chat has the same key,
so Maria, if she captures the datagram on the Wi-Fi, can decrypt it. For only
Ana and Ion, they need a key that only the two of them have: each peer
generates a key pair (e.g. X25519), sends its public key with `join`, and Ana
and Ion compute a shared secret with Diffie-Hellman and derive their pair key
(HKDF). To stop a member from replacing the public keys (man in the middle),
the public keys must be authenticated – fingerprints compared in person, or
signed. That is end-to-end encryption as in Signal.

**4. Can somebody without the passphrase change an encrypted message without the receiver noticing?**
No. GCM computes a 128-bit authentication tag over the ciphertext and the
associated data (`"priv|Ana|Ion"`). Changing any bit of the ciphertext, the
nonce, the sender or the receiver makes `decrypt` raise `InvalidTag`; the
datagram is dropped and logged as "cannot decrypt" (`test_changed_ciphertext_is_dropped`).
Without the key a valid tag cannot be computed. What it does not stop: sending
again an exact copy of a captured datagram (a replay) – that would need a
number or time inside the associated data and a memory of what was received.
The general channel is not encrypted and not authenticated at all.

## 4. Control questions

**1. Which promises of TCP does UDP not make? Which did the chat rebuild?**
TCP promises a connection (both sides know the other is there and when it
leaves), reliable delivery (retransmission), order, no duplicates, flow and
congestion control, and a byte stream. UDP promises none of these: only
datagram boundaries and a checksum. The chat rebuilt *knowing who is there and
when they leave* (`hello`/`here`/`join`/`bye`, heartbeats, the 15 s timeout)
and *no duplicates* on the general channel (`id`, `seq`); integrity against
tampering for private messages comes from GCM. It does without retransmission
(a lost message is lost), without order (a peer's messages could arrive out of
order – on a LAN, rarely) and without flow or congestion control (people type
slowly; a datagram is ≤ 3 KB).

**2. Why is one `sendto` always one `recvfrom` with UDP, while one `send` is not one receive with TCP? Why no delimiter and no length prefix?**
UDP is message-oriented: one `sendto` makes one datagram, the receiving
kernel keeps it whole in the queue, and one `recvfrom` returns exactly one
datagram (or nothing; a datagram is never split or joined with another).
TCP is a byte stream: the kernel cuts and joins bytes into segments as it
likes (Nagle, MSS, buffer sizes), so one `send` may arrive in several `recv`s,
or several in one. So the datagram's boundary is the message's boundary: one
JSON object per datagram, and `json.loads` of what `recvfrom` returned.

**3. How big can a UDP datagram be? Why stay below about 1 400 bytes?**
The UDP length field has 16 bits: 65 535 bytes including the 8-byte header,
so at most 65 507 bytes of data over IPv4 (minus the 20-byte IP header), 65 527
over IPv6; operating systems may allow less (macOS: 9 216 by default). An
Ethernet frame carries 1 500 bytes of IP (1 472 of UDP data); a bigger datagram
is cut into IP fragments. If one fragment is lost, the whole datagram is lost,
so the loss rate multiplies; many firewalls and NATs drop fragments; and the
path can have a smaller MTU than 1 500 (PPPoE, VPN, tunnels, IPv6 in IPv4).
About 1 400 bytes leaves room for those extra headers. Our usual messages are
60–600 bytes; only 500 characters of emoji go above it.

**4. Broadcast vs multicast? Which one does the chat use, and what would change with the other?**
Broadcast (`255.255.255.255` or the subnet's `x.x.x.255`) goes to every host of
the subnet: every computer's kernel receives and processes it, even those not
running the chat, and it does not cross routers (IPv4 only, no broadcast in
IPv6). Multicast goes to a group address (224.0.0.0/4); only the hosts that
joined the group (`IP_ADD_MEMBERSHIP`, which sends an IGMP report) process it,
switches with IGMP snooping forward it only to them, and it can cross routers
if the TTL allows. The chat uses multicast by default, group `239.255.42.99`
(administratively scoped, for local use) with TTL 1, so it never leaves the
LAN. With `--broadcast ADDR` it uses broadcast: no group to join, but
`SO_BROADCAST` must be set on the sending socket, every host on the subnet gets
the traffic, and different chats can only be separated by the port. Some Wi-Fi
networks let one pass and block the other, which is why both are available.

**5. How many sockets does the chat use? To which address and port is each bound, and why?**
Two. The *group socket* is bound to `0.0.0.0:PORT` with `SO_REUSEADDR` /
`SO_REUSEPORT` and joined to the group: all the peers, also on the same
computer, receive the general channel and the presence messages on the port of
the chat. The *private socket* is bound to `0.0.0.0:0`, a port the OS chooses,
unique to the peer: it sends every datagram (so its endpoint is the peer's
address for the others) and receives private messages and the answers to
`hello`, which a shared port could not deliver to the right peer. Both use
`0.0.0.0` so that they work on any network card and any IP.

**6. What does the UDP checksum protect against? Why is it not enough against somebody who changes datagrams on purpose?**
It is a 16-bit ones' complement sum of a pseudo-header (source and destination
IP, protocol, length), the UDP header and the data. It detects accidental
damage – bits flipped on the way, or a datagram delivered to the wrong
address – and the receiving kernel drops such datagrams. It uses no secret, so
whoever changes a datagram on purpose simply computes the new checksum (it is
also optional in IPv4 and cannot detect some errors, such as swapped 16-bit
words). Against deliberate changes one needs a cryptographic MAC with a
secret key: the GCM tag of our private messages.

## 5. Bonus: talking to another chat

The datagram format is documented in the README ("The datagrams"), including
the key derivation and the associated data, so another student's chat or a
program in another language can join the same chat if it follows that table.
