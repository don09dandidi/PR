# Lab 3 – A Local Network Chat

A chat for the local network over UDP, in Python, with no server: every running
copy of `chat.py` is a peer that both sends and receives.

- **General channel:** one datagram to the multicast group `239.255.42.99`
  (or a broadcast address with `--broadcast`), received by every peer.
- **Who is online:** `hello` → answers within a second → `join`; a heartbeat
  every 5 s; `bye` on `/quit`; 15 s of silence = gone. Names are unique.
- **Private messages:** one datagram, sent only to the receiver's own endpoint.
- **Security:** private messages are encrypted with AES-256-GCM, with a key
  derived from the passphrase by PBKDF2-HMAC-SHA256.

Only the `socket` module is used for the network (`socket`, `bind`, `sendto`,
`recvfrom`, `setsockopt`, `close`, plus `select`). The `cryptography` package
is used only for AES-GCM, which the Python standard library does not have.

| File | What it is |
|---|---|
| `chat.py` | the chat (the whole program) |
| `test_chat.py` | 14 end-to-end tests: real peers as processes, real UDP |
| `requirements.txt` | `cryptography` (for AES-GCM) |
| `report/` | the report (`report.tex`, compiled `raport.pdf`): design, tests, answers to all the questions |

## Install

Python 3.9 or newer.

```sh
cd lab3
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

(Windows: `py -m venv .venv` and `.venv\Scripts\pip install -r requirements.txt`.)

## Run

```sh
.venv/bin/python chat.py NAME PORT PASSPHRASE
```

All the peers of one chat use the same port and the same passphrase. Three peers
on one computer, each in its own terminal:

```sh
.venv/bin/python chat.py Ana   5000 "blue horse"
.venv/bin/python chat.py Ion   5000 "blue horse"
.venv/bin/python chat.py Maria 5000 "blue horse"
```

| You type | What happens |
|---|---|
| `hello everyone` | everybody sees `[general] Ana: hello everyone` |
| `/msg Ion see you at five` | only Ion sees `[private] Ana: see you at five` |
| `/users` | who is online, with the endpoint of each peer |
| `/quit` (or Ctrl-D) | leave; the others see `* Ana left the chat` |

Options:

| Option | Meaning |
|---|---|
| `--iface 192.168.1.20` | the local IP of the network card to use for multicast (if the computer has several, e.g. Wi-Fi + VPN) |
| `--group 239.1.2.3` | another multicast group (default `239.255.42.99`) |
| `--broadcast 192.168.1.255` | broadcast to this address instead of multicast (also `255.255.255.255`) |

Every peer writes `chat-NAME.log` in the current folder: one line for every
datagram it sends, receives or drops (time, endpoint, kind, size, reason):

```
2026-11-30 13:25:01.048 SEND 239.255.42.99:5000    join    58 B
2026-11-30 13:25:01.050 DROP 172.18.14.254:51341   ?      100 B  not JSON
2026-11-30 13:25:01.557 RECV 172.18.14.254:49203   msg     86 B
```

## Two or more computers

1. Put the computers on the same network. Many Wi-Fi networks (university,
   guest networks) block multicast and broadcast between clients: use the
   hotspot of a phone.
2. Allow Python through the firewall (macOS asks on the first run; on Windows
   allow "Private networks"; on Linux open UDP on the chat port and on the
   ephemeral ports).
3. Start the chat on each computer with the same port and passphrase.
4. If the peers do not see each other, give the Wi-Fi address with
   `--iface <your IP>` (find it with `ipconfig getifaddr en0` on macOS,
   `ipconfig` on Windows, `ip addr` on Linux), or try `--broadcast <subnet>.255`.

## Tests

```sh
.venv/bin/python -m unittest -v test_chat.py     # about 1 minute (one test waits for the 15 s timeout)
```

## The datagrams

One message = one datagram = one JSON object in UTF-8. Every datagram has
`v` (1), `type`, `id` (random, chosen at start, different for each running
peer) and `name` (the sender).

| `type` | Sent to | Extra fields | Meaning |
|---|---|---|---|
| `hello` | group | | I want to join with this name |
| `here` | sender of `hello` / group | | I am online (answer to `hello`, and the heartbeat every 5 s) |
| `taken` | sender of `hello` | | your name is already used |
| `join` | group | | I have joined |
| `bye` | group | | I am leaving |
| `msg` | group | `seq`, `text` | general channel |
| `priv` | receiver only | `to`, `nonce`, `ct` | private message: base64 nonce and AES-GCM ciphertext+tag |

```json
{"v":1,"type":"msg","id":"9f2c41d07a3b8e65","name":"Ana","seq":3,"text":"hello everyone"}
{"v":1,"type":"priv","id":"9f2c41d07a3b8e65","name":"Ana","to":"Ion","nonce":"…","ct":"…"}
```

Private messages: key = PBKDF2-HMAC-SHA256(passphrase, salt = `"lan-chat-lab3/port=" + port`,
200 000 iterations, 32 bytes); AES-256-GCM with a random 12-byte nonce;
associated data = `"priv|" + sender + "|" + receiver`. Another program that
follows this table can talk to this chat.
