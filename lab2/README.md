# Lab 2 – A Coffee Shop Server

A coffee shop server over raw TCP sockets (Python `socket` module only: no
`socketserver`, no HTTP/RPC/messaging libraries). Clients order coffee, tea and
croissants; a fixed pool of workers prepares the orders; a provider restocks.

| File | What it is |
|---|---|
| `server.py` | the server: one thread per connection, one worker per logical CPU |
| `client.py` | the interactive client **and** provider (one program, two roles) |
| `protocol.py` | shared: products, limits, message framing (`LineReader`), parsing |
| `test_shop.py` | end-to-end tests: real server, real TCP clients |
| `bench.py` | the measurements of the report (`race`, `unsafe`, `mixed`, `workers`) |
| `report/` | the report (`report.tex`, compiled `raport.pdf`) |

## Run

Python 3.10 or newer, nothing to install.

```sh
cd lab2
python3 server.py 5555                        # the server, on port 5555
python3 client.py client   127.0.0.1 5555     # a client (open several terminals)
python3 client.py provider 127.0.0.1 5555     # the provider
python3 -m unittest -v test_shop.py           # the tests (~3 s)
```

Server options: `--workers N` (default: number of logical CPUs, e.g. use
`--workers 2` to show more clients than workers), `--host` (default `0.0.0.0`),
`--state FILE` (default `stock.json`), `--fresh` (ignore the saved stock).

Between two computers on the same network: start the server on one, then on the
other `python3 client.py client <server-ip> 5555` (allow the port in the firewall).

## Protocol

Text, UTF-8, one message per line ending in `\n`, at most 1024 bytes. Commands
are case-insensitive; an order or a delivery is a list of `product quantity`.

| Client sends | Server answers |
|---|---|
| `MENU` | `MENU coffee (4 s): 12 in stock; tea (3 s): 30 in stock; croissant (2 s): 7 in stock` |
| `ORDER croissant 2 tea 1 coffee 1` | `ACCEPTED order 7, ready in 11 s` at once, later `READY order 7: coffee 1, tea 1, croissant 2` |
| | or `REFUSED not enough in stock. croissant: asked 9, only 7 left` |
| `PROVIDER` | `PROVIDER ok, you are the provider ...` (only one provider at a time) |
| `DELIVER coffee 20 croissant 10` | `DELIVERED coffee 20, croissant 10. Stock now: ...` (provider only) |
| `HELP`, `QUIT` | the commands; `BYE` and the server closes |
| anything wrong | `ERROR <why>`; the connection stays open |

Sent by the server on its own: `WELCOME ...` on connect, `READY ...` from a
worker, `ALERT low stock: croissant, only 3 left` to the provider.

## Design

```
                 accept()                 ┌───────────── orders queue (FIFO) ─────────────┐
 main thread ──────────────► conn thread ─┤ put(order)                         get()      ├─► worker-1..N
 (listening      one per     (reads lines,│ producers                          consumers  │   (prepare =
  socket)        connection   answers)    └───────────────────────────────────────────────┘    wait, then READY)
                                 │ take/add                                            │
                                 └──────────────► Stock (one lock) ◄──── cancel → products back
```

- **Stock**: the check “is there enough of everything?” and the subtraction
  happen in one step under `Stock._lock`, all products or none.
- **Order** state machine `queued → preparing → ready | cancelled`, guarded by
  its own lock, so a cancel and a finishing worker can't both win: the products
  go back to the stock exactly once and a cancelled order is never READY.
- **Preparation** is `order.cancelled.wait(seconds)`: a worker sleeps, but
  wakes up at once when the client disappears.
- **Sending**: every write to a socket takes that connection's `send_lock`.
- **Provider alerts**: sent by the thread whose order made a product fall
  below 5; kept in `pending_alerts` while no provider is connected.
- **Failures**: keepalive (10 s idle, 3 probes × 5 s) detects a dead network,
  `SO_SNDTIMEO` stops a client that never reads from blocking a worker, every
  connection thread catches its own errors.
- **Bonus**: the stock is saved to `stock.json` after every change (written to
  a temp file and renamed, so never half-written) and restored on restart; the
  server listens on all interfaces, so it works between two computers.

## Answers for the defense

### Task 1
1. **Cutting bytes into messages.** `LineReader` (protocol.py) appends every
   `recv()` to a buffer and returns only complete lines up to `\n`. A message in
   two pieces stays in the buffer until the rest arrives; two messages in one
   `recv()` come out as two lines, the second one from the buffer without a new
   `recv()`. A line longer than 1024 bytes is answered with an error and dropped
   up to its `\n`.
2. **Answer at once, READY later.** Preparing takes seconds (11 s for the
   example). If the server answered only when ready, the client would see
   nothing all that time and could not tell “accepted and waiting” from
   “refused” or “server hung”, and could not ask anything else meanwhile.

### Task 2
1. **Shared data:** the stock (`Stock._lock`), the order queue (`queue.Queue`,
   internally locked), each order's state (`Order._lock`), each socket for
   writing (`Connection.send_lock`), each connection's set of orders
   (`orders_lock`), the provider and pending alerts (`_provider_lock`), the
   order counter (`_id_lock`).
2. **The last croissant without the lock:** stock = 1. Thread A reads 1, sees
   1 ≥ 1. Thread B reads 1, sees 1 ≥ 1. A writes 1−1 = 0, B writes 1−1 = 0. Both
   are accepted, two croissants sold from one, stock says 0 (or −1 with
   `-=`). With the lock, B checks only after A has subtracted, sees 0 and is refused
   (test `test_only_one_gets_the_last_croissant`: 20 clients, 1 croissant).
3. **Worker writes while the client thread reads:** reading and writing a
   TCP socket from two threads is fine (full duplex). What needs care is two
   threads *writing*: the connection thread sending an answer and the worker
   sending READY. Without `send_lock`, `sendall` of the two messages could
   interleave and the client would get mixed bytes. Also the worker must not
   crash if the client already left: the send error is caught and logged.
4. **One worker per CPU core:** the classic rule for CPU-bound work: more
   threads than cores only adds switching. Here the work is simulated by
   *waiting*, so the CPU is idle: twice as many workers would prepare twice as
   many orders at once and the queue would be shorter. The limit models the
   real shop (a fixed number of baristas), not the CPU.

### Task 3
1. **Which is the provider:** the connection that sends `PROVIDER` first
   (`client.py provider` sends it automatically). The server marks that
   `Connection` and keeps a reference in `Shop.provider`; only one at a time.
   `DELIVER` checks the flag. (No password: anyone can claim it, which is enough
   for the lab.)
2. **A delivery and an order at the same moment:** both are a read-modify-write
   of the same counter under the same `Stock._lock`, so one runs completely
   after the other: 20 + 5 − 2 = 23 in either order. Test
   `test_orders_and_deliveries_at_once_lose_nothing` sends 100 orders from 10
   clients and 50 deliveries at the same time and checks the total.
3. **Who sends the alert:** the connection thread of the client whose order
   made the stock fall below 5, right after it answered ACCEPTED. If no provider
   is connected, the product goes into `pending_alerts`, and the provider's own
   connection thread sends it when it sends `PROVIDER`.

### Task 4
1. **Noticing a client is gone:** `recv()` returns 0 when it closed the
   connection or its process ended (the OS sends FIN, at once). A connection
   reset (RST) raises `ConnectionResetError` (also at once). If the network
   disappears (cable pulled, Wi-Fi gone) nothing arrives at all: the server
   notices only through TCP keepalive (~25 s) or when a send to it fails.
2. **Client gone while its order is prepared:** its connection thread calls
   `disconnect()`, which cancels every order of that client: `Order.cancel()`
   sets the state to cancelled and sets the `cancelled` event. The worker is
   inside `cancelled.wait(seconds)`, so it wakes up at once and drops the
   order. The products are added back to the stock by `disconnect()`, once,
   because only the call that changed the state from queued/preparing returns
   true. Orders still in the queue are skipped by the worker that gets them.
3. **Keyboard and socket at the same time:** the server sends READY and ALERT
   without a request; if the client only read the socket after the user pressed
   Enter, those messages would wait unseen, and while blocked in `recv()` it
   could not read the keyboard. `client.py` uses two threads: the main thread
   reads the keyboard, a receiver thread reads the socket and prints each
   message above the line being typed (redrawing that line). When the server
   disappears, the receiver wakes the main thread with a signal and the program
   ends.

### Control questions
1. **Listening vs accepted sockets:** the listening socket only receives new
   connections (`accept()`); it never carries data. Each `accept()` returns a
   new socket for one client, used for the conversation. With 5 clients and the
   provider: 1 listening socket and 6 connected sockets.
2. **One send is not one receive:** TCP is a byte stream, it has no message
   boundaries; the OS may split or merge data (buffers, segment size, Nagle).
   The protocol ends every message with `\n` and the receiver rebuilds them
   (`LineReader`).
3. **`recv()` returns 0:** the peer closed its side normally (FIN), no more
   data will come. A reset (`ConnectionResetError`) means the connection was
   aborted (RST: the process was killed with unread data, or the peer has no
   such connection anymore); data may have been lost. In both cases the server
   cancels the client's orders and closes the socket.
4. **Producer-consumer:** producers are the connection threads (they put
   accepted orders), consumers are the workers (they get the oldest order), the
   queue between them is the `queue.Queue` of orders.
5. **Cost of a thread waiting for a client:** a blocked thread uses no CPU, but
   it holds a stack (several MB of reserved virtual memory) and a kernel thread. With
   1000 clients: 1000 threads, more memory and scheduling, and OS limits. The
   alternative is one thread with `select`/`epoll` (or asyncio) watching all
   sockets.
6. **A race without locks:** see Task 2.2 (last croissant). Another one: a
   delivery of 20 and an order of 2 on stock 10: both read 10, the order writes
   8, the delivery writes 30: the order's change is lost (should be 28).
7. **What identifies a TCP connection:** the 4-tuple (client IP, client port,
   server IP, server port) (plus the protocol). Five clients on the same
   machine get five different client ports from the OS, so the five
   connections to the same server port are different tuples, and `accept()`
   returns a separate socket for each.
