"""Coffee shop server: TCP sockets, one thread per connection, a fixed pool of
workers that prepare the orders.

    python3 server.py 5555

Threads:
  main          accepts connections and starts one connection thread for each
  conn-<ip:port> reads the messages of one client/provider and answers them
  worker-N      one per logical CPU; takes the oldest order from the queue and
                prepares it (producer-consumer: the connection threads produce
                orders, the workers consume them, the queue is between them)

Shared data and what protects it:
  stock           Stock._lock      check-and-take of an order is one step
  order queue     queue.Queue      (thread-safe, FIFO)
  order state     Order._lock      queued -> preparing -> ready | cancelled
  a connection    Connection.send_lock  the worker (READY) and the connection
                  thread (answers) may write to the same socket at once
  its orders      Connection.orders_lock
  provider, alerts Shop._provider_lock
  order numbers   Shop._id_lock
"""

import argparse
import itertools
import json
import logging
import os
import queue
import random
import socket
import struct
import sys
import threading
from pathlib import Path

from protocol import (
    LOW_STOCK,
    PRODUCTS,
    LineReader,
    LineTooLong,
    ProtocolError,
    format_items,
    parse_items,
    preparation_time,
)

log = logging.getLogger("shop")

HELP = (
    "HELP commands: MENU | ORDER <product> <qty> [<product> <qty> ...] | "
    "PROVIDER (become the provider) | DELIVER <product> <qty> ... (provider only) | QUIT"
)


# ---------------------------------------------------------------- stock


class Stock:
    """The products in stock. Every read-check-change happens under one lock, so
    two orders for the last croissant can't both see it and both take it, and a
    delivery and an order at the same moment don't lose each other's change."""

    def __init__(self, quantities: dict[str, int], state_file: Path | None = None):
        self._lock = threading.Lock()
        self._qty = {p: quantities.get(p, 0) for p in PRODUCTS}
        self.state_file = state_file
        self._save()

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return dict(self._qty)

    def take(self, items: dict[str, int]) -> tuple[bool, dict[str, int], dict[str, int]]:
        """Take all the items or none.

        Returns (taken, missing, low): `missing` is {product: left} for products
        without enough stock; `low` is {product: left} for products that fell
        below LOW_STOCK because of this order.
        """
        with self._lock:
            missing = {p: self._qty[p] for p, n in items.items() if self._qty[p] < n}
            if missing:
                return False, missing, {}
            low = {}
            for p, n in items.items():
                before = self._qty[p]
                self._qty[p] = before - n
                if self._qty[p] < LOW_STOCK <= before:
                    low[p] = self._qty[p]
            self._save()
            return True, {}, low

    def add(self, items: dict[str, int]) -> dict[str, int]:
        """A delivery, or the products of a cancelled order going back."""
        with self._lock:
            for p, n in items.items():
                self._qty[p] += n
            self._save()
            return dict(self._qty)

    def _save(self) -> None:
        """Bonus: keep the stock across restarts. Called with the lock held."""
        if not self.state_file:
            return
        tmp = self.state_file.with_suffix(".tmp")
        try:
            tmp.write_text(json.dumps(self._qty))
            os.replace(tmp, self.state_file)  # atomic: never a half-written file
        except OSError as e:
            log.error("could not save the stock to %s: %s", self.state_file, e)

    @staticmethod
    def load(state_file: Path | None) -> dict[str, int] | None:
        if not state_file or not state_file.exists():
            return None
        try:
            data = json.loads(state_file.read_text())
            if all(isinstance(data.get(p), int) and data[p] >= 0 for p in PRODUCTS):
                return {p: data[p] for p in PRODUCTS}
        except (OSError, ValueError, AttributeError):
            pass
        log.warning("ignoring unreadable stock file %s", state_file)
        return None


# ---------------------------------------------------------------- orders


class Order:
    QUEUED, PREPARING, READY, CANCELLED = "queued", "preparing", "ready", "cancelled"

    def __init__(self, number: int, conn: "Connection", items: dict[str, int], seconds: float):
        self.number = number
        self.conn = conn
        self.items = items
        self.seconds = seconds
        self.state = Order.QUEUED
        self._lock = threading.Lock()
        self.cancelled = threading.Event()  # wakes up the worker preparing it

    def start(self) -> bool:
        """Worker: queued -> preparing. False if it was cancelled meanwhile."""
        with self._lock:
            if self.state != Order.QUEUED:
                return False
            self.state = Order.PREPARING
            return True

    def finish(self) -> bool:
        """Worker: preparing -> ready. False if it was cancelled meanwhile."""
        with self._lock:
            if self.state != Order.PREPARING:
                return False
            self.state = Order.READY
            return True

    def cancel(self) -> str | None:
        """Connection thread: cancel if not ready yet. Returns the state it was
        in (so the products go back exactly once), None if already ready."""
        with self._lock:
            if self.state not in (Order.QUEUED, Order.PREPARING):
                return None
            was, self.state = self.state, Order.CANCELLED
        self.cancelled.set()
        return was


# ---------------------------------------------------------------- connections


class Connection:
    def __init__(self, sock: socket.socket, addr):
        self.sock = sock
        self.endpoint = f"{addr[0]}:{addr[1]}"
        self.is_provider = False
        self.send_lock = threading.Lock()
        self.orders_lock = threading.Lock()
        self.orders: set[Order] = set()

    def send(self, text: str) -> bool:
        """Send one message. Several threads send on the same socket (the
        connection thread its answers, a worker READY, another connection an
        ALERT), so a whole message is written under send_lock: two messages
        never interleave."""
        data = (text.replace("\n", " ") + "\n").encode("utf-8")
        try:
            with self.send_lock:
                self.sock.sendall(data)
            return True
        except OSError as e:
            log.error("[%s] send failed: %s", self.endpoint, e)
            # Wake up the connection thread blocked in recv(); it cleans up.
            try:
                self.sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            return False


def configure_socket(sock: socket.socket) -> None:
    """Keepalive: notice a client whose network is gone (no FIN, no RST) after
    ~25 s of silence instead of never; a send timeout: a client that stops
    reading can't block a worker forever."""
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    idle = getattr(socket, "TCP_KEEPIDLE", getattr(socket, "TCP_KEEPALIVE", None))  # Linux / macOS
    for opt, val in ((idle, 10), (getattr(socket, "TCP_KEEPINTVL", None), 5), (getattr(socket, "TCP_KEEPCNT", None), 3)):
        if opt is not None:
            try:
                sock.setsockopt(socket.IPPROTO_TCP, opt, val)
            except OSError:
                pass
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDTIMEO, struct.pack("ll", 10, 0))
    except (OSError, struct.error):
        pass


# ---------------------------------------------------------------- the shop


class Shop:
    def __init__(self, stock: Stock, workers: int, prep_times: dict[str, float] = PRODUCTS):
        self.stock = stock
        self.prep_times = prep_times
        self.orders: queue.Queue[Order | None] = queue.Queue()  # FIFO: oldest first
        self._id_lock = threading.Lock()
        self._next_id = itertools.count(1)
        self._provider_lock = threading.Lock()
        self.provider: Connection | None = None
        self.pending_alerts: set[str] = set()  # products low while no provider was connected
        self.workers = [
            threading.Thread(target=self._worker, name=f"worker-{i + 1}", daemon=True) for i in range(workers)
        ]

    def start(self) -> None:
        for w in self.workers:
            w.start()

    def stop(self) -> None:
        for _ in self.workers:
            self.orders.put(None)

    # ---- workers (consumers)

    def _worker(self) -> None:
        while True:
            order = self.orders.get()  # blocks until there is an order
            if order is None:
                return
            if not order.start():
                continue  # cancelled while waiting in the queue
            who = order.conn.endpoint
            log.info("[%s] order %d preparing (%s, %.0f s)", who, order.number, format_items(order.items), order.seconds)
            if order.cancelled.wait(order.seconds):  # the preparation; returns early on cancel
                log.info("[%s] order %d: preparation stopped, client gone", who, order.number)
                continue
            if not order.finish():
                continue
            with order.conn.orders_lock:
                order.conn.orders.discard(order)
            log.info("[%s] order %d ready", who, order.number)
            order.conn.send(f"READY order {order.number}: {format_items(order.items)}")

    # ---- commands

    def handle(self, conn: Connection, line: str) -> bool:
        """Answer one message. False when the connection should end."""
        parts = line.split()
        if not parts:
            return True
        cmd, args = parts[0].upper(), parts[1:]
        if cmd == "MENU" and not args:
            stock = self.stock.snapshot()
            conn.send("MENU " + "; ".join(f"{p} ({PRODUCTS[p]} s): {stock[p]} in stock" for p in PRODUCTS))
        elif cmd == "ORDER":
            self.order(conn, args)
        elif cmd == "DELIVER":
            self.deliver(conn, args)
        elif cmd == "PROVIDER" and not args:
            self.become_provider(conn)
        elif cmd == "HELP" and not args:
            conn.send(HELP)
        elif cmd in ("QUIT", "EXIT", "BYE") and not args:
            conn.send("BYE")
            return False
        elif cmd in ("MENU", "PROVIDER", "HELP", "QUIT", "EXIT", "BYE"):
            raise ProtocolError(f"{cmd} takes no parameters")
        else:
            raise ProtocolError(f"unknown command '{parts[0][:20]}'; type HELP")
        return True

    def order(self, conn: Connection, args: list[str]) -> None:
        if conn.is_provider:
            raise ProtocolError("the provider delivers, it does not order")
        items = parse_items(args)
        taken, missing, low = self.stock.take(items)
        if not taken:
            text = "; ".join(f"{p}: asked {items[p]}, only {left} left" for p, left in missing.items())
            log.info("[%s] order refused (%s): %s", conn.endpoint, format_items(items), text)
            conn.send(f"REFUSED not enough in stock. {text}")
            return
        with self._id_lock:
            number = next(self._next_id)
        order = Order(number, conn, items, preparation_time(items, self.prep_times))
        with conn.orders_lock:
            conn.orders.add(order)
        # Answer at once; READY comes later from the worker.
        conn.send(f"ACCEPTED order {number}, ready in {order.seconds:g} s")
        self.orders.put(order)
        log.info("[%s] order %d accepted: %s, %.0f s; orders in the queue: %d", conn.endpoint, number,
                 format_items(items), order.seconds, self.orders.qsize())
        for product, left in low.items():
            self.alert(product, left)

    def deliver(self, conn: Connection, args: list[str]) -> None:
        if not conn.is_provider:
            log.info("[%s] delivery refused: not the provider", conn.endpoint)
            raise ProtocolError("only the provider can deliver")
        items = parse_items(args)
        stock = self.stock.add(items)
        with self._provider_lock:
            self.pending_alerts -= {p for p in items if stock[p] >= LOW_STOCK}
        log.info("[%s] delivery: %s -> stock %s", conn.endpoint, format_items(items), format_items(stock) or "empty")
        conn.send(f"DELIVERED {format_items(items)}. Stock now: " + ", ".join(f"{p} {stock[p]}" for p in PRODUCTS))

    def become_provider(self, conn: Connection) -> None:
        with conn.orders_lock:
            has_orders = bool(conn.orders)
        if conn.is_provider:
            raise ProtocolError("you are already the provider")
        if has_orders:
            raise ProtocolError("a client with orders can't become the provider")
        with self._provider_lock:
            if self.provider is not None:
                log.info("[%s] refused as provider: %s is the provider", conn.endpoint, self.provider.endpoint)
                raise ProtocolError("another provider is connected")
            self.provider = conn
            conn.is_provider = True
            pending, self.pending_alerts = self.pending_alerts, set()
        log.info("[%s] is the provider", conn.endpoint)
        conn.send("PROVIDER ok, you are the provider. Send DELIVER <product> <qty> ...")
        stock = self.stock.snapshot()
        for p in PRODUCTS:
            if p in pending and stock[p] < LOW_STOCK:
                self.alert(p, stock[p])

    def alert(self, product: str, left: int) -> None:
        """Sent at once by the thread whose order made the product fall below
        LOW_STOCK; kept for later if no provider is connected."""
        with self._provider_lock:
            provider = self.provider
            if provider is None:
                self.pending_alerts.add(product)
        if provider is None:
            log.info("low stock: %s %d, provider not connected, alert kept", product, left)
        elif provider.send(f"ALERT low stock: {product}, only {left} left"):
            log.info("[%s] alert sent: %s %d left", provider.endpoint, product, left)

    # ---- one connection

    def serve(self, sock: socket.socket, addr) -> None:
        conn = Connection(sock, addr)
        configure_socket(sock)
        log.info("[%s] connected", conn.endpoint)
        reader = LineReader(sock)
        reason = "closed the connection"
        try:
            conn.send("WELCOME to the coffee shop. " + HELP)
            while True:
                try:
                    raw = reader.read_line()
                except LineTooLong:
                    log.warning("[%s] error: message too long", conn.endpoint)
                    conn.send("ERROR message too long")
                    continue
                if raw is None:
                    break
                try:
                    line = raw.decode("utf-8")
                    if not line.isprintable():
                        raise UnicodeError
                except UnicodeError:
                    log.warning("[%s] error: not text: %r", conn.endpoint, raw[:40])
                    conn.send("ERROR the message is not readable text")
                    continue
                try:
                    if not self.handle(conn, line):
                        reason = "quit"
                        break
                except ProtocolError as e:
                    log.warning("[%s] error: %s (in %r)", conn.endpoint, e, line[:60])
                    conn.send(f"ERROR {e}")
        except OSError as e:  # reset by peer, keepalive timeout, ...
            reason = f"connection lost ({e.strerror or e})"
        except Exception:  # a bug must end this connection only, never the server
            log.exception("[%s] error", conn.endpoint)
            reason = "internal error"
        finally:
            self.disconnect(conn, reason)

    def disconnect(self, conn: Connection, reason: str) -> None:
        with conn.orders_lock:
            orders, conn.orders = conn.orders, set()
        for order in sorted(orders, key=lambda o: o.number):
            was = order.cancel()
            if was is not None:
                self.stock.add(order.items)  # back to the stock; the preparation is lost
                log.info("[%s] order %d cancelled (%s), %s back in stock", conn.endpoint, order.number, was,
                         format_items(order.items))
        with self._provider_lock:
            if self.provider is conn:
                self.provider = None
        log.info("[%s] %s%s", conn.endpoint, "provider " if conn.is_provider else "", f"disconnected: {reason}")
        try:
            conn.sock.close()
        except OSError:
            pass


# ---------------------------------------------------------------- main


class Server:
    def __init__(self, host: str, port: int, shop: Shop):
        self.shop = shop
        self.listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.listener.bind((host, port))
        self.listener.listen(64)
        self.port = self.listener.getsockname()[1]

    def serve_forever(self) -> None:
        self.shop.start()
        while True:
            try:
                sock, addr = self.listener.accept()
            except OSError:
                return  # listener closed: shutting down
            threading.Thread(target=self.shop.serve, args=(sock, addr), name=f"conn-{addr[0]}:{addr[1]}",
                             daemon=True).start()

    def close(self) -> None:
        self.listener.close()
        self.shop.stop()


def main() -> None:
    ap = argparse.ArgumentParser(description="Coffee shop server")
    ap.add_argument("port", type=int, help="TCP port to listen on")
    ap.add_argument("--host", default="0.0.0.0", help="address to listen on (default: all, so other computers can connect)")
    ap.add_argument("--workers", type=int, default=os.cpu_count() or 1, help="default: one per logical CPU")
    ap.add_argument("--state", type=Path, default=Path("stock.json"), help="file that keeps the stock across restarts")
    ap.add_argument("--fresh", action="store_true", help="ignore the saved stock, start with a random one")
    args = ap.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(threadName)-22s %(message)s", datefmt="%H:%M:%S")
    saved = None if args.fresh else Stock.load(args.state)
    stock = Stock(saved or {p: random.randint(10, 50) for p in PRODUCTS}, args.state)
    shop = Shop(stock, max(1, args.workers))
    try:
        server = Server(args.host, args.port, shop)
    except OSError as e:
        sys.exit(f"cannot listen on {args.host}:{args.port}: {e.strerror or e}")
    log.info("listening on %s:%d with %d workers; stock %s (%s)", args.host, server.port, len(shop.workers),
             format_items(stock.snapshot()), "restored" if saved else "random")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        log.info("shutting down")
        server.close()


if __name__ == "__main__":
    main()
