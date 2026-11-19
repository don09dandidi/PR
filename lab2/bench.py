"""Measurements for the report: starts the real server (server.py) and many
real TCP clients.

    python3 bench.py workers    # 16 simultaneous orders vs. number of workers
    python3 bench.py race       # 100 clients, 50 croissants, all order at once
    python3 bench.py mixed      # 10 clients x 10 orders + 50 deliveries at once
    python3 bench.py unsafe     # the race again, with a stock WITHOUT the lock
"""

import json
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

from protocol import LineReader

PORT = 5700
HERE = Path(__file__).parent


def start_server(workers: int, stock: dict[str, int]) -> tuple[subprocess.Popen, Path]:
    d = Path(tempfile.mkdtemp())
    state = d / "stock.json"
    state.write_text(json.dumps(stock))
    proc = subprocess.Popen(
        [sys.executable, str(HERE / "server.py"), str(PORT), "--host", "127.0.0.1",
         "--workers", str(workers), "--state", str(state)],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    for _ in range(50):
        try:
            probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            probe.connect(("127.0.0.1", PORT))
            probe.close()
            break
        except OSError:
            time.sleep(0.1)
    return proc, state


class Peer:
    def __init__(self):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.connect(("127.0.0.1", PORT))
        self.reader = LineReader(self.sock, 64 * 1024)
        self.read()  # WELCOME

    def send(self, line: str):
        self.sock.sendall((line + "\n").encode())

    def read(self) -> str:
        line = self.reader.read_line()
        return "" if line is None else line.decode()

    def read_until(self, word: str) -> str:
        while not (line := self.read()).startswith(word):
            if not line:
                return ""
        return line


def run_parallel(fn, peers):
    go = threading.Barrier(len(peers))
    out = [None] * len(peers)

    def body(i, p):
        go.wait()
        out[i] = fn(p)

    ts = [threading.Thread(target=body, args=(i, p)) for i, p in enumerate(peers)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    return out


def bench_workers(orders: int = 16):
    print(f"{orders} clients order 'croissant 1' (2 s each) at the same moment")
    print("workers  total_s  first_ready_s  last_ready_s")
    for w in (1, 2, 4, 8, 16):
        proc, _ = start_server(w, {"coffee": 50, "tea": 50, "croissant": 50})
        try:
            peers = [Peer() for _ in range(orders)]
            t0 = time.perf_counter()

            def order(p):
                p.send("ORDER croissant 1")
                p.read_until("ACCEPTED")
                p.read_until("READY")
                return time.perf_counter() - t0

            done = run_parallel(order, peers)
            print(f"{w:7d}  {max(done):7.2f}  {min(done):13.2f}  {max(done):12.2f}")
        finally:
            proc.terminate()
            proc.wait()


def bench_race(clients: int = 100, croissants: int = 50, rounds: int = 5):
    print(f"{clients} clients order 1 croissant each at the same moment; {croissants} in stock; {rounds} rounds")
    print("round  accepted  refused  stock_after")
    for r in range(1, rounds + 1):
        proc, state = start_server(8, {"coffee": 50, "tea": 50, "croissant": croissants})
        try:
            peers = [Peer() for _ in range(clients)]
            answers = run_parallel(lambda p: (p.send("ORDER croissant 1"), p.read())[1], peers)
            acc = sum(a.startswith("ACCEPTED") for a in answers)
            ref = sum(a.startswith("REFUSED") for a in answers)
            m = peers[0]
            m.send("MENU")
            menu = m.read_until("MENU")
            left = menu.split("croissant (2 s): ")[1].split(" ")[0]
            print(f"{r:5d}  {acc:8d}  {ref:7d}  {left:>11}")
        finally:
            proc.terminate()
            proc.wait()


def bench_mixed():
    print("10 clients x 10 'ORDER coffee 1' + provider 50 x 'DELIVER coffee 2', all at once; start: coffee 1000")
    proc, state = start_server(8, {"coffee": 1000, "tea": 50, "croissant": 50})
    try:
        prov = Peer()
        prov.send("PROVIDER")
        prov.read_until("PROVIDER")
        peers = [Peer() for _ in range(10)]

        def client(p):
            for _ in range(10):
                p.send("ORDER coffee 1")

        def provider(p):
            for _ in range(50):
                p.send("DELIVER coffee 2")

        go = threading.Barrier(11)
        ts = [threading.Thread(target=lambda p=p: (go.wait(), client(p))) for p in peers]
        ts.append(threading.Thread(target=lambda: (go.wait(), provider(prov))))
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        for p in peers + [prov]:
            p.send("MENU")
            menu = p.read_until("MENU")
        print("expected 1000 - 100 + 100 = 1000; server says:", menu.split(";")[0])
    finally:
        proc.terminate()
        proc.wait()


def bench_unsafe(clients: int = 100, croissants: int = 50, rounds: int = 5):
    """What Stock._lock prevents: the same race with check and take as two
    separate steps and no lock (in-process server; server.py is not changed)."""
    from server import Server, Shop, Stock

    class UnsafeStock(Stock):
        def take(self, items):
            missing = {p: self._qty[p] for p, n in items.items() if self._qty[p] < n}  # 1. check
            if missing:
                return False, missing, {}
            time.sleep(0.001)  # another thread runs here (a context switch)
            for p, n in items.items():
                self._qty[p] -= n  # 2. take: read-modify-write, may overwrite another thread's update
            return True, {}, {}

    global PORT
    print(f"WITHOUT the lock: {clients} clients, {croissants} croissants, {rounds} rounds")
    print("round  accepted  refused  stock_after")
    for r in range(1, rounds + 1):
        shop = Shop(UnsafeStock({"coffee": 50, "tea": 50, "croissant": croissants}), 8)
        server = Server("127.0.0.1", 0, shop)
        PORT = server.port
        threading.Thread(target=server.serve_forever, daemon=True).start()
        peers = [Peer() for _ in range(clients)]
        answers = run_parallel(lambda p: (p.send("ORDER croissant 1"), p.read())[1], peers)
        acc = sum(a.startswith("ACCEPTED") for a in answers)
        print(f"{r:5d}  {acc:8d}  {clients - acc:7d}  {shop.stock.snapshot()['croissant']:11d}")
        for p in peers:
            p.sock.close()
        server.close()


if __name__ == "__main__":
    {"workers": bench_workers, "race": bench_race, "mixed": bench_mixed, "unsafe": bench_unsafe}[sys.argv[1]]()
