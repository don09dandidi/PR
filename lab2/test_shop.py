"""End-to-end tests: a real server on a random port, real TCP clients.
Preparation times are shortened (coffee 0.4 s instead of 4 s) to keep it fast.

    python3 -m unittest -v test_shop.py
"""

import json
import socket
import tempfile
import threading
import time
import unittest
from pathlib import Path

from protocol import LineReader, ProtocolError, parse_items, preparation_time
from server import Server, Shop, Stock

FAST = {"coffee": 0.4, "tea": 0.3, "croissant": 0.2}


class Peer:
    """A test client: send lines, read the next line (with a timeout)."""

    def __init__(self, port: int):
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.connect(("127.0.0.1", port))
        self.sock.settimeout(5)
        self.reader = LineReader(self.sock, max_line=64 * 1024)
        assert self.read().startswith("WELCOME")

    def send(self, line: str) -> None:
        self.sock.sendall((line + "\n").encode())

    def read(self) -> str:
        line = self.reader.read_line()
        return "<closed>" if line is None else line.decode()

    def ask(self, line: str) -> str:
        self.send(line)
        return self.read()

    def close(self) -> None:
        self.sock.close()


class ShopTest(unittest.TestCase):
    workers = 2
    stock = {"coffee": 20, "tea": 20, "croissant": 20}

    def setUp(self):
        self.shop = Shop(Stock(dict(self.stock)), self.workers, FAST)
        self.server = Server("127.0.0.1", 0, self.shop)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.peers: list[Peer] = []

    def tearDown(self):
        for p in self.peers:
            p.close()
        self.server.close()

    def peer(self) -> Peer:
        p = Peer(self.server.port)
        self.peers.append(p)
        return p

    def wait_stock(self, product: str, expected: int, timeout: float = 3) -> None:
        end = time.time() + timeout
        while self.shop.stock.snapshot()[product] != expected and time.time() < end:
            time.sleep(0.02)
        self.assertEqual(self.shop.stock.snapshot()[product], expected)


class Task1OneClient(ShopTest):
    def test_menu(self):
        self.assertEqual(self.peer().ask("MENU"),
                         "MENU coffee (4 s): 20 in stock; tea (3 s): 20 in stock; croissant (2 s): 20 in stock")

    def test_order_accepted_at_once_then_ready(self):
        c = self.peer()
        t0 = time.time()
        self.assertEqual(c.ask("ORDER croissant 2 tea 1 coffee 1"), "ACCEPTED order 1, ready in 1.1 s")
        self.assertLess(time.time() - t0, 0.3)  # answered before the preparation
        self.assertEqual(self.shop.stock.snapshot(), {"coffee": 19, "tea": 19, "croissant": 18})
        self.assertEqual(c.read(), "READY order 1: coffee 1, tea 1, croissant 2")
        self.assertGreaterEqual(time.time() - t0, 1.0)

    def test_refused_says_how_many_are_left(self):
        c = self.peer()
        self.assertEqual(c.ask("order croissant 21"),
                         "REFUSED not enough in stock. croissant: asked 21, only 20 left")
        self.assertEqual(self.shop.stock.snapshot()["croissant"], 20)  # nothing taken

    def test_bad_orders(self):
        c = self.peer()
        for line in ("ORDER pizza 1", "ORDER coffee 0", "ORDER coffee -1", "ORDER coffee 1.5",
                     "ORDER coffee two", "ORDER coffee", "ORDER"):
            self.assertTrue(c.ask(line).startswith("ERROR"), line)

    def test_message_in_pieces_and_two_messages_in_one_send(self):
        c = self.peer()
        c.sock.sendall(b"ME")
        time.sleep(0.2)
        c.sock.sendall(b"NU\nMENU\r\n")
        self.assertTrue(c.read().startswith("MENU"))
        self.assertTrue(c.read().startswith("MENU"))


class Task2ManyClients(ShopTest):
    workers = 2
    stock = {"coffee": 20, "tea": 20, "croissant": 1}

    def test_only_one_gets_the_last_croissant(self):
        clients = [self.peer() for _ in range(20)]
        go = threading.Barrier(len(clients))
        answers = []

        def order(c):
            go.wait()
            answers.append(c.ask("ORDER croissant 1"))

        threads = [threading.Thread(target=order, args=(c,)) for c in clients]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(sum(a.startswith("ACCEPTED") for a in answers), 1)
        self.assertEqual(sum(a.startswith("REFUSED") for a in answers), 19)
        self.assertEqual(self.shop.stock.snapshot()["croissant"], 0)

    def test_more_clients_than_workers_fifo_and_menu_while_waiting(self):
        a, b, c = self.peer(), self.peer(), self.peer()
        t0 = time.time()
        a.ask("ORDER coffee 1")  # 0.4 s
        b.ask("ORDER coffee 1")  # 0.4 s
        c.ask("ORDER tea 1")     # waits for a free worker
        self.assertTrue(c.ask("MENU").startswith("MENU"))  # can ask while waiting
        self.assertTrue(c.read().startswith("READY"))
        self.assertGreaterEqual(time.time() - t0, 0.65)  # 0.4 waiting + 0.3 preparing


class Task3Provider(ShopTest):
    stock = {"coffee": 20, "tea": 20, "croissant": 6}

    def test_client_cannot_deliver(self):
        self.assertEqual(self.peer().ask("DELIVER coffee 5"), "ERROR only the provider can deliver")

    def test_delivery_adds_to_stock(self):
        p = self.peer()
        self.assertTrue(p.ask("PROVIDER").startswith("PROVIDER ok"))
        self.assertEqual(p.ask("DELIVER coffee 20 croissant 10"),
                         "DELIVERED coffee 20, croissant 10. Stock now: coffee 40, tea 20, croissant 16")

    def test_only_one_provider(self):
        self.peer().ask("PROVIDER")
        self.assertEqual(self.peer().ask("PROVIDER"), "ERROR another provider is connected")

    def test_alert_at_once_when_below_five(self):
        p = self.peer()
        p.ask("PROVIDER")
        self.peer().ask("ORDER croissant 2")
        self.assertEqual(p.read(), "ALERT low stock: croissant, only 4 left")

    def test_alert_kept_until_provider_connects(self):
        self.peer().ask("ORDER croissant 3")
        p = self.peer()
        self.assertTrue(p.ask("PROVIDER").startswith("PROVIDER ok"))
        self.assertEqual(p.read(), "ALERT low stock: croissant, only 3 left")


class Task3Race(ShopTest):
    stock = {"coffee": 1000, "tea": 20, "croissant": 20}

    def test_orders_and_deliveries_at_once_lose_nothing(self):
        p = self.peer()
        p.ask("PROVIDER")
        clients = [self.peer() for _ in range(10)]

        def orders(c):
            for _ in range(10):
                c.send("ORDER coffee 1")

        def deliveries():
            for _ in range(50):
                p.send("DELIVER coffee 2")

        threads = [threading.Thread(target=orders, args=(c,)) for c in clients] + [threading.Thread(target=deliveries)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        # Each connection is served in order: once MENU is answered, everything
        # sent before it on that connection has been handled.
        for c in clients + [p]:
            c.send("MENU")
            while not c.read().startswith("MENU"):
                pass
        # 100 coffees ordered, 100 delivered: whatever the interleaving, nothing lost.
        self.assertEqual(self.shop.stock.snapshot()["coffee"], 1000 - 100 + 100)


class Task4Failures(ShopTest):
    workers = 1
    stock = {"coffee": 20, "tea": 20, "croissant": 20}

    def test_disconnect_cancels_queued_and_preparing_orders(self):
        a = self.peer()
        a.ask("ORDER coffee 2")  # 0.8 s, being prepared
        a.ask("ORDER tea 3")     # waiting in the queue
        time.sleep(0.1)
        self.assertEqual(self.shop.stock.snapshot(), {"coffee": 18, "tea": 17, "croissant": 20})
        a.close()
        self.wait_stock("coffee", 20)
        self.wait_stock("tea", 20)
        # The only worker stopped at once: another client's order is ready quickly.
        b = self.peer()
        t0 = time.time()
        b.ask("ORDER croissant 1")
        self.assertEqual(b.read(), "READY order 3: croissant 1")
        self.assertLess(time.time() - t0, 0.6)

    def test_bad_input_never_breaks_the_connection(self):
        c = self.peer()
        self.assertEqual(c.ask("DANCE"), "ERROR unknown command 'DANCE'; type HELP")
        self.assertEqual(c.ask("MENU now"), "ERROR MENU takes no parameters")
        c.sock.sendall(b"\xff\xfe\x00\x81garbage\n")
        self.assertEqual(c.read(), "ERROR the message is not readable text")
        c.sock.sendall(b"A" * 5000 + b"\n")
        self.assertEqual(c.read(), "ERROR message too long")
        c.sock.sendall(b"B" * 3000)
        self.assertEqual(c.read(), "ERROR message too long")
        c.sock.sendall(b"B" * 3000 + b"\nMENU\n")
        self.assertTrue(c.read().startswith("MENU"))  # still served

    def test_reset_connection_does_not_disturb_others(self):
        other = self.peer()
        bad = self.peer()
        bad.ask("ORDER coffee 1")
        bad.sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, b"\x01\x00\x00\x00\x00\x00\x00\x00")
        bad.sock.close()  # linger 0: RST instead of FIN, like a killed process on a dead link
        self.wait_stock("coffee", 20)
        self.assertTrue(other.ask("MENU").startswith("MENU"))

    def test_provider_leaves_shop_goes_on(self):
        p = self.peer()
        p.ask("PROVIDER")
        p.close()
        time.sleep(0.1)
        self.assertTrue(self.peer().ask("PROVIDER").startswith("PROVIDER ok"))


class Units(unittest.TestCase):
    def test_parse_and_time(self):
        items = parse_items(["Croissant", "2", "tea", "1", "coffee", "1"])
        self.assertEqual(items, {"croissant": 2, "tea": 1, "coffee": 1})
        self.assertEqual(preparation_time(items), 11)
        self.assertEqual(parse_items(["tea", "1", "tea", "2"]), {"tea": 3})
        with self.assertRaises(ProtocolError):
            parse_items(["tea", "99999"])

    def test_stock_survives_restart(self):
        with tempfile.TemporaryDirectory() as d:
            f = Path(d) / "stock.json"
            s = Stock({"coffee": 3, "tea": 4, "croissant": 5}, f)
            s.take({"tea": 1})
            self.assertEqual(json.loads(f.read_text()), {"coffee": 3, "tea": 3, "croissant": 5})
            self.assertEqual(Stock.load(f), {"coffee": 3, "tea": 3, "croissant": 5})
            f.write_text("garbage")
            self.assertIsNone(Stock.load(f))


if __name__ == "__main__":
    unittest.main()
