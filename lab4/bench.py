"""The measurements of the report.

    .venv/bin/python bench.py race         # ids with and without the lock
    .venv/bin/python bench.py throughput   # publishes per second, HTTP vs gRPC
    .venv/bin/python bench.py latency      # publish -> subscriber, HTTP vs gRPC
    .venv/bin/python bench.py kill         # kill -9 the broker while it writes
"""

import json
import logging
import os
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from pathlib import Path

import grpc

import broker_pb2
import broker_pb2_grpc
import grpc_broker
import http_broker
from broker_core import Broker, Message, check_text, check_topic, now_iso

logging.disable(logging.INFO)  # no log lines while measuring
HERE = Path(__file__).parent


# ------------------------------------------------------------------ race


class UnsafeBroker(Broker):
    """publish() without the lock: read the size, write the file, append."""

    def publish(self, topic, sender, body):
        check_topic(topic)
        check_text("sender", sender, 64)
        check_text("body", body, 4096)
        messages = self._topics.get(topic, [])
        msg = Message(len(messages) + 1, topic, sender, body, now_iso())
        self._save(topic, messages + [msg])  # takes time: another thread reads the same size
        self._topics[topic] = messages + [msg]
        self._queue.put(msg)
        return msg


def race():
    print("publishers x messages | broker | answered | distinct ids | stored | failed (OSError)")
    for cls in (Broker, UnsafeBroker):
        for publishers in (2, 4, 8):
            folder = tempfile.mkdtemp()
            broker = cls(folder)
            broker.start()
            ids, errors, lock = [], [], threading.Lock()

            def run(name):
                for i in range(50):
                    try:
                        msg = broker.publish("grades", name, f"{name}-{i}")
                    except OSError as e:  # two threads renamed the same .tmp file
                        with lock:
                            errors.append(e)
                        continue
                    with lock:
                        ids.append(msg.id)

            threads = [threading.Thread(target=run, args=(f"p{n}",)) for n in range(publishers)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            broker.stop()
            stored = len(json.loads(Path(folder, "grades.json").read_text())["messages"])
            print(f"{publishers} x 50 | {cls.__name__:12} | {len(ids)} | {len(set(ids))} | {stored} | {len(errors)}")


# ------------------------------------------------------------ throughput


def start_both(folder):
    b1 = Broker(os.path.join(folder, "h"))
    b1.start()
    http_server = http_broker.make_server(b1, None, "127.0.0.1", 0)
    threading.Thread(target=http_server.serve_forever, daemon=True).start()
    b2 = Broker(os.path.join(folder, "g"))
    b2.start()
    grpc_server, gport = grpc_broker.make_server(b2, None, "127.0.0.1:0", workers=64)
    grpc_server.start()
    return http_server, http_server.server_address[1], grpc_server, gport


def http_publish(port, topic, body):
    data = json.dumps({"sender": "bench", "body": body}).encode()
    req = urllib.request.Request(f"http://127.0.0.1:{port}/topics/{topic}/messages", data=data, method="POST")
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.load(r)["id"]


def throughput():
    folder = tempfile.mkdtemp()
    _, hport, _, gport = start_both(folder)
    n = 200
    print("publishers | HTTP msg/s | gRPC msg/s")
    for publishers in (1, 2, 4, 8):
        rates = []
        for proto in ("http", "grpc"):
            topic = f"t{proto}{publishers}"

            def run():
                if proto == "http":
                    for i in range(n):
                        http_publish(hport, topic, f"m{i}")
                else:
                    with grpc.insecure_channel(f"127.0.0.1:{gport}") as ch:
                        stub = broker_pb2_grpc.BrokerStub(ch)
                        for i in range(n):
                            stub.Publish(broker_pb2.PublishRequest(topic=topic, sender="bench", body=f"m{i}"))

            threads = [threading.Thread(target=run) for _ in range(publishers)]
            start = time.perf_counter()
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            rates.append(publishers * n / (time.perf_counter() - start))
        print(f"{publishers} | {rates[0]:.0f} | {rates[1]:.0f}")


# --------------------------------------------------------------- latency


def latency():
    folder = tempfile.mkdtemp()
    _, hport, _, gport = start_both(folder)
    n = 300
    results = {}
    for proto in ("http", "grpc"):
        received = {}
        ready = threading.Event()

        def subscribe():
            if proto == "http":
                s = socket.create_connection(("127.0.0.1", hport))
                s.sendall(b"GET /topics/lat/stream HTTP/1.1\r\nHost: x\r\n\r\n")
                f = s.makefile("rb")
                while f.readline() not in (b"\r\n", b""):
                    pass
                ready.set()
                for line in f:
                    if line.strip():
                        received[json.loads(line)["body"]] = time.perf_counter()
                        if len(received) == n:
                            return
            else:
                ch = grpc.insecure_channel(f"127.0.0.1:{gport}")
                call = broker_pb2_grpc.BrokerStub(ch).Subscribe(broker_pb2.SubscribeRequest(topic="lat"))
                call.initial_metadata()
                ready.set()
                for msg in call:
                    received[msg.body] = time.perf_counter()
                    if len(received) == n:
                        call.cancel()
                        return

        t = threading.Thread(target=subscribe, daemon=True)
        t.start()
        ready.wait()
        time.sleep(0.2)
        sent = {}
        ch = grpc.insecure_channel(f"127.0.0.1:{gport}")
        stub = broker_pb2_grpc.BrokerStub(ch)
        for i in range(n):
            body = f"m{i}"
            sent[body] = time.perf_counter()
            if proto == "http":
                http_publish(hport, "lat", body)
            else:
                stub.Publish(broker_pb2.PublishRequest(topic="lat", sender="b", body=body))
            time.sleep(0.005)
        t.join(timeout=10)
        lat = sorted((received[b] - sent[b]) * 1000 for b in sent if b in received)
        results[proto] = lat
        print(f"{proto}: {len(lat)}/{n} received, median {statistics.median(lat):.2f} ms, "
              f"p95 {lat[int(len(lat) * 0.95)]:.2f} ms, max {lat[-1]:.2f} ms")


# ------------------------------------------------------------------ kill


def kill(rounds=20):
    """Start the real broker, publish as fast as possible from 4 threads, kill
    -9 it at a random moment, start it again: every message that got 202 must
    still be there, the ids must have no hole, and the next id must go on."""
    import random
    folder = tempfile.mkdtemp()
    port = 18765
    acked = {}  # id -> body
    lock = threading.Lock()
    lost = holes = bad_next = 0
    for r in range(rounds):
        proc = subprocess.Popen([sys.executable, str(HERE / "http_broker.py"), str(port), "--host", "127.0.0.1",
                                 "--data", folder, "--log", os.path.join(folder, "log")],
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(100):
            try:
                socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
                break
            except OSError:
                time.sleep(0.05)
        stop = threading.Event()

        def run(name):
            i = 0
            while not stop.is_set():
                body = f"{name}-{r}-{i}"
                try:
                    msg_id = http_publish(port, "grades", body)
                    with lock:
                        acked[msg_id] = body
                except Exception:
                    return
                i += 1

        threads = [threading.Thread(target=run, args=(f"p{n}",)) for n in range(4)]
        for t in threads:
            t.start()
        time.sleep(random.uniform(0.2, 0.6))
        proc.send_signal(signal.SIGKILL)
        proc.wait()
        stop.set()
        for t in threads:
            t.join()
        broker = Broker(folder)  # what a restarted broker reads
        stored = {m.id: m.body for m in broker._topics.get("grades", [])}
        ids = sorted(stored)
        lost += sum(1 for i, b in acked.items() if stored.get(i) != b)
        holes += 0 if ids == list(range(1, len(ids) + 1)) else 1
        bad_next += 0 if len(ids) + 1 == (max(ids) + 1 if ids else 1) else 1
        print(f"round {r + 1:2}: {len(ids):5} messages on disk, {len(acked):5} acknowledged")
    print(f"acknowledged but lost: {lost}; rounds with holes in the ids: {holes}; bad next id: {bad_next}")


if __name__ == "__main__":
    {"race": race, "throughput": throughput, "latency": latency, "kill": kill}[sys.argv[1]]()
