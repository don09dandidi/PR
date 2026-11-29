"""End-to-end tests: real brokers on random ports, real HTTP and gRPC clients.

    .venv/bin/python -m unittest -v test_broker.py
"""

import http.client
import json
import os
import socket
import tempfile
import threading
import time
import unittest
from pathlib import Path

import grpc

import broker_pb2
import broker_pb2_grpc
import grpc_broker
import http_broker
from auth import Tokens
from broker_core import Broker

TOKENS = {"tokens": [
    {"token": "tok-teacher", "publisher": "teacher", "topics": ["grades", "news"]},
    {"token": "tok-ana", "publisher": "Ana", "topics": ["news"]},
]}


def tokens_file(folder: str) -> Tokens:
    path = Path(folder) / "tokens" / "tokens.json"
    path.parent.mkdir()
    path.write_text(json.dumps(TOKENS))
    return Tokens.load(str(path))


# ====================================================================== HTTP


class HttpBroker:
    """A broker in this process, on a free port."""

    def __init__(self, data_dir, tokens=None):
        self.broker = Broker(data_dir)
        self.broker.start()
        self.server = http_broker.make_server(self.broker, tokens, "127.0.0.1", 0)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def stop(self):
        self.server.shutdown()
        self.server.server_close()
        self.broker.stop()


def request(port, method, path, body=None, headers=None, raw=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    data = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
    conn.request(method, path, body=data, headers=headers or {})
    response = conn.getresponse()
    payload = response.read()
    conn.close()
    return response.status, (json.loads(payload) if payload else None), response


class HttpStream:
    """A subscriber: reads the open answer line by line in a thread."""

    def __init__(self, port, topic, after=None):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=5)
        path = f"/topics/{topic}/stream" + (f"?after={after}" if after is not None else "")
        self.sock.sendall(f"GET {path} HTTP/1.1\r\nHost: x\r\n\r\n".encode())
        self.file = self.sock.makefile("rb")
        self.status = int(self.file.readline().split()[1])
        while self.file.readline() not in (b"\r\n", b""):
            pass  # headers
        self.messages = []
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        try:
            for line in self.file:
                if line.strip():
                    self.messages.append(json.loads(line))
        except OSError:
            pass

    def wait(self, count, timeout=5):
        end = time.time() + timeout
        while len(self.messages) < count and time.time() < end:
            time.sleep(0.02)
        return self.messages

    def close(self):
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        self.sock.close()


def wait_for(condition, timeout=5):
    end = time.time() + timeout
    while not condition() and time.time() < end:
        time.sleep(0.02)
    return condition()


class HttpTask1(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.b = HttpBroker(self.dir)

    def tearDown(self):
        self.b.stop()

    def publish(self, topic, body, sender="ana"):
        return request(self.b.port, "POST", f"/topics/{topic}/messages", {"sender": sender, "body": body})

    def test_publish_answers_202_with_id_and_time(self):
        status, msg, _ = self.publish("grades", "Lab 3 grades are online", "teacher")
        self.assertEqual(status, 202)
        self.assertEqual(msg["id"], 1)
        self.assertEqual(msg["topic"], "grades")
        self.assertEqual(msg["sender"], "teacher")
        self.assertTrue(msg["time"].endswith("Z"))
        self.assertEqual(self.publish("grades", "two")[1]["id"], 2)
        self.assertEqual(self.publish("news", "first news")[1]["id"], 1)  # ids per topic

    def test_every_subscriber_of_the_topic_gets_every_message_in_order(self):
        s1, s2 = HttpStream(self.b.port, "grades"), HttpStream(self.b.port, "grades")
        other = HttpStream(self.b.port, "news")
        self.assertEqual(s1.status, 200)
        wait_for(lambda: self.b.broker.subscriber_count("grades") == 2)
        for i in range(1, 21):
            self.publish("grades", f"m{i}")
        for s in (s1, s2):
            self.assertEqual([m["id"] for m in s.wait(20)], list(range(1, 21)))
            self.assertEqual(s.messages[0]["body"], "m1")
        time.sleep(0.2)
        self.assertEqual(other.messages, [])
        for s in (s1, s2, other):
            s.close()

    def test_two_publishers_at_once_never_lose_a_message_or_share_an_id(self):
        sub = HttpStream(self.b.port, "grades")
        wait_for(lambda: self.b.broker.subscriber_count("grades") == 1)
        ids = []

        def publisher(name):
            for i in range(100):
                status, msg, _ = self.publish("grades", f"{name}-{i}", name)
                self.assertEqual(status, 202)
                ids.append(msg["id"])

        threads = [threading.Thread(target=publisher, args=(n,)) for n in ("p1", "p2")]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(sorted(ids), list(range(1, 201)))
        self.assertEqual([m["id"] for m in sub.wait(200)], list(range(1, 201)))
        # each publisher's own messages stay in the order it sent them
        for name in ("p1", "p2"):
            mine = [m["body"] for m in sub.messages if m["sender"] == name]
            self.assertEqual(mine, [f"{name}-{i}" for i in range(100)])
        sub.close()

    def test_a_subscriber_that_is_gone_does_not_stop_the_others(self):
        gone, alive = HttpStream(self.b.port, "grades"), HttpStream(self.b.port, "grades")
        wait_for(lambda: self.b.broker.subscriber_count("grades") == 2)
        gone.close()
        for i in range(5):
            self.publish("grades", f"m{i}")
        self.assertEqual(len(alive.wait(5)), 5)
        self.assertTrue(wait_for(lambda: self.b.broker.subscriber_count("grades") == 1))
        alive.close()

    def test_list_topics_with_sizes(self):
        for _ in range(3):
            self.publish("grades", "x")
        self.publish("news", "y")
        status, body, _ = request(self.b.port, "GET", "/topics")
        self.assertEqual(status, 200)
        self.assertEqual(body["topics"], [{"topic": "grades", "size": 3}, {"topic": "news", "size": 1}])

    def test_bad_requests_get_an_error_and_the_broker_goes_on(self):
        port = self.b.port
        cases = [
            (request(port, "POST", "/topics/grades/messages", raw=b"{not json"), 400),
            (request(port, "POST", "/topics/grades/messages", raw=b"[1,2]"), 400),
            (request(port, "POST", "/topics/grades/messages", {"sender": "a"}), 400),
            (request(port, "POST", "/topics/grades/messages", {"sender": "a", "body": 5}), 400),
            (request(port, "POST", "/topics/grades/messages", {"sender": "a", "body": "x" * 5000}), 400),
            (request(port, "POST", "/topics/bad%20topic/messages", {"sender": "a", "body": "x"}), 400),
            (request(port, "POST", "/topics/grades/messages", raw=b"x" * 70000), 413),
            (request(port, "GET", "/topics/grades/stream?after=abc"), 400),
            (request(port, "GET", "/nothing"), 404),
            (request(port, "GET", "/topics/grades/messages"), 405),
            (request(port, "DELETE", "/topics"), 405),
        ]
        for (status, body, _), expected in cases:
            self.assertEqual(status, expected, body)
            self.assertIn("error", body)
        # garbage that is not HTTP at all
        with socket.create_connection(("127.0.0.1", port)) as s:
            s.sendall(b"\x00\xff garbage\r\n\r\n")
            self.assertTrue(s.recv(100).startswith(b"HTTP/1.1 400"))
        self.assertEqual(self.publish("grades", "still alive")[0], 202)
        self.assertEqual(self.b.broker.topics(), [("grades", 1)])

    def test_unicode_survives(self):
        sub = HttpStream(self.b.port, "news")
        wait_for(lambda: self.b.broker.subscriber_count("news") == 1)
        self.publish("news", "Chișinău — notele sunt online ✓", "Ană")
        self.assertEqual(sub.wait(1)[0]["body"], "Chișinău — notele sunt online ✓")
        sub.close()


class HttpTask2Restarts(unittest.TestCase):
    def test_nothing_is_lost_and_the_ids_go_on(self):
        folder = tempfile.mkdtemp()
        b = HttpBroker(folder)
        for i in range(3):
            request(b.port, "POST", "/topics/grades/messages", {"sender": "t", "body": f"m{i}"})
        b.stop()

        b = HttpBroker(folder)  # restart
        self.assertEqual(request(b.port, "GET", "/topics")[1]["topics"], [{"topic": "grades", "size": 3}])
        status, msg, _ = request(b.port, "POST", "/topics/grades/messages", {"sender": "t", "body": "m3"})
        self.assertEqual(msg["id"], 4)
        sub = HttpStream(b.port, "grades", after=1)  # a subscriber that saw #1 comes back
        self.assertEqual([m["id"] for m in sub.wait(3)], [2, 3, 4])
        sub.close()
        b.stop()

    def test_a_write_cut_in_the_middle_leaves_the_old_file(self):
        folder = tempfile.mkdtemp()
        b = HttpBroker(folder)
        request(b.port, "POST", "/topics/grades/messages", {"sender": "t", "body": "kept"})
        b.stop()
        # what a broker killed in the middle of the next write leaves behind:
        Path(folder, "grades.json.tmp").write_text('{"topic": "grades", "messages": [{"id": 1, "to')
        b = HttpBroker(folder)
        self.assertEqual(b.broker.topics(), [("grades", 1)])
        self.assertFalse(Path(folder, "grades.json.tmp").exists())
        b.stop()

    def test_the_file_is_replaced_not_rewritten_in_place(self):
        folder = tempfile.mkdtemp()
        b = HttpBroker(folder)
        request(b.port, "POST", "/topics/grades/messages", {"sender": "t", "body": "1"})
        inode = os.stat(Path(folder, "grades.json")).st_ino
        request(b.port, "POST", "/topics/grades/messages", {"sender": "t", "body": "2"})
        self.assertNotEqual(os.stat(Path(folder, "grades.json")).st_ino, inode)
        self.assertEqual(list(Path(folder).glob("*.tmp")), [])
        b.stop()


class HttpTask3Strangers(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.b = HttpBroker(self.dir, tokens_file(self.dir))

    def tearDown(self):
        self.b.stop()

    def publish(self, topic, headers):
        return request(self.b.port, "POST", f"/topics/{topic}/messages",
                       {"sender": "someone", "body": "hi"}, headers)

    def test_no_token_or_unknown_token_is_401_with_www_authenticate(self):
        for headers in ({}, {"Authorization": "Bearer nope"}, {"Authorization": "Basic dG9rLWFuYQ=="},
                        {"Authorization": "Bearer"}):
            status, body, response = self.publish("news", headers)
            self.assertEqual(status, 401, headers)
            self.assertTrue(response.getheader("WWW-Authenticate").startswith("Bearer"))

    def test_good_token_wrong_topic_is_403(self):
        status, body, _ = self.publish("grades", {"Authorization": "Bearer tok-ana"})
        self.assertEqual(status, 403)

    def test_good_token_publishes_as_its_owner(self):
        status, msg, _ = self.publish("news", {"Authorization": "Bearer tok-ana"})
        self.assertEqual(status, 202)
        self.assertEqual(msg["sender"], "Ana")
        self.assertEqual(self.publish("grades", {"Authorization": "bearer tok-teacher"})[0], 202)

    def test_subscribing_and_listing_need_no_token(self):
        self.assertEqual(request(self.b.port, "GET", "/topics")[0], 200)
        sub = HttpStream(self.b.port, "news")
        self.assertEqual(sub.status, 200)
        sub.close()


# ====================================================================== gRPC


class GrpcBroker:
    def __init__(self, data_dir, tokens=None):
        self.broker = Broker(data_dir)
        self.broker.start()
        self.server, port = grpc_broker.make_server(self.broker, tokens, "127.0.0.1:0", workers=20)
        self.server.start()
        self.channel = grpc.insecure_channel(f"127.0.0.1:{port}")
        self.stub = broker_pb2_grpc.BrokerStub(self.channel)

    def publish(self, topic, body, sender="ana", token=None):
        metadata = [("authorization", f"Bearer {token}")] if token else []
        return self.stub.Publish(broker_pb2.PublishRequest(topic=topic, sender=sender, body=body),
                                 metadata=metadata, timeout=5)

    def stream(self, topic, after=None):
        request = broker_pb2.SubscribeRequest(topic=topic)
        if after is not None:
            request.after_id = after
        call = self.stub.Subscribe(request)
        received = []

        def read():
            try:
                for msg in call:
                    received.append(msg)
            except grpc.RpcError:
                pass

        threading.Thread(target=read, daemon=True).start()
        wait_for(lambda: self.broker.subscriber_count(topic) > 0)
        return call, received

    def stop(self):
        self.channel.close()
        self.server.stop(grace=None)
        self.broker.stop()


class GrpcTasks(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.b = GrpcBroker(self.dir)

    def tearDown(self):
        self.b.stop()

    def test_publish_and_deliver_over_a_stream(self):
        call1, got1 = self.b.stream("grades")
        call2, got2 = self.b.stream("grades")
        wait_for(lambda: self.b.broker.subscriber_count("grades") == 2)
        reply = self.b.publish("grades", "Lab 3 grades are online", "teacher")
        self.assertEqual(reply.id, 1)
        self.assertGreater(reply.time.seconds, 0)
        for i in range(2, 11):
            self.b.publish("grades", f"m{i}")
        for got in (got1, got2):
            wait_for(lambda: len(got) == 10)
            self.assertEqual([m.id for m in got], list(range(1, 11)))
            self.assertEqual(got[0].sender, "teacher")
        call1.cancel()
        call2.cancel()

    def test_concurrent_publishers_get_unique_ids(self):
        ids = []
        threads = [threading.Thread(target=lambda n=n: ids.extend(
            self.b.publish("grades", f"{n}-{i}").id for i in range(100))) for n in range(2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(sorted(ids), list(range(1, 201)))

    def test_a_cancelled_subscriber_does_not_stop_the_others(self):
        gone, _ = self.b.stream("news")
        alive, got = self.b.stream("news")
        wait_for(lambda: self.b.broker.subscriber_count("news") == 2)
        gone.cancel()
        self.assertTrue(wait_for(lambda: self.b.broker.subscriber_count("news") == 1))
        self.b.publish("news", "x")
        self.assertTrue(wait_for(lambda: len(got) == 1))
        alive.cancel()

    def test_list_topics_and_invalid_argument(self):
        self.b.publish("grades", "a")
        self.b.publish("grades", "b")
        topics = self.b.stub.ListTopics(broker_pb2.ListTopicsRequest(), timeout=5).topics
        self.assertEqual([(t.topic, t.size) for t in topics], [("grades", 2)])
        for topic, body in (("bad topic", "x"), ("grades", ""), ("", "x")):
            with self.assertRaises(grpc.RpcError) as e:
                self.b.publish(topic, body)
            self.assertEqual(e.exception.code(), grpc.StatusCode.INVALID_ARGUMENT)
        self.assertEqual(self.b.publish("grades", "c").id, 3)

    def test_restart_keeps_messages_and_ids(self):
        for i in range(3):
            self.b.publish("grades", f"m{i}")
        self.b.stop()
        self.b = GrpcBroker(self.dir)
        self.assertEqual(self.b.publish("grades", "after restart").id, 4)
        call, got = self.b.stream("grades", after=2)
        wait_for(lambda: len(got) == 2)
        self.assertEqual([m.id for m in got], [3, 4])
        call.cancel()


class GrpcStrangers(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.b = GrpcBroker(self.dir, tokens_file(self.dir))

    def tearDown(self):
        self.b.stop()

    def code(self, topic, token):
        try:
            self.b.publish(topic, "hi", token=token)
            return grpc.StatusCode.OK
        except grpc.RpcError as e:
            return e.code()

    def test_tokens(self):
        self.assertEqual(self.code("news", None), grpc.StatusCode.UNAUTHENTICATED)
        self.assertEqual(self.code("news", "nope"), grpc.StatusCode.UNAUTHENTICATED)
        self.assertEqual(self.code("grades", "tok-ana"), grpc.StatusCode.PERMISSION_DENIED)
        self.assertEqual(self.code("news", "tok-ana"), grpc.StatusCode.OK)
        reply = self.b.publish("grades", "x", sender="fake", token="tok-teacher")
        self.assertEqual(reply.sender, "teacher")


if __name__ == "__main__":
    unittest.main()
