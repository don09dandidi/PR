"""The broker itself: topics, ids, the delivery queue, the subscribers and the
messages on disk. It knows nothing about HTTP or gRPC: the HTTP broker (Part 1,
http_broker.py) and the gRPC broker (Part 2, grpc_broker.py) both use it.

Who does what:
  publish()        called by many request threads at once (the producers):
                   gives the message its id and time, saves the topic to disk,
                   puts the message in the delivery queue
  delivery thread  one thread (the consumer): takes the messages out of the
                   queue, in order, and hands each one to every subscriber of
                   its topic (into the subscriber's own outbox)
  a subscriber     its connection thread takes the messages out of its outbox
                   and writes them to the network, so a slow or dead
                   subscriber never makes the others wait

Shared data and what protects it:
  topics (messages, ids)   Broker._lock
  subscribers of a topic   Broker._lock
  delivery queue           queue.Queue (thread-safe, FIFO)
  outbox of a subscriber   queue.Queue (thread-safe, FIFO)
"""

import json
import logging
import os
import queue
import re
import threading
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

TOPIC_RE = re.compile(r"[A-Za-z0-9_-]{1,64}")  # also a safe file name
MAX_SENDER = 64      # characters
MAX_BODY = 4096      # characters
OUTBOX_LIMIT = 1000  # messages waiting for one subscriber; more = it is too slow

log = logging.getLogger("broker")


class BrokerError(Exception):
    """A request the broker cannot accept. `kind` is translated to an HTTP
    status by the HTTP broker and to a gRPC status code by the gRPC broker."""

    def __init__(self, kind: str, message: str):
        super().__init__(message)
        self.kind = kind  # "invalid" | "unauthenticated" | "forbidden"
        self.message = message


@dataclass(frozen=True)
class Message:
    id: int
    topic: str
    sender: str
    body: str
    time: str  # ISO 8601, UTC, e.g. 2026-11-29T18:41:03.123Z

    def to_dict(self) -> dict:
        return asdict(self)


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def check_topic(topic: str) -> None:
    if not isinstance(topic, str) or not TOPIC_RE.fullmatch(topic):
        raise BrokerError("invalid", "a topic is 1-64 characters: letters, digits, '-' or '_'")


def check_text(name: str, value, limit: int) -> str:
    if not isinstance(value, str) or not value.strip():
        raise BrokerError("invalid", f"'{name}' must be a non-empty string")
    if len(value) > limit:
        raise BrokerError("invalid", f"'{name}' is longer than {limit} characters")
    return value


def log_event(event: str, client: str, topic, msg_id, result: str) -> None:
    """One line for every request and every delivery: time (added by the
    formatter), client, topic, message id, result."""
    log.info("%-11s client=%-21s topic=%-10s id=%-5s %s",
             event, client, topic if topic else "-", msg_id if msg_id else "-", result)


def setup_logging(log_file: str) -> None:
    fmt = logging.Formatter("%(asctime)s.%(msecs)03d %(message)s", "%Y-%m-%d %H:%M:%S")
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    for handler in (logging.StreamHandler(), logging.FileHandler(log_file, encoding="utf-8")):
        handler.setFormatter(fmt)
        root.addHandler(handler)


class Subscription:
    """One subscriber of one topic. The delivery thread puts messages into its
    outbox; the subscriber's connection thread takes them out and sends them."""

    def __init__(self, topic: str, client: str):
        self.topic = topic
        self.client = client
        self.after = 0                 # ids <= after were already given to it
        self.outbox = queue.Queue()
        self.closed = threading.Event()

    def offer(self, msg: Message) -> bool:
        """Called only by the delivery thread. False = the subscriber is too slow."""
        if msg.id <= self.after:
            return True  # it got this one already, from the history at subscribe time
        if self.outbox.qsize() >= OUTBOX_LIMIT:
            return False
        self.outbox.put(msg)
        return True

    def next(self, timeout: float):
        """The next message for this subscriber, or None after `timeout` seconds."""
        try:
            return self.outbox.get(timeout=timeout)
        except queue.Empty:
            return None


class Broker:
    def __init__(self, data_dir: str):
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._topics: dict[str, list[Message]] = self._load()
        self._subs: dict[str, set[Subscription]] = {}
        self._queue: queue.Queue = queue.Queue()
        self._delivery = threading.Thread(target=self._deliver_loop, name="delivery", daemon=True)

    def start(self) -> None:
        self._delivery.start()

    def stop(self) -> None:
        self._queue.put(None)
        self._delivery.join(timeout=2)

    # ------------------------------------------------------------ publish

    def publish(self, topic: str, sender, body) -> Message:
        """Give the message its id and time, save it, queue it. Does not wait
        for the subscribers: the caller answers 202 / PublishReply at once."""
        check_topic(topic)
        sender = check_text("sender", sender, MAX_SENDER)
        body = check_text("body", body, MAX_BODY)
        with self._lock:
            messages = self._topics.get(topic, [])
            msg = Message(len(messages) + 1, topic, sender, body, now_iso())
            # On disk first: if the write fails, nothing changed and the
            # publisher gets an error; if it succeeds, a restart keeps it.
            self._save(topic, messages + [msg])
            self._topics[topic] = messages + [msg]
            # Still under the lock, so the queue holds the messages in id order.
            self._queue.put(msg)
        return msg

    # ----------------------------------------------------------- subscribe

    def subscribe(self, topic: str, client: str, after: int | None = None) -> tuple[Subscription, int]:
        """Register a subscriber. With `after`, it first gets the stored messages
        with a bigger id (a subscriber that reconnects after a broker restart
        loses nothing). Returns the subscription and the last id of the topic."""
        check_topic(topic)
        if after is not None and after < 0:
            raise BrokerError("invalid", "'after' must be 0 or more")
        sub = Subscription(topic, client)
        with self._lock:
            messages = self._topics.get(topic, [])
            last_id = len(messages)
            if after is not None:
                for msg in messages[min(after, last_id):]:
                    sub.outbox.put(msg)
            # Everything up to last_id is either in the outbox or was not asked
            # for; the delivery thread skips it (Subscription.offer).
            sub.after = last_id
            self._subs.setdefault(topic, set()).add(sub)
        return sub, last_id

    def unsubscribe(self, sub: Subscription) -> None:
        with self._lock:
            subs = self._subs.get(sub.topic)
            if subs is not None:
                subs.discard(sub)
                if not subs:
                    del self._subs[sub.topic]
        sub.closed.set()

    def topics(self) -> list[tuple[str, int]]:
        with self._lock:
            return sorted((name, len(messages)) for name, messages in self._topics.items())

    def subscriber_count(self, topic: str) -> int:
        with self._lock:
            return len(self._subs.get(topic, ()))

    # ------------------------------------------------------------ delivery

    def _deliver_loop(self) -> None:
        while True:
            msg = self._queue.get()
            if msg is None:
                return
            with self._lock:
                subs = list(self._subs.get(msg.topic, ()))
            for sub in subs:
                if not sub.offer(msg):
                    log_event("DROP", sub.client, msg.topic, msg.id,
                              f"subscriber too slow ({OUTBOX_LIMIT} messages waiting), forgotten")
                    self.unsubscribe(sub)

    # ---------------------------------------------------------------- disk

    def _file(self, topic: str) -> Path:
        return self.data_dir / f"{topic}.json"

    def _save(self, topic: str, messages: list[Message]) -> None:
        """Write the whole topic to a temporary file, then put it in the place of
        the old one. os.replace is atomic: a broker killed at any moment leaves
        either the old file or the new one, never half of a file."""
        path = self._file(topic)
        tmp = path.with_name(path.name + ".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"topic": topic, "messages": [m.to_dict() for m in messages]},
                      f, ensure_ascii=False)
            f.flush()
            os.fsync(f.fileno())  # the bytes are on the disk, not only in a cache
        os.replace(tmp, path)

    def _load(self) -> dict[str, list[Message]]:
        topics = {}
        for tmp in self.data_dir.glob("*.json.tmp"):
            tmp.unlink()  # a write that was interrupted; the old file is intact
        for path in sorted(self.data_dir.glob("*.json")):
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
                messages = [Message(**m) for m in data["messages"]]
                topics[data["topic"]] = messages
            except (OSError, ValueError, KeyError, TypeError) as e:
                log.error("cannot read %s (%s); the topic is skipped", path, e)
        if topics:
            log.info("loaded %d topics from %s: %s", len(topics), self.data_dir,
                     ", ".join(f"{t} ({len(m)})" for t, m in sorted(topics.items())))
        return topics
