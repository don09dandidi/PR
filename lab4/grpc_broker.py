"""Part 2: the same broker over gRPC. No HTTP API here: only the calls of broker.proto.

    python3 grpc_broker.py 50051                         # Tasks 1 and 2
    python3 grpc_broker.py 50051 --tokens tokens.json    # Task 3

The topics, ids, queue, delivery thread and files on disk are the same code as
in Part 1 (broker_core.py); only the way the programs talk changes.

gRPC runs every call in a thread of a pool. A Subscribe call keeps its thread
for as long as the stream is open, so the pool must be bigger than the number
of subscribers we expect (--workers).
"""

import argparse
import sys
from concurrent import futures

import grpc
from google.protobuf.timestamp_pb2 import Timestamp

import broker_pb2
import broker_pb2_grpc
from auth import Tokens
from broker_core import Broker, BrokerError, Message, check_topic, log_event, setup_logging

CODES = {
    "invalid": grpc.StatusCode.INVALID_ARGUMENT,
    "unauthenticated": grpc.StatusCode.UNAUTHENTICATED,
    "forbidden": grpc.StatusCode.PERMISSION_DENIED,
}
POLL = 1.0  # seconds: how often a stream checks that its subscriber is still there

# keepalive pings find a subscriber whose computer or network disappeared
SERVER_OPTIONS = [
    ("grpc.keepalive_time_ms", 20_000),
    ("grpc.keepalive_timeout_ms", 10_000),
    ("grpc.keepalive_permit_without_calls", 1),
    ("grpc.http2.min_ping_interval_without_data_ms", 10_000),
    # gRPC lets two servers share a port by default (SO_REUSEPORT): a second
    # broker would then write the same files. Off, so the second one fails to start.
    ("grpc.so_reuseport", 0),
]


def timestamp(iso: str) -> Timestamp:
    ts = Timestamp()
    ts.FromJsonString(iso)
    return ts


def to_proto(msg: Message) -> broker_pb2.Message:
    return broker_pb2.Message(id=msg.id, topic=msg.topic, sender=msg.sender,
                              body=msg.body, time=timestamp(msg.time))


def client_of(context) -> str:
    peer = context.peer()  # "ipv4:127.0.0.1:52344" or "ipv6:[::1]:52344"
    return peer.split(":", 1)[1] if ":" in peer else peer


class BrokerService(broker_pb2_grpc.BrokerServicer):
    def __init__(self, broker: Broker, tokens: Tokens | None):
        self.broker = broker
        self.tokens = tokens

    def Publish(self, request, context):
        client = client_of(context)
        try:
            sender = request.sender
            if self.tokens is not None:  # Task 3: the token is in the metadata
                metadata = dict(context.invocation_metadata())
                publisher = self.tokens.identify(metadata.get("authorization"))
                check_topic(request.topic)
                self.tokens.authorize(publisher, request.topic)
                sender = publisher.name
            msg = self.broker.publish(request.topic, sender, request.body)
        except BrokerError as e:
            log_event("PUBLISH", client, request.topic, None, f"{CODES[e.kind].name}: {e.message}")
            context.abort(CODES[e.kind], e.message)
        except Exception as e:  # a bug: the call fails, the broker goes on
            log_event("PUBLISH", client, request.topic, None, f"INTERNAL: {e!r}")
            context.abort(grpc.StatusCode.INTERNAL, "internal error")
        log_event("PUBLISH", client, msg.topic, msg.id, f"OK, sender={msg.sender}")
        return broker_pb2.PublishReply(id=msg.id, time=timestamp(msg.time), sender=msg.sender)

    def Subscribe(self, request, context):
        client = client_of(context)
        after = request.after_id if request.HasField("after_id") else None
        try:
            sub, last_id = self.broker.subscribe(request.topic, client, after)
        except BrokerError as e:
            log_event("SUBSCRIBE", client, request.topic, None, f"{CODES[e.kind].name}: {e.message}")
            context.abort(CODES[e.kind], e.message)
        # when the call ends for any reason (client gone, cancelled), forget the subscriber
        context.add_callback(lambda: self.broker.unsubscribe(sub))
        context.send_initial_metadata((("last-id", str(last_id)),))
        log_event("SUBSCRIBE", client, request.topic, None,
                  f"OK, stream open (last id {last_id}"
                  + (f", history after {after})" if after is not None else ")"))
        try:
            while context.is_active() and not sub.closed.is_set():
                msg = sub.next(timeout=POLL)
                if msg is None:
                    continue
                yield to_proto(msg)  # gRPC sends it; the next loop checks the client is still there
                log_event("DELIVER", client, request.topic, msg.id, "delivered")
        finally:
            self.broker.unsubscribe(sub)
            log_event("UNSUBSCRIBE", client, request.topic, None, "stream closed")

    def ListTopics(self, request, context):
        topics = [broker_pb2.TopicInfo(topic=t, size=n) for t, n in self.broker.topics()]
        log_event("TOPICS", client_of(context), None, None, f"OK, {len(topics)} topics")
        return broker_pb2.ListTopicsReply(topics=topics)


def make_server(broker: Broker, tokens: Tokens | None, address: str, workers: int = 100):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=workers, thread_name_prefix="rpc"),
                         options=SERVER_OPTIONS)
    broker_pb2_grpc.add_BrokerServicer_to_server(BrokerService(broker, tokens), server)
    port = server.add_insecure_port(address)
    return server, port


def main():
    parser = argparse.ArgumentParser(description="Message broker over gRPC (Part 2)")
    parser.add_argument("port", type=int, nargs="?", default=50051)
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--data", default="data-grpc", help="folder with the saved messages")
    parser.add_argument("--tokens", help="JSON file with the publisher tokens (Task 3)")
    parser.add_argument("--workers", type=int, default=100, help="threads = max. calls at once")
    parser.add_argument("--log", default="broker-grpc.log")
    args = parser.parse_args()

    setup_logging(args.log)
    tokens = Tokens.load(args.tokens) if args.tokens else None
    broker = Broker(args.data)
    broker.start()
    try:
        server, port = make_server(broker, tokens, f"{args.host}:{args.port}", args.workers)
    except RuntimeError:
        sys.exit(f"port {args.port} is already in use (another broker running?)")
    server.start()
    print(f"gRPC broker on {args.host}:{port}, data in {args.data}/, "
          + (f"{len(tokens)} tokens from {args.tokens}" if tokens else "no tokens (anyone may publish)"),
          file=sys.stderr)
    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        pass
    finally:
        server.stop(grace=1)
        broker.stop()


if __name__ == "__main__":
    main()
