"""Part 2: the publisher over gRPC. Same parameters as in Part 1.

    python3 grpc_publisher.py 127.0.0.1:50051 grades teacher [--token t-teacher-...]
"""

import argparse
import os
import sys

import grpc

import broker_pb2
import broker_pb2_grpc

RETRIES = 5


def main():
    parser = argparse.ArgumentParser(description="Publisher (gRPC)")
    parser.add_argument("broker", help="address of the broker, e.g. 127.0.0.1:50051")
    parser.add_argument("topic")
    parser.add_argument("name", help="the name of the user")
    parser.add_argument("--token", default=os.environ.get("BROKER_TOKEN"))
    args = parser.parse_args()

    metadata = [("authorization", f"Bearer {args.token}")] if args.token else []
    with grpc.insecure_channel(args.broker) as channel:
        stub = broker_pb2_grpc.BrokerStub(channel)
        if sys.stdin.isatty():
            print(f"Publishing to [{args.topic}] as {args.name}. Type a message and Enter; Ctrl+D to stop.")
        for line in sys.stdin:
            body = line.rstrip("\n")
            if not body.strip():
                continue
            request = broker_pb2.PublishRequest(topic=args.topic, sender=args.name, body=body)
            try:
                # wait_for_ready: while the broker restarts, the call waits
                # for it (up to the timeout) instead of failing at once
                reply = stub.Publish(request, metadata=metadata, timeout=RETRIES * 2, wait_for_ready=True)
                print(f"  sent #{reply.id} at {reply.time.ToJsonString()}")
            except grpc.RpcError as e:
                print(f"  refused: {e.code().name} {e.details()}", file=sys.stderr)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
