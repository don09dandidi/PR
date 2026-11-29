"""Part 2: the subscriber over gRPC. Same parameters and output as in Part 1.

    python3 grpc_subscriber.py 127.0.0.1:50051 grades [--from 0]

Subscribe is a server-streaming call: one request, then the messages arrive on
the same call for as long as it is open. After a lost connection it subscribes
again with after_id = the last id it showed.
"""

import argparse
import sys
import time

import grpc

import broker_pb2
import broker_pb2_grpc

CHANNEL_OPTIONS = [  # ping the broker: a dead connection is noticed in ~30 s
    ("grpc.keepalive_time_ms", 20_000),
    ("grpc.keepalive_timeout_ms", 10_000),
]


def main():
    parser = argparse.ArgumentParser(description="Subscriber (gRPC)")
    parser.add_argument("broker", help="address of the broker, e.g. 127.0.0.1:50051")
    parser.add_argument("topic")
    parser.add_argument("--from", dest="after", type=int, default=None,
                        help="also show the stored messages with an id bigger than this (0 = all)")
    args = parser.parse_args()

    last_id = args.after
    with grpc.insecure_channel(args.broker, options=CHANNEL_OPTIONS) as channel:
        stub = broker_pb2_grpc.BrokerStub(channel)
        while True:
            request = broker_pb2.SubscribeRequest(topic=args.topic)
            if last_id is not None:
                request.after_id = last_id
            try:
                stream = stub.Subscribe(request, wait_for_ready=True)
                # initial_metadata() waits for the broker's answer: only now are we subscribed
                metadata = dict(stream.initial_metadata())
                if last_id is None:  # first time: everything after this point
                    last_id = int(metadata.get("last-id", 0))
                print(f"-- subscribed to [{args.topic}] (after #{last_id})", file=sys.stderr)
                for msg in stream:
                    if msg.id <= last_id:
                        continue
                    print(f"[{msg.topic}] {msg.sender}: {msg.body}", flush=True)
                    last_id = msg.id
                print("-- the broker closed the stream", file=sys.stderr)
            except grpc.RpcError as e:
                if e.code() in (grpc.StatusCode.INVALID_ARGUMENT, grpc.StatusCode.PERMISSION_DENIED,
                                grpc.StatusCode.UNAUTHENTICATED):
                    print(f"-- refused: {e.code().name} {e.details()}", file=sys.stderr)
                    sys.exit(1)
                print(f"-- connection lost ({e.code().name})", file=sys.stderr)
            print("-- reconnecting in 2 s", file=sys.stderr)
            time.sleep(2)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
