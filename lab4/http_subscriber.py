"""Part 1: the subscriber. Shows each message of a topic as it arrives, in order.

    python3 http_subscriber.py http://127.0.0.1:8080 grades
    python3 http_subscriber.py http://127.0.0.1:8080 grades --from 0   # the history too

If the connection is lost (the broker restarts), it connects again and asks for
the messages after the last one it showed: nothing lost, nothing shown twice.
"""

import argparse
import json
import sys
import time
import urllib.error
import urllib.request
from urllib.parse import quote

TIMEOUT = 45  # the broker sends an empty line every 15 s; 45 s of silence = connection dead


def show(msg: dict) -> None:
    print(f"[{msg['topic']}] {msg['sender']}: {msg['body']}", flush=True)


def main():
    parser = argparse.ArgumentParser(description="Subscriber (HTTP)")
    parser.add_argument("broker", help="address of the broker, e.g. http://127.0.0.1:8080")
    parser.add_argument("topic")
    parser.add_argument("--from", dest="after", type=int, default=None,
                        help="also show the stored messages with an id bigger than this (0 = all)")
    args = parser.parse_args()

    last_id = args.after
    base = f"{args.broker.rstrip('/')}/topics/{quote(args.topic, safe='')}/stream"
    while True:
        url = base if last_id is None else f"{base}?after={last_id}"
        try:
            with urllib.request.urlopen(url, timeout=TIMEOUT) as response:
                if last_id is None:  # first connection: from now on, nothing is missed
                    last_id = int(response.headers.get("X-Last-Id", 0))
                print(f"-- subscribed to [{args.topic}] (after #{last_id})", file=sys.stderr)
                for raw in response:  # one line = one message; an empty line = heartbeat
                    line = raw.strip()
                    if not line:
                        continue
                    msg = json.loads(line)
                    if msg["id"] <= last_id:
                        continue  # never show a message twice
                    show(msg)
                    last_id = msg["id"]
            print("-- the broker closed the stream", file=sys.stderr)
        except urllib.error.HTTPError as e:
            print(f"-- refused: {e.code} {e.read().decode(errors='replace')}", file=sys.stderr)
            if 400 <= e.code < 500:
                sys.exit(1)
        except (OSError, ValueError) as e:
            print(f"-- connection lost ({e})", file=sys.stderr)
        print("-- reconnecting in 2 s", file=sys.stderr)
        time.sleep(2)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
