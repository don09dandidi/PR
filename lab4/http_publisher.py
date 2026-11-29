"""Part 1: the publisher. Publishes every line that the user types.

    python3 http_publisher.py http://127.0.0.1:8080 grades teacher
    python3 http_publisher.py http://127.0.0.1:8080 grades teacher --token t-teacher-...

The token can also come from the environment: BROKER_TOKEN=... (Task 3).
"""

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from urllib.parse import quote

RETRIES = 5  # the broker may be restarting (Task 2)


def publish(broker: str, topic: str, sender: str, body: str, token: str | None) -> tuple[int, dict]:
    url = f"{broker.rstrip('/')}/topics/{quote(topic, safe='')}/messages"
    data = json.dumps({"sender": sender, "body": body}).encode("utf-8")
    request = urllib.request.Request(url, data=data, method="POST",
                                     headers={"Content-Type": "application/json"})
    if token:
        request.add_header("Authorization", f"Bearer {token}")
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as e:  # 4xx / 5xx: the broker answered
        try:
            return e.code, json.load(e)
        except ValueError:
            return e.code, {"error": e.reason}


def main():
    parser = argparse.ArgumentParser(description="Publisher (HTTP)")
    parser.add_argument("broker", help="address of the broker, e.g. http://127.0.0.1:8080")
    parser.add_argument("topic")
    parser.add_argument("name", help="the name of the user")
    parser.add_argument("--token", default=os.environ.get("BROKER_TOKEN"))
    args = parser.parse_args()

    interactive = sys.stdin.isatty()
    if interactive:
        print(f"Publishing to [{args.topic}] as {args.name}. Type a message and Enter; Ctrl+D to stop.")
    for line in sys.stdin:
        body = line.rstrip("\n")
        if not body.strip():
            continue
        for attempt in range(1, RETRIES + 1):
            try:
                status, answer = publish(args.broker, args.topic, args.name, body, args.token)
                break
            except OSError as e:  # connection refused, timeout...
                print(f"  broker unreachable ({e}), retry {attempt}/{RETRIES}", file=sys.stderr)
                time.sleep(1)
        else:
            print("  not sent: the broker does not answer", file=sys.stderr)
            continue
        if status == 202:
            print(f"  sent #{answer['id']} at {answer['time']}")
        else:
            print(f"  refused: {status} {answer.get('error', '')}", file=sys.stderr)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
