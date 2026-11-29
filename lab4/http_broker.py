"""Part 1: the broker over HTTP, on http.server from the standard library.

    python3 http_broker.py 8080                         # Tasks 1 and 2
    python3 http_broker.py 8080 --tokens tokens.json    # Task 3: only known publishers

API (every body is JSON):
    POST /topics/{topic}/messages   {"sender": "...", "body": "..."}  -> 202 + the message
    GET  /topics/{topic}/stream     new messages, one JSON per line, as they arrive -> 200
         ?after=N                   first the stored messages with id > N
    GET  /topics                    the topics and their sizes -> 200

ThreadingHTTPServer handles every connection in its own thread, so many
publishers and subscribers are served at the same time. A subscriber's thread
stays in stream() for as long as the subscriber is connected.
"""

import argparse
import json
import re
import sys
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlsplit

from auth import Tokens
from broker_core import Broker, BrokerError, check_topic, log_event, setup_logging

MAX_REQUEST_BODY = 64 * 1024  # bytes
HEARTBEAT = 15                # seconds without messages -> an empty line to the subscriber

STATUS = {
    "invalid": HTTPStatus.BAD_REQUEST,
    "unauthenticated": HTTPStatus.UNAUTHORIZED,
    "forbidden": HTTPStatus.FORBIDDEN,
}

PUBLISH_PATH = re.compile(r"/topics/([^/]+)/messages")
STREAM_PATH = re.compile(r"/topics/([^/]+)/stream")


class RequestError(Exception):
    """An error answer decided by the HTTP layer (404, 405, 411, 413...)."""

    def __init__(self, status: HTTPStatus, message: str):
        super().__init__(message)
        self.status = status
        self.message = message


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"  # keep-alive: a publisher reuses its connection
    server_version = "MiniBroker/1.0"
    timeout = 60                   # a client silent for 60 s (or not reading) is dropped
    broker: Broker                 # set by make_server()
    tokens: Tokens | None

    # ------------------------------------------------------------ routing

    def do_POST(self):
        self.handle_safely("POST", self.route_post)

    def do_GET(self):
        self.handle_safely("GET", self.route_get)

    def do_PUT(self):
        self.handle_safely("PUT", self.route_other)

    def do_DELETE(self):
        self.handle_safely("DELETE", self.route_other)

    def do_PATCH(self):
        self.handle_safely("PATCH", self.route_other)

    def route_post(self, path, query):
        if m := PUBLISH_PATH.fullmatch(path):
            return self.publish(unquote(m.group(1)))
        if STREAM_PATH.fullmatch(path) or path == "/topics":
            raise RequestError(HTTPStatus.METHOD_NOT_ALLOWED, "use GET")
        raise RequestError(HTTPStatus.NOT_FOUND, "no such path")

    def route_get(self, path, query):
        if path == "/topics":
            return self.list_topics()
        if m := STREAM_PATH.fullmatch(path):
            return self.stream(unquote(m.group(1)), query)
        if PUBLISH_PATH.fullmatch(path):
            raise RequestError(HTTPStatus.METHOD_NOT_ALLOWED, "use POST")
        raise RequestError(HTTPStatus.NOT_FOUND, "no such path")

    def route_other(self, path, query):
        if PUBLISH_PATH.fullmatch(path) or STREAM_PATH.fullmatch(path) or path == "/topics":
            raise RequestError(HTTPStatus.METHOD_NOT_ALLOWED, "only GET and POST")
        raise RequestError(HTTPStatus.NOT_FOUND, "no such path")

    def handle_safely(self, method, route):
        """Every request goes through here: a bad request gets an error answer
        and a log line, and nothing it does can stop the broker."""
        url = urlsplit(self.path)
        topic = None
        if m := (PUBLISH_PATH.fullmatch(url.path) or STREAM_PATH.fullmatch(url.path)):
            topic = unquote(m.group(1))
        try:
            route(url.path, parse_qs(url.query))
        except BrokerError as e:
            self.send_error_json(STATUS[e.kind], e.message, method, topic)
        except RequestError as e:
            self.send_error_json(e.status, e.message, method, topic)
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            self.close_connection = True  # the client left; nothing to answer
        except Exception as e:  # a bug: answer 500, log it, keep serving
            self.send_error_json(HTTPStatus.INTERNAL_SERVER_ERROR,
                                 "internal error", method, topic, detail=repr(e))

    # ----------------------------------------------------------- handlers

    def publish(self, topic):
        body = self.read_body()  # always read first, so the connection stays usable
        sender_name = None
        if self.tokens is not None:  # Task 3
            publisher = self.tokens.identify(self.headers.get("Authorization"))
            check_topic(topic)
            self.tokens.authorize(publisher, topic)
            sender_name = publisher.name
        try:
            data = json.loads(body)
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise BrokerError("invalid", "the body is not valid JSON")
        if not isinstance(data, dict):
            raise BrokerError("invalid", "the body must be a JSON object")
        # With tokens, the sender is the owner of the token: a publisher
        # cannot pretend to be somebody else.
        sender = sender_name or data.get("sender")
        msg = self.broker.publish(topic, sender, data.get("body"))
        self.send_json(HTTPStatus.ACCEPTED, msg.to_dict())
        log_event("PUBLISH", self.client, topic, msg.id, f"202 Accepted, sender={msg.sender}")

    def list_topics(self):
        topics = [{"topic": name, "size": size} for name, size in self.broker.topics()]
        self.send_json(HTTPStatus.OK, {"topics": topics})
        log_event("TOPICS", self.client, None, None, f"200 OK, {len(topics)} topics")

    def stream(self, topic, query):
        after = None
        if "after" in query:
            try:
                after = int(query["after"][0])
            except ValueError:
                raise BrokerError("invalid", "'after' must be a number")
        sub, last_id = self.broker.subscribe(topic, self.client, after)
        try:
            # The answer stays open: no Content-Length, it ends when the
            # connection closes. One message = one line of JSON (NDJSON).
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "application/x-ndjson; charset=utf-8")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("X-Last-Id", str(last_id))
            self.send_header("Connection", "close")
            self.end_headers()
            self.close_connection = True
            log_event("SUBSCRIBE", self.client, topic, None,
                      f"200 OK, stream open (last id {last_id}"
                      + (f", history after {after})" if after is not None else ")"))
            msg = None
            while not sub.closed.is_set():
                msg = sub.next(timeout=HEARTBEAT)
                if msg is None:
                    self.wfile.write(b"\n")  # heartbeat: finds subscribers that are gone
                    continue
                line = json.dumps(msg.to_dict(), ensure_ascii=False) + "\n"
                self.wfile.write(line.encode("utf-8"))
                log_event("DELIVER", self.client, topic, msg.id, "delivered")
                msg = None
        except OSError as e:
            log_event("DELIVER", self.client, topic, msg.id if msg else None,
                      f"failed, subscriber gone ({type(e).__name__}), forgotten")
        finally:
            self.broker.unsubscribe(sub)
            log_event("UNSUBSCRIBE", self.client, topic, None, "stream closed")

    # ------------------------------------------------------------ helpers

    @property
    def client(self) -> str:
        host, port = self.client_address[:2]
        return f"{host}:{port}"

    def read_body(self) -> bytes:
        if self.headers.get("Transfer-Encoding"):
            self.close_connection = True
            raise RequestError(HTTPStatus.LENGTH_REQUIRED, "send the body with Content-Length")
        length = self.headers.get("Content-Length")
        if length is None:
            self.close_connection = True
            raise RequestError(HTTPStatus.LENGTH_REQUIRED, "Content-Length is required")
        try:
            length = int(length)
        except ValueError:
            self.close_connection = True
            raise RequestError(HTTPStatus.BAD_REQUEST, "bad Content-Length")
        if length < 0 or length > MAX_REQUEST_BODY:
            self.close_connection = True  # the body is not read: close, don't parse it as a request
            raise RequestError(HTTPStatus.REQUEST_ENTITY_TOO_LARGE,
                               f"the body is larger than {MAX_REQUEST_BODY} bytes")
        return self.rfile.read(length)

    def send_json(self, status, obj, headers=None):
        data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(data)

    def send_error_json(self, status, message, method, topic, detail=None):
        headers = {}
        if status == HTTPStatus.UNAUTHORIZED:
            headers["WWW-Authenticate"] = 'Bearer realm="broker"'
        if status == HTTPStatus.METHOD_NOT_ALLOWED:
            headers["Allow"] = "GET, POST"
        log_event(method if method != "POST" else "PUBLISH", self.client, topic, None,
                  f"{status.value} {status.phrase}: {message}" + (f" ({detail})" if detail else ""))
        try:
            self.send_json(status, {"error": message}, headers)
        except OSError:
            self.close_connection = True

    def send_error(self, code, message=None, explain=None):
        """Errors found by http.server itself (bad request line, bad headers...):
        logged like ours, answered in JSON."""
        status = HTTPStatus(code)
        self.close_connection = True
        if getattr(self, "request_version", "") == "HTTP/0.9":
            self.request_version = "HTTP/1.0"  # so the answer has a status line
        try:
            client = self.client
        except Exception:
            client = "?"
        log_event("BAD", client, None, None, f"{code} {status.phrase}: {message or ''}")
        try:
            self.send_json(status, {"error": message or status.phrase})
        except OSError:
            pass

    def log_message(self, format, *args):
        pass  # http.server's own log is replaced by log_event()


def make_server(broker: Broker, tokens: Tokens | None, host: str, port: int) -> ThreadingHTTPServer:
    handler = type("BrokerHandler", (Handler,), {"broker": broker, "tokens": tokens})
    server = ThreadingHTTPServer((host, port), handler)
    server.daemon_threads = True  # Ctrl+C does not wait for the open streams
    return server


def main():
    parser = argparse.ArgumentParser(description="Message broker over HTTP (Part 1)")
    parser.add_argument("port", type=int, nargs="?", default=8080)
    parser.add_argument("--host", default="0.0.0.0", help="0.0.0.0 = reachable from other computers")
    parser.add_argument("--data", default="data-http", help="folder with the saved messages")
    parser.add_argument("--tokens", help="JSON file with the publisher tokens (Task 3)")
    parser.add_argument("--log", default="broker-http.log")
    args = parser.parse_args()

    setup_logging(args.log)
    tokens = Tokens.load(args.tokens) if args.tokens else None
    broker = Broker(args.data)
    broker.start()
    try:
        server = make_server(broker, tokens, args.host, args.port)
    except OSError as e:
        sys.exit(f"cannot listen on port {args.port}: {e.strerror} (another broker running?)")
    print(f"HTTP broker on {args.host}:{args.port}, data in {args.data}/, "
          + (f"{len(tokens)} tokens from {args.tokens}" if tokens else "no tokens (anyone may publish)"),
          file=sys.stderr)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        broker.stop()


if __name__ == "__main__":
    main()
