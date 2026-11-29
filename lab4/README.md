# Lab 4 – A Message Broker

A publish/subscribe message broker in Python. Publishers send messages to a
topic; the broker gives each one an id (1, 2, 3… per topic) and the time, saves
it, puts it in a queue and, in the background, delivers it to every subscriber
of that topic. Publishers and subscribers only know the address of the broker.

- **Part 1 – HTTP:** REST + JSON on `http.server` from the standard library (no web framework).
- **Part 2 – gRPC:** the same broker, contract in `broker.proto`, a server stream per subscriber.

No messaging library (RabbitMQ, Kafka, Redis…): the broker is `broker_core.py`.

| File | What it is |
|---|---|
| `broker_core.py` | the broker, shared by both parts: topics, ids, delivery queue + thread, subscribers, files on disk |
| `auth.py` | Task 3: the tokens file, `401/Unauthenticated` and `403/PermissionDenied` |
| `http_broker.py`, `http_publisher.py`, `http_subscriber.py` | Part 1 |
| `broker.proto` | Part 2: the contract |
| `broker_pb2.py`, `broker_pb2_grpc.py` | Part 2: code generated from `broker.proto` |
| `grpc_broker.py`, `grpc_publisher.py`, `grpc_subscriber.py` | Part 2 |
| `tokens.json` | demo tokens (teacher: `grades`, `news`; Ana: `news`; admin: every topic) |
| `test_broker.py` | 20 end-to-end tests, both parts: real brokers, real clients |
| `bench.py` | the measurements of the report |
| `report/` | the report (`report.tex`, compiled `raport.pdf`) |

## Install

Python 3.10 or newer. Part 1 needs nothing else. Part 2 needs gRPC:

```sh
cd lab4
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
# only after changing broker.proto:
.venv/bin/python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. broker.proto
```

## Run – Part 1 (HTTP)

```sh
python3 http_broker.py 8080                           # Tasks 1, 2
python3 http_broker.py 8080 --tokens tokens.json      # Task 3

python3 http_subscriber.py http://127.0.0.1:8080 grades            # any number of these
python3 http_publisher.py  http://127.0.0.1:8080 grades teacher    # type lines, Enter
python3 http_publisher.py  http://127.0.0.1:8080 grades teacher --token <token from tokens.json>
```

The subscriber prints `[grades] teacher: Lab 3 grades are online`.
`--from 0` also shows the stored messages.

| Request | What it does | Answer |
|---|---|---|
| `POST /topics/{topic}/messages` `{"sender","body"}` | queues a message | `202 Accepted` + `{id, topic, sender, body, time}` |
| `GET /topics/{topic}/stream[?after=N]` | new messages, one JSON per line, as they arrive | `200 OK`, the answer stays open |
| `GET /topics` | the topics and their sizes | `200 OK` `{"topics":[{"topic","size"}]}` |

Errors: `400` (bad JSON, missing field, bad topic name, body > 4096 characters),
`401` + `WWW-Authenticate: Bearer`, `403`, `404`, `405`, `411`, `413` (request > 64 KiB), `500`.

## Run – Part 2 (gRPC)

```sh
.venv/bin/python grpc_broker.py 50051 [--tokens tokens.json]
.venv/bin/python grpc_subscriber.py 127.0.0.1:50051 grades
.venv/bin/python grpc_publisher.py  127.0.0.1:50051 grades teacher [--token <token>]
```

The token travels in the metadata `authorization: Bearer <token>`; refused
publishes get `UNAUTHENTICATED` or `PERMISSION_DENIED`, bad ones `INVALID_ARGUMENT`.

## Two computers

The brokers listen on all interfaces (`--host 0.0.0.0`). On the second computer
use the first one's address, e.g. `http://192.168.1.20:8080` or `192.168.1.20:50051`,
and allow the port in the firewall.

## Tests and measurements

```sh
.venv/bin/python -m unittest -v test_broker.py     # ~10 s
.venv/bin/python bench.py race | throughput | latency | kill
```

## Design

```
 publishers                     broker                                     subscribers
 POST / Publish ─► publish(): lock { id = size+1, save file, append, queue.put } ─► 202 / reply
                                            │ delivery queue (FIFO)
                                            ▼
                               delivery thread: for each subscriber of the topic
                                            │ outbox.put(msg)   (too many waiting → forgotten)
                                            ▼
                         one thread per subscriber: outbox.get() → write to its stream ─► [grades] ...
```

- **Ids:** given under `Broker._lock`, together with the save and the `queue.put`,
  so two publishers never get the same id and the queue is in id order.
- **Delivery:** publish never waits for subscribers. The delivery thread gives
  each message to the outbox of every subscriber; the subscriber's own thread
  writes it to the network, so a slow or dead subscriber never blocks the others.
  A write that fails (or the gRPC call ending) unsubscribes it.
- **Disk (Task 2):** one file per topic, `data-*/<topic>.json`. Every publish
  writes the whole topic to `<topic>.json.tmp`, `fsync`s it and `os.replace`s
  the old file (atomic). A `.tmp` left by a killed broker is deleted at start.
  The message is saved before the publisher gets its answer.
- **Reconnects:** the stream starts with the last id (`X-Last-Id` header /
  `last-id` metadata); after a lost connection the subscriber asks for
  `after = last id shown`, so a broker restart loses nothing and repeats nothing.
- **Tokens (Task 3):** with tokens, the sender of a message is the owner of the
  token, so a publisher cannot pretend to be someone else. Subscribing and
  listing need no token.
- **Log:** `broker-http.log` / `broker-grpc.log`, a line for every request and
  every delivery: time, client, topic, message id, result.
