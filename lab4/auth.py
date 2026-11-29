"""Task 3 (Strangers): only known publishers can publish.

The tokens are read from a JSON file:

    {"tokens": [
        {"token": "t-teacher-...", "publisher": "teacher", "topics": ["grades", "news"]},
        {"token": "t-admin-...",   "publisher": "admin",   "topics": ["*"]}
    ]}

"*" allows every topic. Used the same way by the HTTP broker (header
Authorization) and by the gRPC broker (metadata authorization).
"""

import hmac
import json
from dataclasses import dataclass

from broker_core import BrokerError


@dataclass(frozen=True)
class Publisher:
    name: str
    topics: frozenset

    def may_publish(self, topic: str) -> bool:
        return "*" in self.topics or topic in self.topics


class Tokens:
    def __init__(self, publishers: dict[str, Publisher]):
        self._publishers = publishers

    @classmethod
    def load(cls, path: str) -> "Tokens":
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        publishers = {}
        for entry in data["tokens"]:
            token, name, topics = entry["token"], entry["publisher"], entry["topics"]
            if not token or not name or not isinstance(topics, list):
                raise ValueError(f"bad entry in {path}: {entry}")
            publishers[token] = Publisher(name, frozenset(topics))
        return cls(publishers)

    def __len__(self) -> int:
        return len(self._publishers)

    def identify(self, authorization) -> Publisher:
        """`authorization` is the value 'Bearer <token>'. Raises 'unauthenticated'
        when it is missing, malformed or the token is unknown."""
        if not authorization:
            raise BrokerError("unauthenticated", "a token is needed: Authorization: Bearer <token>")
        scheme, _, token = authorization.strip().partition(" ")
        if scheme.lower() != "bearer" or not token.strip():
            raise BrokerError("unauthenticated", "the token must be sent as: Bearer <token>")
        token = token.strip()
        # compare_digest takes the same time whether the first or the last
        # character differs, so the time of the answer tells nothing about a token
        for known, publisher in self._publishers.items():
            if hmac.compare_digest(known.encode(), token.encode()):
                return publisher
        raise BrokerError("unauthenticated", "unknown token")

    @staticmethod
    def authorize(publisher: Publisher, topic: str) -> None:
        if not publisher.may_publish(topic):
            raise BrokerError("forbidden", f"'{publisher.name}' may not publish to '{topic}'")
