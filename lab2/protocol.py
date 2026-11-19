"""What the server, the client and the provider share: the products, the limits
and how a TCP byte stream is cut into messages.

The protocol is text, one message per line: UTF-8, ended by '\n'. TCP is a
stream of bytes, not of messages: one send() may arrive in several recv()s, and
several sends may arrive in one recv(). LineReader keeps whatever it received in
a buffer and hands out one complete line at a time, so both cases are handled.
"""

import re

# product -> preparation time in seconds
PRODUCTS = {"coffee": 4, "tea": 3, "croissant": 2}

LOW_STOCK = 5          # the provider is alerted when a product falls below this
MAX_LINE = 1024        # bytes; a longer message gets an error
MAX_QUANTITY = 10_000  # per product in one order or delivery
RECV_SIZE = 4096


class LineTooLong(Exception):
    """A message longer than MAX_LINE: the rest of it, up to '\n', is dropped."""


class ProtocolError(Exception):
    """A message that can't be understood; its text goes back to the sender."""


class LineReader:
    """Cuts the bytes received from a socket into '\n'-terminated lines."""

    def __init__(self, sock, max_line: int = MAX_LINE):
        self.sock = sock
        self.max_line = max_line
        self.buf = bytearray()
        self.discarding = False  # inside a too long message, waiting for its end

    def read_line(self) -> bytes | None:
        """The next line without its '\n' (and '\r'); None when the peer closed
        the connection. Raises LineTooLong once for a message that is too long,
        OSError when the connection fails (e.g. reset)."""
        while True:
            nl = self.buf.find(b"\n")
            if nl >= 0:
                line = bytes(self.buf[:nl])
                del self.buf[: nl + 1]
                if self.discarding:  # the end of the too long message
                    self.discarding = False
                    continue
                if len(line) > self.max_line:
                    raise LineTooLong
                return line.rstrip(b"\r")
            if len(self.buf) > self.max_line:
                # No '\n' yet and already too long: drop it, report it once.
                self.buf.clear()
                if not self.discarding:
                    self.discarding = True
                    raise LineTooLong
            chunk = self.sock.recv(RECV_SIZE)
            if not chunk:  # recv returned 0 bytes: the peer closed the connection
                return None
            self.buf += chunk


_QUANTITY = re.compile(r"[0-9]{1,9}")


def parse_items(tokens: list[str]) -> dict[str, int]:
    """['coffee', '2', 'tea', '1'] -> {'coffee': 2, 'tea': 1}.

    Every product is followed by its quantity, a positive whole number. A product
    named twice is added up.
    """
    if not tokens:
        raise ProtocolError("missing products, e.g. ORDER coffee 2 croissant 1")
    if len(tokens) % 2:
        raise ProtocolError(f"missing quantity after '{tokens[-1][:20]}'")
    items: dict[str, int] = {}
    for name, qty in zip(tokens[::2], tokens[1::2]):
        product = name.lower()
        if product not in PRODUCTS:
            raise ProtocolError(f"unknown product '{name[:20]}'; we have: {', '.join(PRODUCTS)}")
        if not _QUANTITY.fullmatch(qty) or int(qty) == 0:
            raise ProtocolError(f"quantity of {product} must be a positive whole number, not '{qty[:20]}'")
        items[product] = items.get(product, 0) + int(qty)
        if items[product] > MAX_QUANTITY:
            raise ProtocolError(f"at most {MAX_QUANTITY} of {product} at once")
    return items


def format_items(items: dict[str, int]) -> str:
    """{'coffee': 2, 'tea': 1} -> 'coffee 2, tea 1' (in menu order)."""
    return ", ".join(f"{p} {items[p]}" for p in PRODUCTS if items.get(p))


def preparation_time(items: dict[str, int], times: dict[str, float] = PRODUCTS) -> float:
    """2 croissants + 1 tea + 1 coffee = 2*2 + 3 + 4 = 11 seconds."""
    return sum(times[p] * n for p, n in items.items())
