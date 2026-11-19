"""Interactive client and provider of the coffee shop (one program, two roles).

    python3 client.py client   127.0.0.1 5555
    python3 client.py provider 127.0.0.1 5555

Two threads: the main thread reads the keyboard and sends each line; the
receiver thread reads from the socket and shows every message as soon as it
arrives, even while the user is typing (READY and ALERT come without a
request). With only one thread, a READY would stay unseen until the user
pressed Enter, and a blocked recv() would stop the user from typing.
"""

import argparse
import os
import signal
import socket
import sys
import threading

from protocol import LineReader, LineTooLong

try:
    import readline  # line editing + get_line_buffer() to redraw what was typed
except ImportError:  # Windows
    readline = None

COLORS = {"READY": "32", "ACCEPTED": "36", "DELIVERED": "36", "ALERT": "33;1", "ERROR": "31", "REFUSED": "31"}
TTY = sys.stdout.isatty()
print_lock = threading.Lock()
server_gone = threading.Event()
quitting = threading.Event()  # the user typed QUIT: the close is expected
at_prompt = threading.Event()  # the main thread is inside input()
last_line = [""]  # libedit (macOS) reports it as the buffer until the next key


def prompt(role: str) -> str:
    return f"{role}> "


def show(text: str, role: str) -> None:
    """Print a server message above the line being typed, then redraw it."""
    word = text.split(" ", 1)[0]
    with print_lock:
        if not TTY:
            print(text, flush=True)
            return
        color = COLORS.get(word)
        shown = f"\033[{color}m{text}\033[0m" if color else text
        if at_prompt.is_set():  # redraw the prompt and what was typed so far
            typed = readline.get_line_buffer() if readline else ""
            if typed.endswith("\n") or typed == last_line[0]:
                typed = ""
            sys.stdout.write(f"\r\033[K{shown}\n{prompt(role)}{typed}")
        else:  # between two lines: input() prints its prompt by itself
            sys.stdout.write(f"{shown}\n")
        sys.stdout.flush()


def receive(sock: socket.socket, role: str) -> None:
    reader = LineReader(sock, max_line=64 * 1024)
    reason = "the server closed the connection"
    try:
        while (raw := reader.read_line()) is not None:
            show(raw.decode("utf-8", "replace"), role)
    except LineTooLong:
        reason = "the server sent a message that is too long"
    except OSError as e:
        reason = f"connection lost ({e.strerror or e})"
    if quitting.is_set() or server_gone.is_set():  # we are leaving ourselves
        server_gone.set()
        return
    server_gone.set()
    with print_lock:
        sys.stdout.write(f"\r\033[K* {reason}. Bye.\n" if TTY else f"* {reason}. Bye.\n")
        sys.stdout.flush()
    # Wake up the main thread, blocked in input(): a signal interrupts it (and
    # lets readline restore the terminal); it then exits cleanly.
    if hasattr(signal, "SIGUSR1"):
        os.kill(os.getpid(), signal.SIGUSR1)
    else:  # Windows: no such signal, just leave
        os._exit(0)


class ServerGone(Exception):
    pass


def _server_gone(signum, frame):
    raise ServerGone


def main() -> None:
    ap = argparse.ArgumentParser(description="Coffee shop client / provider")
    ap.add_argument("role", choices=["client", "provider"])
    ap.add_argument("host", help="server address, e.g. 127.0.0.1 or 192.168.1.10")
    ap.add_argument("port", type=int, help="server port")
    args = ap.parse_args()

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.connect((args.host, args.port))
    except OSError as e:
        sys.exit(f"cannot connect to {args.host}:{args.port}: {e.strerror or e}")

    if hasattr(signal, "SIGUSR1"):
        signal.signal(signal.SIGUSR1, _server_gone)
    print(f"Connected to {args.host}:{args.port} as {args.role}. Type HELP for the commands, QUIT to leave.")
    if args.role == "provider":
        sock.sendall(b"PROVIDER\n")
    threading.Thread(target=receive, args=(sock, args.role), daemon=True).start()

    try:
        while True:
            at_prompt.set()
            line = input(prompt(args.role))
            at_prompt.clear()
            last_line[0] = line
            if server_gone.is_set():
                break
            if not line.strip():
                continue
            leaving = line.strip().upper() in ("QUIT", "EXIT", "BYE")
            if leaving:
                quitting.set()
            try:
                sock.sendall((line + "\n").encode("utf-8"))
            except OSError:
                break
            if leaving:
                server_gone.wait(2)  # let the receiver show BYE and see the close
                break
    except ServerGone:
        pass
    except (KeyboardInterrupt, EOFError):
        if not server_gone.is_set():
            print()
    finally:
        server_gone.set()
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        sock.close()


if __name__ == "__main__":
    main()
