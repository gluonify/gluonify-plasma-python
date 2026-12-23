"""A small HTTP(S) read under one deadline and one size limit (the timeouts of ``urllib`` apply to each socket operation)."""

from __future__ import annotations

import http.client
import io
import socket
import ssl
import time
from typing import Any, cast
from urllib.parse import urlsplit


class _Deadline:
    """The time left for a whole exchange."""

    def __init__(self, seconds: float) -> None:
        self._end = time.monotonic() + seconds

    def apply(self, sock: socket.socket) -> None:
        """Gives the next operation of ``sock`` the time left; TimeoutError when there is none."""
        left = self._end - time.monotonic()
        if left <= 0:
            raise TimeoutError("the deadline of the read is over")
        sock.settimeout(left)


class _TimedReader(io.RawIOBase):
    """What the socket receives, each read under the deadline."""

    def __init__(self, sock: socket.socket, deadline: _Deadline) -> None:
        self._sock = sock
        self._deadline = deadline

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: Any) -> int:
        self._deadline.apply(self._sock)
        return self._sock.recv_into(buffer)


class _TimedSocket:
    """The part of a socket that ``http.client`` uses, under the deadline. The owner of the socket closes it."""

    def __init__(self, sock: socket.socket, deadline: _Deadline) -> None:
        self._sock = sock
        self._deadline = deadline

    def sendall(self, data: bytes) -> None:
        self._deadline.apply(self._sock)
        self._sock.sendall(data)

    def makefile(self, _mode: str) -> io.BufferedReader:
        return io.BufferedReader(_TimedReader(self._sock, self._deadline))

    def close(self) -> None:
        """Nothing: ``http.client`` closes its socket before the body is read, the owner closes the real one."""


def _connect(host: str, port: int, deadline: _Deadline) -> socket.socket:
    """The first address of ``host`` that answers. The name resolution itself is not under the deadline."""
    failure = OSError("the name has no address")
    for family, kind, protocol, _, address in socket.getaddrinfo(host, port, type=socket.SOCK_STREAM):
        sock = socket.socket(family, kind, protocol)
        try:
            deadline.apply(sock)
            sock.connect(address)
            return sock
        except OSError as e:
            sock.close()
            failure = e
    raise failure


def _secure(sock: socket.socket, host: str, context: ssl.SSLContext, deadline: _Deadline) -> ssl.SSLSocket:
    """The TLS session over ``sock``, its handshake under the deadline."""
    secured = context.wrap_socket(sock, server_hostname=host, do_handshake_on_connect=False)
    try:
        deadline.apply(secured)
        secured.do_handshake()
    except BaseException:
        secured.close()
        raise
    return secured


def get(url: str, *, context: ssl.SSLContext | None, seconds: float, max_bytes: int) -> bytes:
    """The body of ``GET url`` (status 200 only; no redirect followed, no proxy used).

    :param context: the TLS context, ``None`` for plain HTTP
    :param seconds: the time for connection, TLS handshake, headers and body together
    :param max_bytes: the largest body accepted
    :raises TimeoutError: when the deadline is over
    :raises OSError: when the server cannot be reached or answers another status
    :raises ValueError: when the body is larger than ``max_bytes``
    """
    parts = urlsplit(url)
    host = parts.hostname or ""
    deadline = _Deadline(seconds)
    connection = (
        http.client.HTTPConnection(host, parts.port)
        if context is None
        else http.client.HTTPSConnection(host, parts.port, context=context)
    )
    with (
        _connect(host, connection.port, deadline) as raw,
        raw if context is None else _secure(raw, host, context, deadline) as sock,
    ):
        connection.sock = cast(Any, _TimedSocket(sock, deadline))
        target = (parts.path or "/") + (f"?{parts.query}" if parts.query else "")
        connection.request("GET", target, headers={"Accept": "application/json", "Connection": "close"})
        with connection.getresponse() as answer:
            if answer.status != http.client.OK:
                raise OSError(f"the server answered {answer.status}")
            body = answer.read(max_bytes + 1)
    if len(body) > max_bytes:
        raise ValueError(f"the answer is larger than {max_bytes} bytes")
    return body
