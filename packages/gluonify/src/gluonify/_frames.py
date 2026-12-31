"""The WebSocket connection of :class:`gluonify.fermion.FermionNode`: long text messages leave in several frames.

Fermion cuts a connection on a frame whose payload exceeds 65,536 bytes; a message of several smaller frames arrives. This module
needs ``websockets`` (extra ``gluonify[fermion]``) and is imported only when a connection is opened.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from typing import Any

from websockets.asyncio.client import ClientConnection

FRAGMENT_BYTES = 56 * 1024
"""Longest payload of a frame before compression, in UTF-8 bytes.

The limit of 65,536 bytes applies to the frame as it travels. With ``permessage-deflate`` a payload that does not compress grows:
by one eighth and a few bytes at most (zlib's ``deflateBound`` for the window and memory level ``websockets`` uses), which makes
64,852 bytes of these 57,344."""


def fragments(data: bytes) -> Iterator[bytes]:
    """``data`` (UTF-8) in pieces of at most :data:`FRAGMENT_BYTES`, none ending inside a character."""
    start = 0
    while start < len(data):
        end = min(start + FRAGMENT_BYTES, len(data))
        while end < len(data) and data[end] & 0xC0 == 0x80:  # a continuation byte: its character starts before
            end -= 1
        yield data[start:end]
        start = end


class FramedConnection(ClientConnection):
    """A client connection whose :meth:`send` cuts a text of more than :data:`FRAGMENT_BYTES` into frames (the fragmentation of
    ``websockets``); a shorter one leaves as the library sends it, in one frame.

    A caller may give up on a long message (a send timeout) without breaking the connection: the frames that remain still go out,
    since no other message may start before the last one."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._turn = asyncio.Lock()
        self._sending: asyncio.Task[None] | None = None

    async def send(self, message: Any, text: bool | None = None) -> None:
        data = message.encode() if isinstance(message, str) else b""
        if len(data) <= FRAGMENT_BYTES:
            await super().send(message, text=text)
            return
        await self._turn.acquire()  # given up here, nothing has been sent; released once the last frame is out
        sending = self._sending = asyncio.create_task(super().send(fragments(data), text=text is not False))
        sending.add_done_callback(self._sent)
        await asyncio.wait({sending})  # unlike awaiting the task, a cancelled wait leaves it running
        sending.result()

    async def finish(self) -> None:
        """Waits until no long message is being sent. A close before that would cut the message (the library fails the connection
        inside a fragmented message, code 1011)."""
        async with self._turn:
            pass

    def _sent(self, sending: asyncio.Task[None]) -> None:
        self._sending = None
        self._turn.release()
        if not sending.cancelled():
            sending.exception()  # read here for a caller that has given up
