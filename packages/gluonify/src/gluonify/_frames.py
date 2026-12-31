"""The WebSocket connection of :class:`gluonify.fermion.FermionNode`: long text messages leave in several frames.

Fermion cuts a connection on a frame whose payload exceeds 65,536 bytes; a message of several smaller frames arrives. This module
needs ``websockets`` (extra ``gluonify[fermion]``) and is imported only when a connection is opened.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Coroutine, Iterator
from typing import Any

from websockets.asyncio.client import ClientConnection
from websockets.protocol import State

from .fermion import _FRAGMENT_BYTES, _Receipt


def fragments(data: bytes) -> Iterator[bytes]:
    """``data`` (UTF-8) in pieces of at most :data:`_FRAGMENT_BYTES`, none ending inside a character."""
    start = 0
    while start < len(data):
        end = min(start + _FRAGMENT_BYTES, len(data))
        while end < len(data) and data[end] & 0xC0 == 0x80:  # a continuation byte: its character starts before
            end -= 1
        yield data[start:end]
        start = end


class FramedConnection(ClientConnection):
    """A client connection whose :meth:`send` cuts a text of more than :data:`_FRAGMENT_BYTES` into frames (the fragmentation of
    ``websockets``); a shorter one leaves as the library sends it, in one frame.

    A caller may give up on a long message (a send timeout) without breaking the connection: the frames that remain still go out,
    since no other message may start before the last one."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._turn = asyncio.Lock()
        self._sending: asyncio.Task[None] | None = None
        self._asking: set[asyncio.Task[None]] = set()

    async def send(self, message: Any, text: bool | None = None) -> None:
        data = message.encode() if isinstance(message, str) else b""
        if len(data) <= _FRAGMENT_BYTES:
            await super().send(message, text=text)
            return
        await self._send_whole(super().send(fragments(data), text=text is not False))

    async def send_whole(self, message: str, leaves: Callable[[], None]) -> None:
        """Sends a long text and calls ``leaves`` just before its last frame, also when the caller has given up: from there on the
        peer may have the whole message. Not called when the connection ended before."""
        await self._send_whole(super().send(self._announced(message.encode(), leaves), text=True))

    def _announced(self, data: bytes, leaves: Callable[[], None]) -> Iterator[bytes]:
        yield from fragments(data)
        if self.is_open:  # the library asks for a next piece, then writes the frame that ends the message
            leaves()

    async def send_asking(self, message: str, receipt: _Receipt) -> None:
        """Sends a long text, then a ping, and notes in ``receipt`` that it started and when the peer answered: that answer comes
        after the peer read the whole message. Both are noted also when the caller has given up."""
        await self._send_whole(self._ask(message.encode(), receipt))

    async def _ask(self, data: bytes, receipt: _Receipt) -> None:
        receipt.started = self.is_open
        await super().send(fragments(data), text=True)
        receipt.sent = True
        await self._note_answer(receipt)

    def ask(self, receipt: _Receipt) -> None:
        """Asks, behind a short message whose send was given up, whether the peer still reads: the message was written, so its
        answer comes after it. Returns at once."""
        asking = asyncio.create_task(self._note_answer(receipt))
        self._asking.add(asking)
        asking.add_done_callback(self._asked)

    def _asked(self, asking: asyncio.Task[None]) -> None:
        self._asking.discard(asking)
        if not asking.cancelled():
            asking.exception()  # the connection ended first: the receipt stays without an answer

    async def _note_answer(self, receipt: _Receipt) -> None:
        def answered(pong: asyncio.Future[float]) -> None:
            if not pong.cancelled() and pong.exception() is None:
                receipt.answered_at = self.loop.time()

        asyncio.ensure_future(await self.ping()).add_done_callback(answered)

    @property
    def is_open(self) -> bool:
        """Whether a message can still leave."""
        return self.state is State.OPEN

    @property
    def closed_by_peer(self) -> bool:
        """Whether the peer closed the connection itself, rather than the node or a broken link: a server that refuses a message
        says it that way."""
        return self.protocol.close_rcvd is not None and self.protocol.close_rcvd_then_sent is not False

    async def _send_whole(self, message: Coroutine[Any, Any, None]) -> None:
        """Sends a long message when its turn comes, to its end even when the caller gives up."""
        try:
            await self._turn.acquire()  # given up here, nothing has been sent; released once the last frame is out
        except BaseException:
            message.close()
            raise
        sending = self._sending = asyncio.create_task(message)
        sending.add_done_callback(self._sent)
        await asyncio.wait({sending})  # unlike awaiting the task, a cancelled wait leaves it running
        sending.result()

    async def finish(self) -> None:
        """Waits until no long message is being sent. A close before that would cut the message (the library fails the connection
        inside a fragmented message, code 1011)."""
        await self._turn.acquire()
        self._turn.release()

    def _sent(self, sending: asyncio.Task[None]) -> None:
        self._sending = None
        self._turn.release()
        if not sending.cancelled():
            sending.exception()  # read here for a caller that has given up
