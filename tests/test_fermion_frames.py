"""The size of the WebSocket frames FermionNode sends, against a server that cuts a frame over 65,536 bytes as Fermion does."""

from __future__ import annotations

import asyncio
import json
import random
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from typing import Any

import pytest
from websockets.asyncio.client import connect
from websockets.asyncio.server import ServerConnection, serve
from websockets.extensions.permessage_deflate import ClientPerMessageDeflateFactory
from websockets.frames import Frame, Opcode

from gluonify import fermion
from gluonify._frames import fragments
from gluonify.fermion import (
    Command,
    FermionClientConfig,
    FermionNode,
    Progress,
    Result,
    SkillHandler,
    Start,
    TaskContext,
    from_json,
    to_json,
)

FRAME_LIMIT = 65_536
"""Fermion's limit on the payload of one frame, as it travels (compressed when compression is negotiated)."""

TEXT, CONTINUATION = 1, 0

LONGEST = max(len(piece) for piece in fragments(b"x" * 200_000))
"""The longest payload the node puts in one frame, before compression."""


@dataclass(frozen=True)
class WireFrame:
    opcode: int
    fin: bool
    compressed: bool
    payload: bytes


class WireReader:
    """Reads the frames of a client from the raw bytes of its connection, the handshake skipped."""

    def __init__(self) -> None:
        self._data = b""
        self._open = False
        self.frames: list[WireFrame] = []

    def feed(self, data: bytes) -> None:
        self._data += data
        if not self._open:
            _, separator, rest = self._data.partition(b"\r\n\r\n")
            if not separator:
                return
            self._open, self._data = True, rest
        while (length := self.announced()) is not None:
            start = self._header_size()
            if len(self._data) < start + length:
                return
            mask, masked = self._data[start - 4 : start], self._data[start : start + length]
            repeated = (mask * (length // 4 + 1))[:length]
            payload = (int.from_bytes(masked) ^ int.from_bytes(repeated)).to_bytes(length)
            first = self._data[0]
            self._data = self._data[start + length :]
            if first & 0x0F in (TEXT, CONTINUATION):
                self.frames.append(WireFrame(first & 0x0F, bool(first & 0x80), bool(first & 0x40), payload))

    def _header_size(self) -> int:
        return 2 + {126: 2, 127: 8}.get(self._data[1] & 0x7F, 0) + 4

    def announced(self) -> int | None:
        """The payload length the frame being read declares, known before its payload arrives."""
        if not self._open or len(self._data) < 2 or len(self._data) < self._header_size():
            return None
        short = self._data[1] & 0x7F
        return short if short < 126 else int.from_bytes(self._data[2 : self._header_size() - 4])


class StrictServer:
    """A fermion that cuts the connection on a frame over the limit; keeps the frames as they came and the messages received."""

    def __init__(self, compression: str | None = "deflate") -> None:
        self.compression = compression
        self.readers: list[WireReader] = []
        self.messages: list[str] = []
        self.connections: list[ServerConnection] = []
        self.refused = 0
        self.port = 0

    @property
    def wire(self) -> list[WireFrame]:
        return [frame for reader in self.readers for frame in reader.frames]

    def of(self, kind: type[Any]) -> list[Any]:
        return [m for m in map(from_json, self.messages) if isinstance(m, kind)]

    async def handler(self, connection: ServerConnection) -> None:
        self.connections.append(connection)
        async for raw in connection:
            assert isinstance(raw, str)
            self.messages.append(raw)

    @asynccontextmanager
    async def listening(self) -> AsyncIterator[str]:
        server = self

        class Connection(ServerConnection):
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                super().__init__(*args, **kwargs)
                self.reader_ = WireReader()
                server.readers.append(self.reader_)

            def data_received(self, data: bytes) -> None:
                self.reader_.feed(data)
                largest = max([self.reader_.announced() or 0, *(len(f.payload) for f in self.reader_.frames)])
                if largest > FRAME_LIMIT:
                    server.refused += 1
                    self.transport.abort()
                    return
                super().data_received(data)

        async with serve(
            self.handler, "127.0.0.1", 0, compression=self.compression, create_connection=Connection, max_size=None
        ) as listener:
            self.port = next(iter(listener.sockets)).getsockname()[1]
            yield f"http://127.0.0.1:{self.port}"


class Answers(SkillHandler):
    """Answers every command with the same payload; keeps the commands."""

    action = "ANSWER"

    def __init__(self, text: str = "") -> None:
        self.text = text
        self.commands: list[Command] = []

    async def handle(self, context: TaskContext) -> dict[str, Any]:
        self.commands.append(context.command)
        return {"text": self.text}


@asynccontextmanager
async def running(url: str, handler: SkillHandler, **options: Any) -> AsyncIterator[FermionNode]:
    node = FermionNode(url, "a", "0", lambda: "test-token", [handler], **{"reconnect_interval": 0.05, **options})
    task = asyncio.create_task(node.run())
    try:
        await until(lambda: node.connected, "the connection")
        yield node
    finally:
        await node.stop()
        await asyncio.wait_for(task, 15)


async def until(condition: Callable[[], bool], what: str) -> None:
    for _ in range(400):
        if condition():
            return
        await asyncio.sleep(0.01)
    raise AssertionError(f"timeout waiting for {what}")


def play(scenario: Callable[[], Awaitable[None]]) -> None:
    asyncio.run(scenario())


def command(payload: dict[str, Any] | None = None) -> Command:
    text = json.dumps(
        {"t": "command", "correlationId": "c", "stepId": "s", "action": "ANSWER", "taskId": "t-1", "payload": payload or {}}
    )
    read = from_json(text)
    assert isinstance(read, Command)
    return read


def noise(size: int) -> str:
    """Text that compression hardly shortens: ``size`` characters of 6.5 bits each."""
    return "".join(random.Random(91).choices([chr(c) for c in range(35, 127) if c != 92], k=size))  # noqa: S311 - test data


# ----- what the node sends -----


@pytest.mark.parametrize("compression", [None, "deflate"])
@pytest.mark.parametrize("size", [70_000, 200_000])
def test_a_long_result_arrives_whole_in_frames_within_the_limit(size: int, compression: str | None) -> None:
    async def scenario() -> None:
        server = StrictServer(compression)
        handler = Answers(noise(size))
        async with server.listening() as url, running(url, handler) as node:
            await server.connections[0].send(to_json(command()))
            await until(lambda: bool(server.of(Result) or server.refused), "the result")
            assert server.refused == 0, "a frame over the limit cut the connection"
            assert server.of(Result)[0].payload == {"text": handler.text}
            assert max(len(f.payload) for f in server.wire) <= FRAME_LIMIT
            assert any(f.compressed for f in server.wire) == (compression is not None)
            assert node.sessions == 1

    play(scenario)


def test_a_message_without_compression_is_cut_between_characters() -> None:
    async def scenario() -> None:
        server = StrictServer(None)
        handler = Answers("a" + "\u20ac\U0001f600" * 20_000)  # 140,001 bytes in 40,001 characters
        async with server.listening() as url, running(url, handler):
            await server.connections[0].send(to_json(command()))
            await until(lambda: bool(server.of(Result)), "the result")
        assert server.of(Result)[0].payload == {"text": handler.text}
        frames = server.wire[2:]  # after auth and hello
        assert [f.opcode for f in frames] == [TEXT, *[CONTINUATION] * (len(frames) - 1)]
        assert [f.fin for f in frames] == [*[False] * (len(frames) - 1), True]
        assert "".join(f.payload.decode() for f in frames) == server.messages[-1]
        assert max(len(f.payload) for f in frames) <= LONGEST

    play(scenario)


@pytest.mark.parametrize("head", range(5))
def test_fragments_never_end_inside_a_character(head: int) -> None:
    text = "a" * head + "\U0001f600" * LONGEST
    pieces = list(fragments(text.encode()))
    assert "".join(piece.decode() for piece in pieces) == text
    assert all(LONGEST - 4 < len(piece) <= LONGEST for piece in pieces[:-1])


def dense(size: int) -> str:
    """Text of ``size`` UTF-8 bytes that compresses as little as valid UTF-8 can (every character about equally likely)."""
    chance = random.Random(91)  # noqa: S311 - test data
    ranges = {1: (35, 91), 2: (0x80, 0x7FF), 3: (0x800, 0xD7FF), 4: (0x10000, 0x10FFFF)}
    out: list[str] = []
    left = size
    while left:
        width = min(chance.choices((1, 2, 3, 4), (889, 93, 21, 2))[0], left)
        out.append(chr(chance.randint(*ranges[width])))
        left -= width
    return "".join(out)


def test_a_compressed_frame_stays_within_the_limit_even_when_its_text_hardly_compresses() -> None:
    async def scenario() -> None:
        server = StrictServer("deflate")
        handler = Answers(dense(200_000))
        async with server.listening() as url, running(url, handler):
            await server.connections[0].send(to_json(command()))
            await until(lambda: bool(server.of(Result) or server.refused), "the result")
        assert server.of(Result)[0].payload == {"text": handler.text}
        sizes = [len(f.payload) for f in server.wire if f.opcode == CONTINUATION or not f.fin]
        assert 50_000 < max(sizes) <= FRAME_LIMIT

    play(scenario)


def test_a_payload_that_grows_under_compression_still_fits_in_a_frame() -> None:
    extension = ClientPerMessageDeflateFactory(compress_settings={"memLevel": 5}).process_response_params(
        [("client_max_window_bits", "12"), ("server_max_window_bits", "12")], []
    )
    data = random.Random(91).randbytes(LONGEST)  # noqa: S311 - test data
    grown = extension.encode(Frame(Opcode.TEXT, data, fin=False))
    assert LONGEST < len(grown.data) <= FRAME_LIMIT


def test_the_longest_fragment_fits_in_a_frame_whatever_compression_makes_of_it() -> None:
    # zlib's deflateBound for the window and memory level of websockets: one more bit per byte, and the block headers
    longest = LONGEST + (LONGEST >> 3) + (LONGEST >> 8) + (LONGEST >> 9) + 4
    sync_flush = 5
    assert longest + sync_flush <= FRAME_LIMIT


@pytest.mark.parametrize("compression", [None, "deflate"])
def test_a_message_of_one_fragment_or_less_leaves_exactly_as_the_library_sends_it(compression: str | None) -> None:
    messages = ["", "{}", "\u20ac" * 100, noise(LONGEST - 1), noise(LONGEST)]

    async def wire(connector: Callable[[str], Any]) -> list[WireFrame]:
        server = StrictServer(compression)
        async with server.listening() as url, connector(url.replace("http", "ws")) as connection:
            for message in messages:
                await connection.send(message)
            await until(lambda: len(server.messages) == len(messages), "the messages")
        assert server.messages == messages
        return server.wire

    async def scenario() -> None:
        frames = await wire(fermion._websockets_connect)
        assert frames == await wire(connect)
        assert [(f.opcode, f.fin) for f in frames] == [(TEXT, True)] * len(messages)

    play(scenario)


def test_a_long_start_and_a_long_event_are_cut_too() -> None:
    class Tells(Answers):
        async def handle(self, context: TaskContext) -> dict[str, Any]:
            await context.progress({"log": noise(150_000)})
            return {}

    async def scenario() -> None:
        server = StrictServer(None)
        async with server.listening() as url, running(url, Tells()) as node:
            await node.start_workflow("w", "c-1", {"text": noise(200_000)})
            await server.connections[0].send(to_json(command()))
            await until(lambda: bool(server.of(Result) or server.refused), "the result")
        assert server.refused == 0
        assert server.of(Start)[0].payload == {"text": noise(200_000)}
        assert any(p.data == {"log": noise(150_000)} for p in server.of(Progress))

    play(scenario)


# ----- a send that does not end well -----


def test_a_long_send_given_up_leaves_no_half_message_on_the_connection() -> None:
    async def scenario() -> None:
        server = StrictServer(None)
        config = FermionClientConfig(send_timeout=0.2)
        async with server.listening() as url, running(url, Answers(), config=config) as node:
            server.connections[0].transport.pause_reading()  # the peer stops reading
            first, second = (Result.ok(replace(command(), task_id=t), {"text": noise(8_000_000)}) for t in ("t-1", "t-2"))
            await node._deliver(first)
            assert node.queued_result_count == 1, "a send that did not end is not a delivery"
            await node._deliver(second)  # waits for its turn, gives up before its first frame
            assert node.queued_result_count == 2
            server.connections[0].transport.resume_reading()
            await until(lambda: bool(server.of(Result)), "the rest of the message")
            await node.start_workflow("w", "c-1")
            await until(lambda: bool(server.of(Start)), "the next message")
            assert [r.task_id for r in server.of(Result)] == ["t-1"]
            assert node.sessions == 1, "the connection still serves"

    play(scenario)


def test_a_result_whose_connection_is_cut_during_the_send_waits_and_arrives_on_the_next_one() -> None:
    async def scenario() -> None:
        server = StrictServer(None)
        async with server.listening() as url, running(url, Answers()) as node:
            server.connections[0].transport.pause_reading()
            sending = asyncio.create_task(node._deliver(Result.ok(command(), {"text": noise(8_000_000)})))
            await until(lambda: node._ws is not None and node._ws._sending is not None, "the first frames")
            server.connections[0].transport.abort()
            await sending
            assert not server.of(Result)
            assert node._results.success_of("t-1") is not None
            assert len(node._results._sent) == 0, "never counted as sent"
            await until(lambda: bool(server.of(Result)), "the result on the next connection")
            assert (node.sessions, node.queued_result_count, len(server.of(Result))) == (2, 0, 1)

    play(scenario)


def test_a_stop_lets_the_long_message_being_sent_leave_and_closes_normally() -> None:
    async def scenario() -> None:
        server = StrictServer(None)
        async with server.listening() as url, running(url, Answers()) as node:
            peer = server.connections[0]
            peer.transport.pause_reading()
            sending = asyncio.create_task(node._deliver(Result.ok(command(), {"text": noise(8_000_000)})))
            await until(lambda: node._ws is not None and node._ws._sending is not None, "the first frames")
            asyncio.get_running_loop().call_later(0.2, peer.transport.resume_reading)
            await node.stop()
            await sending
            await peer.wait_closed()
            assert len(server.of(Result)) == 1
            assert peer.close_code == 1000

    play(scenario)


def test_a_stop_does_not_wait_longer_than_its_bound_for_a_peer_that_no_longer_reads(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(fermion, "_CLOSE_TIMEOUT", 0.5)

    async def scenario() -> None:
        server = StrictServer(None)
        async with server.listening() as url, running(url, Answers()) as node:
            server.connections[0].transport.pause_reading()
            sending = asyncio.create_task(node._deliver(Result.ok(command(), {"text": noise(8_000_000)})))
            await until(lambda: node._ws is not None and node._ws._sending is not None, "the first frames")
            started = asyncio.get_running_loop().time()
            await node.stop()
            assert asyncio.get_running_loop().time() - started < 1
            server.connections[0].transport.abort()
            await sending

    play(scenario)


def test_a_heartbeat_waits_behind_a_long_message_instead_of_being_dropped() -> None:
    class Waits(Answers):
        async def handle(self, context: TaskContext) -> dict[str, Any]:
            await context.cancelled.wait()
            return {}

    async def scenario() -> None:
        server = StrictServer(None)
        async with server.listening() as url, running(url, Waits(), heartbeat_interval=0) as node:
            node._progress_timeout = 0.1
            peer = server.connections[0]
            await peer.send(to_json(command()))
            await until(lambda: bool(node._running), "the task")
            peer.transport.pause_reading()
            sending = asyncio.create_task(node._deliver(Result.ok(replace(command(), task_id="t-2"), {"text": noise(8_000_000)})))
            await until(lambda: node._ws is not None and node._ws._sending is not None, "the first frames")
            await peer.send(to_json(command()))  # sent again: a heartbeat answers
            await asyncio.sleep(0.3)  # longer than the bound of a heartbeat
            peer.transport.resume_reading()
            await sending
            await until(lambda: len(server.of(Progress)) == 1, "the heartbeat, after the message")
            assert node.sessions == 1

    play(scenario)


# ----- what the node accepts -----


@pytest.mark.parametrize("frame_size", [FRAME_LIMIT, 250_000])
def test_a_long_command_is_received_whatever_its_frames(frame_size: int) -> None:
    async def scenario() -> None:
        server = StrictServer(None)
        handler = Answers()
        async with server.listening() as url, running(url, handler):
            text = to_json(command({"text": noise(200_000)}))
            await server.connections[0].send(text[i : i + frame_size] for i in range(0, len(text), frame_size))
            await until(lambda: bool(server.of(Result)), "the result")
        assert handler.commands[0].payload == {"text": noise(200_000)}

    play(scenario)
