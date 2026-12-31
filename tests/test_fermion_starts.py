"""What becomes of a start: sent again as it was written, or named, as gluonify-fermion's README § 5 asks ("A second ``start``").

The tests look at what a peer receives and at the log, with the peers of ``test_fermion_results``."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any

import pytest
from test_fermion_frames import Answers, StrictServer, command, noise, play, running, until
from test_fermion_results import LONG, Peer, heard, serving, settled
from websockets.protocol import State

from gluonify._frames import FramedConnection
from gluonify.fermion import FermionClientConfig, FermionNode, FermionQueueFullError, Result, Start

ENDINGS = ["cut", "close", "CONNECTION_ENDED", "UNHEARD_OF", None]
"""Every way a connection ends but a refused sign-in; ``None``: an ``error`` without a ``code``."""


class Frames(Peer):
    """Keeps the text of the frames, and may say that it is open."""

    def __init__(self, stalls: Callable[[Any], bool] = lambda _frame: False) -> None:
        super().__init__(stalls=stalls)
        self.texts: list[str] = []

    async def send(self, message: str) -> None:
        if '"t":"start"' in message:
            self.texts.append(message)
        await super().send(message)


class Lost(Frames):
    """A connection lost just before the start: it says so, and nothing leaves."""

    is_open = True

    async def send(self, message: str) -> None:
        if '"t":"start"' in message:
            raise ConnectionError("lost")
        self.is_open = '"t":"hello"' not in message
        await super().send(message)


def starts(peer: Peer) -> list[str]:
    return [m.correlation_id for m in peer.sent if isinstance(m, Start)]


def named(caplog: pytest.LogCaptureFixture, word: str = "start-unknown") -> list[str]:
    return [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING and word in r.getMessage()]


def test_the_text_of_a_start_is_the_one_written_when_it_was_submitted() -> None:
    async def scenario() -> None:
        payload: dict[str, Any] = {"nested": {"text": "first"}}
        first, lost, refusing, last = Peer(), Lost(), Frames(), Frames()
        async with serving(first, lost, refusing, last) as node:
            first.end("cut")
            await until(lambda: not node.connected, "the end")
            await node.start_workflow("w", "s1", payload)
            payload["nested"]["text"] = "changed \ud83d"  # it could not even be written
            await until(lambda: bool(refusing.texts), "the start")
            refusing.end("SIGN_IN_REFUSED")
            await until(lambda: bool(last.texts), "the start again")
            assert refusing.texts == last.texts
            assert '"first"' in last.texts[0]
            assert node.pending_count == 0

    play(scenario)


def test_a_start_whose_send_failed_before_it_left_is_sent_once_more_and_first() -> None:
    async def scenario() -> None:
        lost, last = Lost(), Peer()
        async with serving(lost, last) as node:
            await node.start_workflow("w", "s1")
            await node.start_workflow("w", "s2")
            assert node.pending_count == 2
            lost.end("cut")
            await settled(node, last)
            assert (starts(last), node.pending_count) == (["s1", "s2"], 0)

    play(scenario)


@pytest.mark.parametrize(
    "said",
    [
        {"t": "done", "correlationId": "s1", "payload": {}},
        {"t": "error", "correlationId": "s1", "message": "already started with another content"},
        {"t": "command", "correlationId": "s1", "action": "ANSWER", "payload": {}},
    ],
    ids=["done", "error", "command"],
)
def test_a_queued_start_whose_execution_answers_is_not_sent(said: dict[str, Any], caplog: pytest.LogCaptureFixture) -> None:
    async def scenario() -> None:
        lost, last = Lost(), Peer()
        async with serving(lost, last) as node:
            await node.start_workflow("w", "s1")
            await node.start_workflow("w", "s2")
            lost.says(said)
            await until(lambda: node.pending_count == 1, "the start taken out")
            lost.end("cut")
            await settled(node, last)
            assert starts(last) == ["s2"]

    with caplog.at_level(logging.INFO, logger="gluonify.fermion"):
        play(scenario)
    assert len([r for r in caplog.records if "start-dropped" in r.getMessage() and "correlationId=s1" in r.getMessage()]) == 1


def test_a_done_read_after_the_send_failed_takes_the_start_out_too() -> None:
    async def scenario() -> None:
        class Late(Lost):
            async def send(self, message: str) -> None:
                if '"t":"start"' in message:
                    self.says({"t": "done", "correlationId": "s1", "payload": {}})
                await super().send(message)

        first, late, last = Peer(), Late(), Peer()
        async with serving(first, late, last) as node:
            first.end("cut")
            await until(lambda: not node.connected, "the end")
            await node.start_workflow("w", "s1")
            await settled(node, last)
            assert (starts(last), node.pending_count) == ([], 0)

    play(scenario)


def test_the_starts_of_a_refused_connection_are_sent_again_first_and_in_order(caplog: pytest.LogCaptureFixture) -> None:
    async def scenario() -> None:
        first, last = Peer(), Peer()
        async with serving(first, last, reconnect_interval=0.1) as node:
            for name in ("s1", "s2"):
                await node.start_workflow("w", name)
            first.end("SIGN_IN_REFUSED")
            await until(lambda: not node.connected, "the end")
            await node.start_workflow("w", "s3")
            await settled(node, last)
            assert starts(last) == ["s1", "s2", "s3"]
            await heard(node, last)

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert named(caplog) == []


def test_the_starts_of_a_refused_connection_leave_before_one_that_waits() -> None:
    class LostAfterOne(Peer):
        is_open = True

        async def send(self, message: str) -> None:
            if not self.is_open:
                raise ConnectionError("lost")
            await super().send(message)
            self.is_open = '"t":"start"' not in message

    async def scenario() -> None:
        first, last = LostAfterOne(), Peer()
        async with serving(first, last) as node:
            for name in ("s1", "s2"):
                await node.start_workflow("w", name)
            assert node.pending_count == 1
            first.end("SIGN_IN_REFUSED")
            await settled(node, last)
            assert starts(last) == ["s1", "s2"]

    play(scenario)


def test_the_starts_of_a_refused_connection_beyond_the_queue_are_named(caplog: pytest.LogCaptureFixture) -> None:
    async def scenario() -> None:
        first, last = Peer(), Peer()
        async with serving(first, last, queue_size=2) as node:
            for n in range(4):
                await node.start_workflow("w", f"s{n}", {"text": "private"})
            first.end("SIGN_IN_REFUSED")
            await settled(node, last)
            assert starts(last) == ["s0", "s1"]

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert len(named(caplog, "starts-lost")) == 1
    assert "count=2 correlationIds=s2, s3:" in named(caplog, "starts-lost")[0]
    assert "private" not in caplog.text


@pytest.mark.parametrize("ending", ENDINGS)
def test_a_start_handed_over_whole_is_named_once_and_not_sent_again(ending: str | None, caplog: pytest.LogCaptureFixture) -> None:
    async def scenario() -> None:
        first, second, third = Peer(), Peer(), Peer()
        async with serving(first, second, third) as node:
            for name in ("s1", "s2"):
                await node.start_workflow("w", name)
            first.end(ending)
            await settled(node, second)
            second.end("cut")
            await settled(node, third)
            assert (starts(second), starts(third), node.pending_count) == ([], [], 0)

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert len(named(caplog)) == 1
    assert "count=2 correlationIds=s1, s2:" in named(caplog)[0]


def test_a_warning_names_a_hundred_starts_at_most(caplog: pytest.LogCaptureFixture) -> None:
    async def scenario() -> None:
        first, last = Peer(), Peer()
        async with serving(first, last, queue_size=3) as node:
            for n in range(120):
                await node.start_workflow("w", f"s{n}")
            first.end("cut")
            await settled(node, last)
            assert starts(last) == []

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert len(named(caplog)) == 1
    assert "count=120 correlationIds=s0, s1, " in named(caplog)[0]
    assert "s99 and 20 more:" in named(caplog)[0]


@pytest.mark.parametrize(("ending", "again"), [("cut", []), ("SIGN_IN_REFUSED", ["after"])], ids=["cut", "refused"])
def test_a_start_fermion_spoke_after_is_not_followed(ending: str, again: list[str], caplog: pytest.LogCaptureFixture) -> None:
    async def scenario() -> None:
        first, last = Peer(), Peer()
        async with serving(first, last) as node:
            await node.start_workflow("w", "before")
            await heard(node, first)
            await node.start_workflow("w", "after")
            first.end(ending)
            await settled(node, last)
            assert starts(last) == again
            await heard(node, last)

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert [("before" in line, "after" in line) for line in named(caplog)] == ([] if again else [(False, True)])


def test_a_cancel_says_nothing_of_the_starts(caplog: pytest.LogCaptureFixture) -> None:
    async def scenario() -> None:
        first, last = Peer(), Peer()
        async with serving(first, last) as node:
            await node.start_workflow("w", "s1")
            first.says({"t": "cancel", "correlationId": "c-other", "stepId": "s", "action": "A", "taskId": "t"})
            await until(lambda: any(isinstance(m, Result) for m in first.sent), "its answer")
            first.end("cut")
            await settled(node, last)

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert len(named(caplog)) == 1


# ----- a send that stalls or fails -----


@pytest.mark.parametrize("ending", [*ENDINGS, "SIGN_IN_REFUSED"])
@pytest.mark.parametrize("fails", [False, True], ids=["given-up", "failed"])
def test_a_start_whose_send_failed_once_it_may_have_left_is_named_as_one_that_was_sent(
    ending: str | None, fails: bool, caplog: pytest.LogCaptureFixture
) -> None:
    class Raises(Peer):
        async def send(self, message: str) -> None:
            if fails and '"t":"start"' in message:
                raise ConnectionError("lost")
            await super().send(message)

    async def scenario() -> None:
        first, last = Raises(stalls=lambda frame: isinstance(frame, Start)), Peer()
        async with serving(first, last, config=FermionClientConfig(send_timeout=0.05)) as node:
            await node.start_workflow("w", "s1")
            assert node.pending_count == 0
            first.end(ending)
            await settled(node, last)
            assert starts(last) == (["s1"] if ending == "SIGN_IN_REFUSED" else [])
            await heard(node, last)

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert len(named(caplog)) == (0 if ending == "SIGN_IN_REFUSED" else 1)


def test_a_start_that_stalls_in_the_replay_is_not_sent_on_the_next_connection(caplog: pytest.LogCaptureFixture) -> None:
    async def scenario() -> None:
        first, second, last = Peer(), Peer(stalls=lambda frame: isinstance(frame, Start)), Peer()
        async with serving(first, second, last, config=FermionClientConfig(send_timeout=0.05)) as node:
            first.end("cut")
            await until(lambda: not node.connected, "the end")
            for name in ("s1", "s2"):
                await node.start_workflow("w", name)
            await settled(node, last)
            assert starts(last) == ["s2"], "the second one had not left"
            await heard(node, last)

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert len(named(caplog)) == 1
    assert "correlationIds=s1:" in named(caplog)[0]


@pytest.mark.parametrize("whole", [True, False], ids=["whole", "half"])
def test_a_long_start_given_up_is_sent_again_only_when_its_last_frame_did_not_leave(
    whole: bool, caplog: pytest.LogCaptureFixture
) -> None:
    async def scenario() -> None:
        server = StrictServer(None)
        async with server.listening() as url, running(url, Answers(), config=FermionClientConfig(send_timeout=0.2)) as node:
            peer = server.connections[0]
            peer.transport.pause_reading()
            await node.start_workflow("w", "s1", {"text": noise(8_000_000)})  # more than the network takes
            assert node.pending_count == 1
            if whole:
                peer.transport.resume_reading()
                await until(lambda: bool(server.of(Start)), "the rest of it")
                assert node.pending_count == 0
            await node.start_workflow("w", "s2") if whole else None
            peer.transport.abort()
            await until(lambda: node.sessions == 2 and node.connected, "the next connection")
            await until(lambda: bool(server.of(Start)), "the start")
            await asyncio.sleep(0.1)
            assert [s.correlation_id for s in server.of(Start)].count("s1") == 1
            assert sum("s1" in line for line in named(caplog)) == (1 if whole else 0)

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)


@pytest.mark.parametrize(("state", "told"), [(State.OPEN, 1), (State.CLOSING, 0)])
def test_the_last_frame_of_a_connection_that_closes_does_not_leave(state: State, told: int) -> None:
    connection = FramedConnection.__new__(FramedConnection)
    connection.protocol = SimpleNamespace(state=state)
    left: list[bool] = []
    assert b"".join(connection._announced(LONG.encode(), lambda: left.append(True))) == LONG.encode()
    assert len(left) == told


def test_a_start_that_did_not_get_its_turn_behind_a_long_message_is_sent_on_the_next_connection() -> None:
    async def scenario() -> None:
        server = StrictServer(None)
        async with server.listening() as url, running(url, Answers(), config=FermionClientConfig(send_timeout=0.1)) as node:
            peer = server.connections[0]
            peer.transport.pause_reading()
            await node._deliver(Result.ok(command(), {"text": noise(8_000_000)}))  # keeps the turn although given up
            await node.start_workflow("w", "s1")
            await node.start_workflow("w", "s2")
            assert node.pending_count == 2
            peer.transport.abort()
            await until(lambda: len(server.of(Start)) == 2, "both")
            assert [s.correlation_id for s in server.of(Start)] == ["s1", "s2"]

    play(scenario)


def test_a_start_whose_caller_gives_up_is_followed_once_it_left(caplog: pytest.LogCaptureFixture) -> None:
    async def scenario() -> None:
        first, last = Peer(stalls=lambda frame: isinstance(frame, Start)), Peer()
        async with serving(first, last) as node:
            submitting = asyncio.create_task(node.start_workflow("w", "s1"))
            await asyncio.sleep(0.02)
            submitting.cancel()
            await asyncio.wait({submitting})
            assert submitting.cancelled()
            first.end("cut")
            await settled(node, last)
            assert starts(last) == []

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert len(named(caplog)) == 1


def test_a_stop_names_the_starts_fermion_said_nothing_after(caplog: pytest.LogCaptureFixture) -> None:
    async def scenario() -> None:
        async with serving(Peer()) as node:
            await node.start_workflow("w", "s1")

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert len(named(caplog)) == 1


def test_a_long_start_is_no_more_followed_by_a_ping_than_before() -> None:
    async def scenario() -> None:
        server = StrictServer(None)
        async with server.listening() as url, running(url, Answers()) as node:
            for text in ("", LONG):
                await node.start_workflow("w", "s1", {"text": text})
            assert not node._ws.pending_pings

    play(scenario)


def test_the_queue_stays_bounded() -> None:
    async def scenario() -> None:
        node = FermionNode("http://127.0.0.1:9", "a", "0", lambda: "t", queue_size=1)
        await node.start_workflow("w", "s1")
        with pytest.raises(FermionQueueFullError):
            await node.start_workflow("w", "s2")
        assert node.pending_count == 1

    play(scenario)
