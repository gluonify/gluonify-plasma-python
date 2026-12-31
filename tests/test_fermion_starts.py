"""What becomes of a start: sent again as it was written, or named, as gluonify-fermion's README § 5 asks ("A second ``start``").

The tests look at what a peer receives and at the log, with the peers of ``test_fermion_results``."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from itertools import pairwise
from types import SimpleNamespace
from typing import Any

import pytest
from test_fermion_frames import Answers, StrictServer, command, noise, play, running, until
from test_fermion_results import LONG, Peer, heard, serving, settled
from websockets.protocol import State

from gluonify import fermion
from gluonify._frames import FramedConnection
from gluonify.fermion import FermionClientConfig, FermionNode, FermionQueueFullError, Result, Start, to_json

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
    assert len(named(caplog, "start-dropped correlationId=s1:")) == 1, "a warning: it may be another start"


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
                await asyncio.sleep(0)  # it did not refuse at once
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


def test_a_stop_tells_the_starts_not_confirmed_without_a_warning(caplog: pytest.LogCaptureFixture) -> None:
    async def scenario() -> None:
        async with serving(Peer()) as node:
            await node.start_workflow("w", "s1")
            await node.start_workflow("w", "s2")

    with caplog.at_level(logging.INFO, logger="gluonify.fermion"):
        play(scenario)
    assert named(caplog, "s1") == []
    assert [r.getMessage() for r in caplog.records if "not confirmed" in r.getMessage()] == [
        "fermion-node=shutdown node=a-0 starts=2 sent, not confirmed correlationIds=s1, s2"
    ]


# ----- the queue of a connection that goes on -----


@pytest.mark.parametrize("behind", ["result", "start"])
def test_the_starts_queued_behind_a_long_message_leave_on_the_same_connection(behind: str) -> None:
    async def scenario() -> None:
        server = StrictServer(None)
        async with server.listening() as url, running(url, Answers(), config=FermionClientConfig(send_timeout=0.1)) as node:
            peer = server.connections[0]
            peer.transport.pause_reading()
            if behind == "result":
                await node._deliver(Result.ok(command(), {"text": noise(8_000_000)}))
            else:
                await node.start_workflow("w", "s0", {"text": noise(8_000_000)})
            for name in ("s1", "s2"):
                await node.start_workflow("w", name)
            await asyncio.sleep(0.3)
            assert node.pending_count == (2 if behind == "result" else 3)
            peer.transport.resume_reading()
            await until(lambda: any(s.correlation_id == "s2" for s in server.of(Start)), "the starts")
            await asyncio.sleep(0.05)
            assert [s.correlation_id for s in server.of(Start)] == ([] if behind == "result" else ["s0"]) + ["s1", "s2"]
            assert (node.sessions, node.pending_count) == (1, 0)

    play(scenario)


def test_a_long_start_whose_rest_is_still_leaving_is_not_sent_again_and_holds_nobody_back() -> None:
    async def scenario() -> None:
        server = StrictServer(None)
        async with server.listening() as url, running(url, Answers(), config=FermionClientConfig(send_timeout=0.1)) as node:
            peer = server.connections[0]
            peer.transport.pause_reading()
            await node.start_workflow("w", "s1", {"text": noise(8_000_000)})
            node._send_timeout = 5  # a second attempt would wait for its turn, then send it a second time
            await asyncio.sleep(0.05)
            await asyncio.wait_for(node.start_workflow("w", "s2"), 1)
            peer.transport.resume_reading()
            await until(lambda: any(s.correlation_id == "s2" for s in server.of(Start)), "the starts")
            assert [s.correlation_id for s in server.of(Start)] == ["s1", "s2"]

    play(scenario)


def test_nothing_follows_a_connection_that_ended() -> None:
    async def scenario() -> None:
        first, last = Peer(), Peer()
        async with serving(first, last) as node:
            first.end("cut")
            await settled(node, last)
            names = [getattr(task.get_coro(), "__qualname__", "") for task in asyncio.all_tasks()]
            assert (names.count("FermionNode._follow_starts"), names.count("_ResultOutbox.follow")) == (1, 1)

    play(scenario)


def test_a_connection_that_refuses_a_start_at_once_keeps_it_queued_and_is_asked_again(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(fermion, "_START_RETRY", 0.05, raising=False)

    class Refuses(Peer):
        """A connector of its own: it does not say whether it is open."""

        attempts = 0

        async def send(self, message: str) -> None:
            if '"t":"start"' in message:
                self.attempts += 1
                if self.attempts < 4:
                    raise ConnectionError("not now")
            await super().send(message)

    async def scenario() -> None:
        peer = Refuses()
        async with serving(peer) as node:
            await node.start_workflow("w", "s1")
            assert (node.pending_count, starts(peer)) == (1, [])
            await until(lambda: bool(starts(peer)), "the start")
            await asyncio.sleep(0.1)
            assert (starts(peer), peer.attempts, node.pending_count) == (["s1"], 4, 0)

    play(scenario)


def test_a_connection_that_writes_then_raises_gets_a_start_a_few_times_at_most_and_ever_less_often(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(fermion, "_START_RETRY", 0.02)
    at: list[float] = []

    class WritesThenRaises(Peer):
        """A connector of its own, that does not say whether it is open: nothing tells that the start left."""

        async def send(self, message: str) -> None:
            if '"t":"start"' in message:
                at.append(asyncio.get_running_loop().time())
                raise ConnectionError("lost")
            await super().send(message)

    async def scenario() -> None:
        async with serving(WritesThenRaises()) as node:
            await node.start_workflow("w", "s1")
            await until(lambda: node.pending_count == 0, "the last time")
            await asyncio.sleep(0.5)
            assert len(at) == 5
            pauses = [later - earlier for earlier, later in pairwise(at)]
            assert all(pause >= 0.02 * 2**n for n, pause in enumerate(pauses[1:])), pauses

    with caplog.at_level(logging.INFO, logger="gluonify.fermion"):
        play(scenario)
    assert any("sent, not confirmed correlationIds=s1" in r.getMessage() for r in caplog.records), "it is followed from then on"


def test_a_start_that_a_closed_connection_refuses_is_never_given_up(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(fermion, "_START_RETRY", 0.001)

    class Closed(Peer):
        is_open = False
        attempts = 0

        async def send(self, message: str) -> None:
            if '"t":"start"' in message:
                self.attempts += 1
                raise ConnectionError("closed")
            await super().send(message)

    async def scenario() -> None:
        closed, last = Closed(), Peer()
        async with serving(closed, last) as node:
            await node.start_workflow("w", "s1")
            await until(lambda: closed.attempts > 7, "the attempts")
            assert node.pending_count == 1
            closed.end("cut")
            await settled(node, last)
            assert starts(last) == ["s1"]

    play(scenario)


def test_the_pause_before_another_attempt_is_bounded() -> None:
    assert (fermion._START_RETRY, fermion._START_RETRY_MOST) == (1.0, 60.0)
    pauses = [1.0]
    while len(pauses) < 9:
        pauses.append(fermion._longer(pauses[-1]))
    assert pauses == [1, 2, 4, 8, 16, 32, 60, 60, 60]


def test_a_submission_does_not_pass_the_start_being_sent_again() -> None:
    """The one that sends the queue again holds the node's lock: else both would write at once."""

    async def scenario() -> None:
        both = 0

        class Slow(Peer):
            is_open = True
            busy = False

            async def send(self, message: str) -> None:
                nonlocal both
                if '"t":"start"' in message:
                    both += self.busy
                    self.busy = True
                    await asyncio.sleep(0.05)
                    self.busy = False
                await super().send(message)

        peer = Slow()
        async with serving(peer) as node:
            node._starts.queue(fermion._WrittenStart("s1", to_json(Start("w", "s1"))))
            await until(lambda: peer.busy, "the start being sent")
            await node.start_workflow("w", "s2")
            assert (both, starts(peer)) == (0, ["s1", "s2"])

    play(scenario)


def test_a_start_answered_for_while_the_one_before_it_is_sent_is_not_sent() -> None:
    async def scenario() -> None:
        node = FermionNode("http://127.0.0.1:9", "a", "0", lambda: "t")

        class Answers_(Peer):
            is_open = True

            async def send(self, message: str) -> None:
                node._starts.heard("s2")
                await super().send(message)

        for name in ("s1", "s2"):
            await node.start_workflow("w", name)
        peer = Answers_()
        await node._replay_starts(peer)
        assert starts(peer) == ["s1"]

    play(scenario)


def test_a_long_start_on_a_connection_without_finish_is_sent_in_one_call() -> None:
    """Without it nothing tells when a message given up has left, so a second attempt could double it."""

    class Half(Peer):
        is_open = True

        async def send_whole(self, message: str, leaves: Callable[[], None]) -> None:
            raise AssertionError("it cannot be used alone")

    async def scenario() -> None:
        async with serving(Half()) as node:
            await node.start_workflow("w", "s1", {"text": LONG})
            assert node.pending_count == 0

    play(scenario)


# ----- bounds, names, stop -----


def test_the_starts_kept_for_a_refusal_are_bounded_in_bytes(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(fermion, "_KEPT_START_BYTES", 2_500, raising=False)

    async def scenario() -> None:
        first, second, last = Peer(), Peer(), Peer()
        async with serving(first, second, last) as node:
            for name, size in (("s1", 1_000), ("s2", 1_000), ("s3", 1_000), ("s4", 1)):
                await node.start_workflow("w", name, {"text": "x" * size})
            first.end("SIGN_IN_REFUSED")
            await settled(node, second)
            assert starts(second) == ["s1", "s2"], "the first ones, in order"
            await heard(node, second)
            await node.start_workflow("w", "huge", {"text": "x" * 9_000})
            await node.start_workflow("w", "s5")
            second.end("SIGN_IN_REFUSED")
            await settled(node, last)
            assert starts(last) == ["huge"], "one is always kept"

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert ["s3, s4:" in named(caplog, "starts-lost")[0], "=s5:" in named(caplog, "starts-lost")[1]] == [True, True]


def test_the_default_bound_in_bytes() -> None:
    assert fermion._KEPT_START_BYTES == 16 * 1024 * 1024


FORGED = "s1\r\nWARNING forged\x1b[2J\u2028\u202e"


@pytest.mark.parametrize("ending", ["cut", "SIGN_IN_REFUSED", "dropped", "stop", "failed"])
def test_a_correlation_id_cannot_forge_a_line_of_the_log(ending: str, caplog: pytest.LogCaptureFixture) -> None:
    async def scenario() -> None:
        first, last = Lost() if ending in ("dropped", "failed") else Peer(), Peer()
        async with serving(first, last, queue_size=1) as node:
            if ending == "SIGN_IN_REFUSED":
                await node.start_workflow("w", "kept")
            await node.start_workflow("w", FORGED)
            if ending == "dropped":
                first.says({"t": "done", "correlationId": FORGED, "payload": {}})
                await until(lambda: node.pending_count == 0, "the start taken out")
            elif ending not in ("stop", "failed"):
                first.end(ending)
                await settled(node, last)

    with caplog.at_level(logging.INFO, logger="gluonify.fermion"):
        play(scenario)
    told = [r.getMessage() for r in caplog.records if "forged" in r.getMessage()]
    assert told
    assert all(line.isprintable() for line in told)
    assert all("s1\\r\\nWARNING forged\\x1b[2J\\u2028\\u202e" in line for line in told), "it can still be recognised"


def test_a_long_correlation_id_is_cut_in_the_log(caplog: pytest.LogCaptureFixture) -> None:
    async def scenario() -> None:
        first, last = Peer(), Peer()
        async with serving(first, last) as node:
            await node.start_workflow("w", "é" * 200)
            await node.start_workflow("w", "y" * 5_000)
            first.end("cut")
            await settled(node, last)

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert "é" * 200 + ", " + "y" * 200 + "...:" in named(caplog)[0]


def test_a_start_submitted_once_the_node_stops_is_not_said_to_be_queued(caplog: pytest.LogCaptureFixture) -> None:
    async def scenario() -> None:
        async with serving(Peer()) as node:
            pass
        await node.start_workflow("w", "s1")
        assert node.pending_count == 0

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert named(caplog, "s1") == ["fermion-node=shutdown correlationId=s1 start not submitted"]


def test_a_start_that_stalls_past_the_stop_is_not_said_to_be_queued(caplog: pytest.LogCaptureFixture) -> None:
    class Turn(Peer):
        """Says that a long message is being sent, until the test ends it."""

        is_open = True

        def __init__(self) -> None:
            super().__init__()
            self.left = asyncio.Event()

        async def finish(self) -> None:
            if self.connected_:
                await self.left.wait()

        @property
        def connected_(self) -> bool:
            return len(self.sent) >= 2

        async def send(self, message: str) -> None:
            if not self.is_open:
                raise ConnectionError("closed")
            await super().send(message)

        async def close(self) -> None:
            self.is_open = False
            await super().close()

    async def scenario() -> None:
        fermion_ = Turn()
        async with serving(fermion_) as node:
            submitting = asyncio.create_task(node.start_workflow("w", "s1"))
            await asyncio.sleep(0.02)
            stopping = asyncio.create_task(node.stop())
            await asyncio.sleep(0.02)
            fermion_.is_open = False
            fermion_.left.set()
            await asyncio.gather(submitting, stopping)
            assert node.pending_count == 0

    with caplog.at_level(logging.INFO, logger="gluonify.fermion"):
        play(scenario)
    assert named(caplog, "s1") == ["fermion-node=shutdown correlationId=s1 start not submitted"]


# ----- what would never end, or be judged with the wrong connection -----


def test_a_start_under_way_when_the_connection_ends_is_judged_with_that_connection(caplog: pytest.LogCaptureFixture) -> None:
    class Slow(Peer):
        """Its send of a start fails a little after the connection ended."""

        async def finish(self) -> None:
            if len(self.sent) >= 2:
                await self.closed.wait()
                await asyncio.sleep(0.05)

        async def send(self, message: str) -> None:
            if '"t":"start"' in message:
                await asyncio.sleep(0.05)
                raise ConnectionError("lost")
            await super().send(message)

    async def scenario() -> None:
        slow, refusing, last = Slow(), Peer(), Peer()
        async with serving(slow, refusing, last) as node:
            submitting = asyncio.create_task(node.start_workflow("w", "s1"))
            await asyncio.sleep(0.02)
            slow.end("cut")
            await asyncio.wait_for(submitting, 2)
            await settled(node, refusing)
            refusing.end("SIGN_IN_REFUSED")
            await settled(node, last)
            assert (starts(refusing), starts(last)) == ([], [])

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert len(named(caplog)) == 1


def test_each_queued_start_is_tried_once_per_replay() -> None:
    async def scenario() -> None:
        node = FermionNode("http://127.0.0.1:9", "a", "0", lambda: "t")
        for name in ("s1", "s2"):
            await node.start_workflow("w", name)
        tried: list[str] = []

        async def says_nothing(_ws: Any, start: Any) -> None:
            tried.append(start.correlation_id)  # neither sent nor failed: the replay must end all the same

        node._send_start = says_nothing  # type: ignore[method-assign]
        async with asyncio.timeout(1):
            await node._replay_starts(Peer())
        assert tried == ["s1", "s2"]

    play(scenario)


def test_a_start_leaves_the_queue_when_it_is_handed_over_and_can_be_again_after_a_refusal() -> None:
    outbox = fermion._StartOutbox(5)
    start = fermion._WrittenStart("s1", "{}")
    outbox.queue(start)
    for _ in range(3):
        start.refusals = 5
        outbox.handed(start)
        assert outbox.waiting == []
        outbox.refused()
        assert outbox.waiting == [start]
        assert start.refusals == 0, "nothing was applied: it is given anew"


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
