"""What the application is told of the starts whose outcome nobody knows, and of those submitted once the node is stopped."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Sequence
from typing import Any

import pytest
from test_fermion import links
from test_fermion_frames import play, until
from test_fermion_results import Peer, heard, serving, settled

from gluonify import fermion
from gluonify.fermion import FermionClientConfig, FermionNode, FermionStoppedError, Start

Told = list[tuple[list[str], bool]]


def listening(node: FermionNode) -> Told:
    told: Told = []
    node.on_start_unknown(lambda ids, may_have_started: told.append((list(ids), may_have_started)))
    return told


def starts(peer: Peer) -> list[str]:
    return [m.correlation_id for m in peer.sent if isinstance(m, Start)]


class Raises(Peer):
    """Its ``send`` of a start fails, and it does not say whether it is open: the start may have left."""

    async def send(self, message: str) -> None:
        if '"t":"start"' in message:
            raise ConnectionError("lost")
        await super().send(message)


class Closed(Raises):
    """It says that it is closed: a start cannot have left."""

    is_open = False


async def submit(node: FermionNode, *names: str) -> None:
    for name in names:
        await node.start_workflow("w", name)


@pytest.mark.parametrize("ending", ["cut", "close", "CONNECTION_ENDED", "UNHEARD_OF", None])
def test_the_starts_of_a_lost_connection_are_told_once_in_one_batch(ending: str | None) -> None:
    async def scenario() -> None:
        first, second, third = Peer(), Peer(), Peer()
        async with serving(first, second, third) as node:
            told = listening(node)
            await submit(node, "s1", "s2")
            assert told == []
            first.end(ending)
            await settled(node, second)
            assert told == [(["s1", "s2"], True)]
            second.end("cut")
            await settled(node, third)
        assert told == [(["s1", "s2"], True)], "nor at the stop"

    play(scenario)


def test_every_id_is_told_once_in_a_batch_however_many() -> None:
    async def scenario() -> None:
        first, last = Peer(), Peer()
        names = [f"s{n}" for n in range(130)]
        async with serving(first, last, queue_size=3) as node:
            told = listening(node)
            await submit(node, *names, "s0")
            first.end("cut")
            await settled(node, last)
            assert told == [(names, True)]

    play(scenario)


@pytest.mark.parametrize("said", ["done", "error", "command"])
def test_a_start_fermion_answered_for_is_not_told(said: str) -> None:
    async def scenario() -> None:
        first, last = Peer(), Peer()
        async with serving(first, last) as node:
            told = listening(node)
            await submit(node, "s1")
            first.says({"t": said, "correlationId": "s1", "message": "no", "action": "NONE", "payload": {}})
            await until(lambda: node._starts._names.count == 0, "the answer")
            first.end("cut")
            await settled(node, last)
            assert told == []

    play(scenario)


@pytest.mark.parametrize("peer", [Raises, Closed])
@pytest.mark.parametrize("said", ["done", "error"])
def test_a_start_whose_send_failed_and_that_is_answered_for_is_not_told(peer: type[Peer], said: str) -> None:
    async def scenario() -> None:
        first, last = peer(), Peer()
        async with serving(first, last) as node:
            told = listening(node)
            await submit(node, "s1")
            first.says({"t": said, "correlationId": "s1", "message": "refused", "payload": {}})
            await heard(node, first)
            first.end("cut")
            await settled(node, last)
            assert (told, starts(last), node.pending_count) == ([], [], 0)

    play(scenario)


def test_a_start_answered_for_during_its_send_is_not_told() -> None:
    class AnswersFirst(Peer):
        async def send(self, message: str) -> None:
            if '"t":"start"' in message:
                self.says({"t": "done", "correlationId": "s1", "payload": {}})
                await asyncio.sleep(0.02)
                raise ConnectionError("lost")
            await super().send(message)

    async def scenario() -> None:
        first, last = AnswersFirst(), Peer()
        async with serving(first, last) as node:
            told = listening(node)
            await submit(node, "s1")
            await heard(node, first)
            first.end("cut")
            await settled(node, last)
            assert told == []

    play(scenario)


def test_a_start_whose_send_failed_is_told_when_fermion_speaks_of_another_execution() -> None:
    """Fermion did not refuse the connection, so the node will not send it again; without this nobody would be told."""

    async def scenario() -> None:
        first, last = Raises(), Peer()
        async with serving(first, last) as node:
            told = listening(node)
            await submit(node, "s1")
            assert told == [], "a refused sign-in may still come: it would be sent again"
            await heard(node, first)
            assert told == [(["s1"], True)]
            await heard(node, first)
            first.end("cut")
            await settled(node, last)
        assert told == [(["s1"], True)]

    play(scenario)


def test_a_start_that_timed_out_is_told_at_the_end_of_its_connection() -> None:
    async def scenario() -> None:
        first, last = Peer(stalls=lambda frame: isinstance(frame, Start)), Peer()
        async with serving(first, last, config=FermionClientConfig(send_timeout=0.05)) as node:
            told = listening(node)
            await submit(node, "s1")
            first.end("cut")
            await settled(node, last)
            assert told == [(["s1"], True)]

    play(scenario)


@pytest.mark.parametrize("peer", [Peer, Raises])
def test_a_refused_sign_in_tells_only_the_starts_it_lost_which_did_not_start(peer: type[Peer]) -> None:
    async def scenario() -> None:
        first, last = peer(), Peer()
        async with serving(first, last, queue_size=2) as node:
            told = listening(node)
            await submit(node, "s1", "s2", "s3", "s4")
            first.end("SIGN_IN_REFUSED")
            await settled(node, last)
            assert (told, starts(last)) == ([(["s3", "s4"], False)], ["s1", "s2"])
            await heard(node, last)
        assert len(told) == 1

    play(scenario)


def test_the_callback_may_submit_again_what_did_not_start() -> None:
    async def scenario() -> None:
        first, last = Peer(), Peer()
        async with serving(first, last, queue_size=2) as node:

            async def again(ids: Sequence[str], may_have_started: bool) -> None:
                if not may_have_started:
                    for name in ids:
                        await node.start_workflow("w", name + "-again")

            await submit(node, "s1", "s2", "s3")
            node._starts._bound = 5  # room for it
            node.on_start_unknown(again)
            first.end("SIGN_IN_REFUSED")
            await settled(node, last)
            assert starts(last) == ["s1", "s2", "s3-again"]

    play(scenario)


@pytest.mark.parametrize("asynchronous", [True, False])
def test_an_exception_of_the_callback_is_logged_and_goes_no_further(asynchronous: bool, caplog: pytest.LogCaptureFixture) -> None:
    async def fails_later(ids: Sequence[str], may_have_started: bool) -> None:
        await asyncio.sleep(0)
        raise RuntimeError("mine")

    def fails(ids: Sequence[str], may_have_started: bool) -> None:
        raise RuntimeError("mine")

    async def scenario() -> None:
        first, last = Peer(), Peer()
        async with serving(first, last) as node:
            node.on_start_unknown(fails_later if asynchronous else fails)
            await submit(node, "s1")
            first.end("cut")
            await settled(node, last)
            await submit(node, "s2")
            assert starts(last) == ["s2"]

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    failed = [r for r in caplog.records if r.getMessage() == "fermion-node=callback failed"]
    assert len(failed) == 2, "the lost connection, then the stop"
    assert all(r.exc_info is not None for r in failed)


def test_an_asynchronous_callback_is_awaited_and_not_cut_short(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(fermion, "_UNREAD_TIMEOUT", 0.01)
    told: list[Sequence[str]] = []

    async def slow(ids: Sequence[str], may_have_started: bool) -> None:
        await asyncio.sleep(0.1)
        told.append(ids)

    class SpeaksUnread(Raises):
        """A second send fails first, so its last frames are read once the session is over."""

        async def send(self, message: str) -> None:
            if '"t":"start"' in message:
                self.speaks()
                self.closed.set()
            await super().send(message)

    async def scenario() -> None:
        first, second, last = Peer(), SpeaksUnread(), Peer()
        async with serving(first, second, last) as node:
            first.end("cut")
            await until(lambda: not node.connected, "the end")
            node.on_start_unknown(slow)
            await submit(node, "s1")
            await settled(node, last)
            assert [list(ids) for ids in told] == [["s1"]]

    play(scenario)


def test_the_callback_can_be_taken_away() -> None:
    async def scenario() -> None:
        first, last = Peer(), Peer()
        async with serving(first, last) as node:
            told = listening(node)
            node.on_start_unknown(None)
            await submit(node, "s1")
            first.end("cut")
            await settled(node, last)
            node.on_start_unknown(lambda *batch: told.append(batch))
        assert told == [], "what nobody listened to is not told later"

    play(scenario)


# ----- the stop -----


def test_a_stop_tells_what_was_sent_and_not_confirmed_then_what_never_left() -> None:
    async def scenario() -> None:
        first, closed = Peer(), Closed()
        async with serving(first, closed) as node:
            told = listening(node)
            await submit(node, "s1")
            await node.stop()
            await node.stop()
        assert told == [(["s1"], True)]

        async with serving(closed) as node:
            told = listening(node)
            await submit(node, "s2", "s3")
            await node.stop()
        assert told == [(["s2", "s3"], False)]

    play(scenario)


def test_a_stop_just_after_a_refused_sign_in_tells_that_nothing_started() -> None:
    async def scenario() -> None:
        peer = Peer()
        async with serving(peer, queue_size=1) as node:
            told = listening(node)
            await submit(node, "s1", "s2")
            node.on_error(lambda *_: node.stop())  # before the node has settled its starts
            peer.end("SIGN_IN_REFUSED")
            await until(lambda: len(told) == 2, "the two batches")
            assert told == [(["s2"], False), (["s1"], False)]

    play(scenario)


def test_a_start_given_up_by_its_caller_after_fermion_spoke_is_told() -> None:
    """Its send was under way when fermion spoke of another execution, and did not end well: it is no longer followed."""

    async def scenario() -> None:
        first, last = Peer(stalls=lambda frame: isinstance(frame, Start)), Peer()
        async with serving(first, last) as node:
            told = listening(node)
            submitting = asyncio.create_task(node.start_workflow("w", "s1"))
            await asyncio.sleep(0.02)
            await heard(node, first)
            assert told == []
            submitting.cancel()
            await asyncio.gather(submitting, return_exceptions=True)
            await heard(node, first)
            assert told == [(["s1"], True)]

    play(scenario)


def test_a_start_being_sent_when_fermion_spoke_and_the_node_stops_is_told_once() -> None:
    """Fermion spoke of another execution during its send, so it is no longer followed; the stop makes that send fail."""

    async def scenario() -> None:
        peer = Peer(stalls=lambda frame: isinstance(frame, Start))
        async with serving(peer) as node:
            told = listening(node)
            submitting = asyncio.create_task(node.start_workflow("w", "s1"))
            await asyncio.sleep(0.02)
            await heard(node, peer)
            await node.stop()
            assert told == [(["s1"], True)]
            submitting.cancel()
            await asyncio.gather(submitting, return_exceptions=True)
            await node.stop()
            assert told == [(["s1"], True)]

    play(scenario)


def test_an_id_is_not_told_both_ways_at_the_stop() -> None:
    async def scenario() -> None:
        peer = Peer()
        async with serving(peer) as node:
            told = listening(node)
            await submit(node, "s1")
            for name in ("s1", "s2"):
                node._starts.waiting.append(fermion._WrittenStart(name, "{}"))
        assert told == [(["s1"], True), (["s2"], False)]

    play(scenario)


def test_a_node_that_never_ran_tells_its_starts_when_it_is_stopped() -> None:
    async def scenario() -> None:
        node = FermionNode("http://127.0.0.1:9", "a", "0", lambda: "t")
        told = listening(node)
        await submit(node, "s1")
        await node.stop()
        assert told == [(["s1"], False)]

    play(scenario)


@pytest.mark.parametrize("when", ["connecting", "signing-in"])
def test_what_was_told_as_not_started_at_the_stop_is_not_sent_afterwards(when: str) -> None:
    async def scenario() -> None:
        go, reached = asyncio.Event(), asyncio.Event()

        class SlowSignIn(Peer):
            async def send(self, message: str) -> None:
                if when == "signing-in" and '"t":"hello"' in message:
                    reached.set()
                    await go.wait()
                await super().send(message)

        peer = SlowSignIn()

        class Slow:
            async def __aenter__(self) -> Peer:
                if when == "connecting":
                    reached.set()
                    await go.wait()
                return peer

            async def __aexit__(self, *_: Any) -> None:
                await peer.close()

        node = FermionNode("http://127.0.0.1:9", "a", "0", lambda: "t", connector=lambda _url: Slow())
        told = listening(node)
        await submit(node, "s1")
        running = asyncio.create_task(node.run())
        await asyncio.wait_for(reached.wait(), 2)
        await node.stop()
        assert told == [(["s1"], False)]
        go.set()
        await asyncio.wait_for(running, 2)
        assert (starts(peer), node.connected) == ([], False)

    play(scenario)


def test_the_replay_sends_nothing_more_once_the_node_stops() -> None:
    async def scenario() -> None:
        node = FermionNode("http://127.0.0.1:9", "a", "0", lambda: "t")

        class Stops(Peer):
            async def send(self, message: str) -> None:
                await super().send(message)
                node._stop.set()

        await submit(node, "s1", "s2")
        peer = Stops()
        await node._replay_starts(peer)
        assert (starts(peer), node.pending_count) == (["s1"], 1)

    play(scenario)


@pytest.mark.parametrize("ran", [True, False])
def test_a_start_submitted_after_the_stop_raises(ran: bool) -> None:
    async def scenario() -> None:
        node = FermionNode("http://127.0.0.1:9", "a", "0", lambda: "t", connector=links(Peer()))
        told = listening(node)
        if ran:
            running = asyncio.create_task(node.run())
            await until(lambda: node.connected, "the connection")
        await node.stop()
        if ran:
            await asyncio.wait_for(running, 2)
        with pytest.raises(FermionStoppedError, match=r"the start of s1\\n was not sent: the node is stopped"):
            await node.start_workflow("w", "s1\n", {"text": "private"})
        await node.stop()
        assert (told, node.pending_count) == ([], 0), "the caller knows"

    play(scenario)


def test_a_start_submitted_during_the_stop_raises_although_the_connection_is_open() -> None:
    async def scenario() -> None:
        class SlowToClose(Peer):
            async def close(self) -> None:
                await asyncio.sleep(0.05)
                await super().close()

        peer = SlowToClose()
        async with serving(peer) as node:
            stopping = asyncio.create_task(node.stop())
            await asyncio.sleep(0.01)
            with pytest.raises(FermionStoppedError):
                await node.start_workflow("w", "s1")
            await stopping
        assert starts(peer) == []

    play(scenario)


def test_a_start_that_waited_for_its_turn_when_the_node_stopped_raises() -> None:
    """It had been submitted before the stop, and had not left: the caller is told, not the callback."""

    async def scenario() -> None:
        left = asyncio.Event()

        class Turn(Peer):
            async def finish(self) -> None:
                if len(self.sent) >= 2:
                    await left.wait()

        peer = Turn()
        async with serving(peer) as node:
            told = listening(node)
            submitting = [asyncio.create_task(node.start_workflow("w", name)) for name in ("s1", "s2")]
            await asyncio.sleep(0.02)
            stopping = asyncio.create_task(node.stop())
            await asyncio.sleep(0.02)
            left.set()
            outcomes = await asyncio.gather(*submitting, return_exceptions=True)
            await stopping
        assert [type(outcome) for outcome in outcomes] == [FermionStoppedError, FermionStoppedError]
        assert (starts(peer), told) == ([], [])

    play(scenario)


def test_a_start_submitted_after_the_stop_raises_without_waiting_for_its_turn() -> None:
    async def scenario() -> None:
        node = FermionNode("http://127.0.0.1:9", "a", "0", lambda: "t")
        await node.stop()
        async with node._lock:
            with pytest.raises(FermionStoppedError):
                await asyncio.wait_for(node.start_workflow("w", "s1"), 1)

    play(scenario)


def test_a_start_answered_for_during_its_send_is_not_told_at_the_stop() -> None:
    async def scenario() -> None:
        peer = Peer(stalls=lambda frame: isinstance(frame, Start))
        async with serving(peer) as node:
            told = listening(node)
            submitting = asyncio.create_task(node.start_workflow("w", "s1"))
            await asyncio.sleep(0.02)
            peer.says({"t": "done", "correlationId": "s1", "payload": {}})
            await until(lambda: node._starts._names.count == 0, "the answer")
            await node.stop()
            submitting.cancel()
            await asyncio.gather(submitting, return_exceptions=True)
        assert told == []

    play(scenario)


def test_the_exception_is_public_and_a_runtime_error() -> None:
    assert issubclass(FermionStoppedError, RuntimeError)
    assert {"FermionStoppedError", "FermionQueueFullError"} <= set(fermion.__all__)
