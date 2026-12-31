"""What becomes of a result: confirmed, sent again, sent alone, or given up, as in the Rust SDK."""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Any

import pytest
from test_fermion import Link, links
from test_fermion_frames import Answers, StrictServer, command, noise, play, running, until

from gluonify import fermion
from gluonify.fermion import Cancel, Command, Error, FermionClientConfig, FermionNode, Progress, Result, Start, from_json, to_json

INGRESS_LIMIT = 262_144
LONG = "x" * 60_000
PROBATION = 0.3


@pytest.fixture
def short_probation(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(fermion, "_PROBATION", PROBATION)
    monkeypatch.setattr(fermion, "_PROBATION_UNHEARD", PROBATION)


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> Clock:
    clock = Clock()
    monkeypatch.setattr(fermion, "_now", clock)
    return clock


def offline(**options: Any) -> FermionNode:
    return FermionNode("http://127.0.0.1:9", "a", "0", lambda: "t", **options)


def task(name: str, task_id: bool = True) -> Command:
    return Command(f"c-{name}", "g", "ANSWER", {}, "s", name if task_id else None)


def result(name: str, text: str = "", task_id: bool = True) -> Result:
    return Result.ok(task(name, task_id), {"text": text})


def names(link: Link) -> list[str]:
    return [m.correlation_id.removeprefix("c-") for m in link.sent if isinstance(m, Result)]


# ----- on real connections -----


@pytest.mark.usefixtures("short_probation")
def test_a_result_the_ingress_refuses_is_given_up_after_three_closes_and_the_node_serves_in_between() -> None:
    class Ingress(StrictServer):
        """Closes on a message over its limit, after it answered the ping that follows."""

        async def handler(self, connection: Any) -> None:
            self.connections.append(connection)
            async for raw in connection:
                self.messages.append(raw)
                if len(raw) > INGRESS_LIMIT:
                    await asyncio.sleep(0.05)
                    await connection.close(1009)

    class Sizes(Answers):
        async def handle(self, context: Any) -> dict[str, Any]:
            await super().handle(context)
            return {"text": "x" * context.command.payload["size"]}

    def ask(name: str, size: int) -> str:
        return to_json(Command(f"c-{name}", "g", "ANSWER", {"size": size}, "s", name))

    async def scenario() -> None:
        server = Ingress(None)
        handler = Sizes()
        async with server.listening() as url, running(url, handler) as node:
            await server.connections[0].send(ask("large", 300_000))
            await until(lambda: len(server.connections) == 2 and node.connected, "the second connection")
            await server.connections[-1].send(ask("small", 10))
            await until(lambda: any(r.error_kind for r in server.of(Result)), "the failure in its place")
            sent = server.of(Result)
            large = [r for r in sent if r.task_id == "large"]
            assert [r.success for r in large] == [True, True, True, False]
            assert (large[-1].error_kind, large[-1].payload) == ("RESULT_NOT_DELIVERABLE", {})
            assert large[-1].error == f"the result could not be delivered: {len(to_json(large[0]))} bytes"
            assert any(r.task_id == "small" and r.success for r in sent)
            await server.connections[-1].send(ask("large", 300_000))  # sent again: answered, not run again
            await until(lambda: len([r for r in server.of(Result) if r.error_kind]) == 2, "the answer")
            await asyncio.sleep(2 * PROBATION)
            assert (len(handler.commands), node.sessions, node.queued_result_count) == (2, 4, 0)

    play(scenario)


@pytest.mark.usefixtures("short_probation")
def test_a_long_result_whose_connection_is_cut_just_after_it_left_is_sent_again() -> None:
    async def scenario() -> None:
        server = StrictServer(None)
        async with server.listening() as url, running(url, Answers(noise(200_000))) as node:
            await server.connections[0].send(to_json(command()))
            await until(lambda: bool(server.of(Result)), "the result")
            server.connections[0].transport.abort()  # read here, but nothing says that fermion applied it
            await until(lambda: len(server.of(Result)) == 2, "the result again")
            assert node.sessions == 2
            assert node._results.unconfirmed == 1
            await until(lambda: node._results.unconfirmed == 0, "the confirmation")
            assert node._results.success_of("t-1") is not None
            assert len(server.of(Result)) == 2

    play(scenario)


@pytest.mark.usefixtures("short_probation")
def test_a_long_result_is_not_confirmed_while_its_ping_is_not_answered() -> None:
    async def scenario() -> None:
        server = StrictServer(None)
        async with server.listening() as url, running(url, Answers()) as node:
            peer = server.connections[0]
            peer.transport.pause_reading()
            await node._deliver(result("t-1", LONG))
            await asyncio.sleep(2 * PROBATION)
            assert not node._results._sent, "taken by the network, not by the peer"
            peer.transport.resume_reading()
            await until(lambda: node._results.unconfirmed == 1, "the answer")
            assert not node._results._sent, "answered, on probation"
            await until(lambda: node._results.unconfirmed == 0, "the end of the probation")
            assert len(node._results._sent) == 1

    play(scenario)


@pytest.mark.usefixtures("short_probation")
def test_a_long_result_given_up_that_still_arrives_is_not_sent_twice() -> None:
    async def scenario() -> None:
        server = StrictServer(None)
        config = FermionClientConfig(send_timeout=0.2)
        async with server.listening() as url, running(url, Answers(), config=config) as node:
            server.connections[0].transport.pause_reading()
            await node._deliver(result("t-1", noise(8_000_000)))
            assert node.queued_result_count == 1
            server.connections[0].transport.resume_reading()
            await until(lambda: node.queued_result_count == 0, "the answer")
            await until(lambda: len(node._results._sent) + node._results.unconfirmed == 0, "too large to be remembered")
            assert len(server.of(Result)) == 1

    play(scenario)


@pytest.mark.usefixtures("short_probation")
def test_a_long_start_is_neither_followed_by_a_ping_nor_sent_again() -> None:
    async def scenario() -> None:
        server = StrictServer(None)
        async with server.listening() as url, running(url, Answers()) as node:
            await node.start_workflow("w", "c-1", {"text": noise(70_000)})
            assert not node._ws.pending_pings
            await until(lambda: bool(server.of(Start)), "the start")
            server.connections[0].transport.abort()
            await until(lambda: node.sessions == 2 and node.connected, "the next connection")
            await asyncio.sleep(0.1)
            assert (len(server.of(Start)), node.pending_count) == (1, 0)

    play(scenario)


@pytest.mark.usefixtures("short_probation")
def test_a_refusal_that_comes_while_the_node_sends_is_read_after_the_send_failed() -> None:
    refusal = json.dumps({"t": "error", "message": "no", "code": "SIGN_IN_REFUSED"})
    errors: list[Any] = []

    async def scenario() -> None:
        class Refused(Link):
            async def send(self, message: str) -> None:
                if len(message) > len(LONG):
                    self.inbox.put_nowait("not json")
                    self.inbox.put_nowait(refusal)
                    self.closed.set()
                await super().send(message)

        first, second = Refused(), Link()
        node = offline(reconnect_interval=0.01, connector=links(first, second))
        node.on_error(lambda *error: errors.append(error))
        await node._deliver(result("t-1", LONG))
        running_node = asyncio.create_task(node.run())
        await until(lambda: names(second) == ["t-1"], "the result on the next connection")
        entry = node._results._answer("t-1")
        assert entry is not None
        assert (entry.closes, entry.cuts, entry.suspect) == (0, 0, False)
        assert errors == [(None, "no")]
        await node.stop()
        await running_node

    play(scenario)


def test_the_node_closes_a_connection_fermion_ended_without_closing_it() -> None:
    async def scenario() -> None:
        server = StrictServer(None)
        errors: list[Any] = []
        async with server.listening() as url, running(url, Answers()) as node:
            node.on_error(lambda *error: errors.append(error))
            await server.connections[0].send(to_json(Error(None, "refused")))
            await until(lambda: node.sessions == 2, "the next connection")
            assert errors == [(None, "refused")]

    play(scenario)


def test_a_stop_names_the_long_results_that_are_not_confirmed(caplog: pytest.LogCaptureFixture) -> None:
    async def scenario() -> None:
        server = StrictServer(None)
        async with server.listening() as url, running(url, Answers()) as node:
            await node._deliver(result("t-1", LONG))
            await until(lambda: node._results.unconfirmed == 1, "the answer")

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert "fermion-node=shutdown node=a-0 results=1 sent, not confirmed" in [r.getMessage() for r in caplog.records]


# ----- the outbox -----


def test_a_suspect_leaves_alone_after_the_others_and_the_next_one_once_it_is_confirmed(clock: Clock) -> None:
    async def scenario() -> None:
        node = offline()
        outbox, link = node._results, Link()
        node._ws = link
        for name in ("one", "two"):
            await node._deliver(result(name, LONG))
        node._ws = None
        await outbox.ended(None, True)
        assert [(e.suspect, e.closes) for e in outbox._waiting] == [(True, 0), (True, 0)], "of two, none is accused"
        await node._deliver(result("three", LONG))
        await node._deliver(result("short"))
        second = node._ws = Link()
        await outbox.replay(second)
        assert names(second) == ["short", "three"]
        await outbox.replay_suspects(second)
        assert names(second) == ["short", "three"], "held back behind the long one"
        assert outbox._delay() == fermion._PROBATION_UNHEARD
        clock.now += fermion._PROBATION_UNHEARD
        assert outbox._delay() == 0
        await outbox.replay_suspects(second)
        await node._deliver(result("four", LONG))
        assert names(second) == ["short", "three", "one"], "alone: neither the other suspect nor a new one beside it"
        clock.now += fermion._PROBATION_UNHEARD
        await outbox.replay(second)
        assert names(second)[3:] == ["four"]

    play(scenario)


def test_a_suspect_does_not_give_way_for_ever(clock: Clock) -> None:
    async def scenario() -> None:
        node = offline()
        outbox = node._results
        link = node._ws = Link()
        outbox.accept()
        await node._deliver(result("n0", LONG))
        suspect = fermion._Queued.of(result("suspect", LONG))
        suspect.suspect = True
        outbox._waiting.push(suspect)
        for n in range(1, 20):  # one every 9 s: the one before is never confirmed yet
            await node._deliver(result(f"n{n}", LONG))
            clock.now += 9
        sent = names(link)
        assert sent[: sent.index("suspect")] == [f"n{n}" for n in range(8)], "sent after a minute"

    play(scenario)


@pytest.mark.parametrize(("closed", "losses"), [(True, 3), (False, 10)])
def test_a_long_result_is_given_up_at_its_last_loss_and_a_short_one_never(clock: Clock, closed: bool, losses: int) -> None:
    async def scenario() -> None:
        node = offline()
        outbox = node._results
        failed = Result.failure(task("failed"), LONG)
        await node._deliver(failed)
        for n in range(losses):
            assert outbox.success_of("failed") is None, f"still the task's own failure at loss {n}"
            await outbox.replay(Link())
            await outbox.replay_suspects(Link())
            clock.now += 1
            await outbox.ended(None, closed)
        given_up = outbox.success_of("failed")
        assert given_up is not None
        read = from_json(given_up)
        assert isinstance(read, Result)
        assert (read.error_kind, read.step_id, read.global_transaction_id) == ("RESULT_NOT_DELIVERABLE", "s", "g")
        broken = Link()
        await broken.close()
        for _ in range(12):
            with pytest.raises(ConnectionError):
                await outbox.replay(broken)
            await outbox.ended(None, closed)
        assert outbox.success_of("failed") == given_up

    play(scenario)


def test_losses_do_not_add_up_when_far_apart_or_after_a_confirmation(clock: Clock) -> None:
    async def lose(node: FermionNode) -> None:
        await node._results.replay(Link())
        await node._results.replay_suspects(Link())
        await node._results.ended(None, True)

    async def scenario() -> None:
        node = offline()
        await node._deliver(result("t-1", LONG))
        for _ in range(5):
            await lose(node)
            clock.now += fermion._LOSSES_APART + 1
        assert next(iter(node._results._waiting)).closes == 1
        await lose(node)
        link = node._ws = Link()
        await node._results.replay_suspects(link)
        clock.now += fermion._PROBATION_UNHEARD
        assert node._results.unconfirmed == 0
        await node._results.answer("t-1")  # remembered: sent again
        assert names(link) == ["t-1", "t-1"]
        assert [e.closes for e in node._results._unconfirmed] == [0]
        await node._results.answer("t-1")  # on its way
        assert len(link.sent) == 2

    play(scenario)


def test_a_close_soon_after_a_long_event_counts_as_a_cut(clock: Clock) -> None:
    async def scenario() -> None:
        node = offline()
        node._ws = Link()
        await node._deliver(result("t-1", LONG))
        assert await node._send_progress(Progress.of(task("t-1"), None, {"log": LONG}))
        await node._results.ended(None, True)
        entry = next(iter(node._results._waiting))
        assert (entry.closes, entry.cuts) == (0, 1)

    play(scenario)


CODES: list[tuple[dict[str, Any], bool, list[str], tuple[int, bool]]] = [
    # the code, whether fermion spoke before, the short results sent again, the losses of the long one and whether it is suspect
    ({"code": "SIGN_IN_REFUSED"}, False, ["short", "bare", "failed"], (0, False)),
    ({"code": "CONNECTION_ENDED"}, False, ["short", "failed"], (1, True)),
    ({"code": "CONNECTION_ENDED"}, True, [], (1, True)),
    *(
        (code, spoke, [] if spoke else ["short", "bare", "failed"], (1, True) if spoke else (0, False))
        for code in ({}, {"code": None}, {"code": 401}, {"code": ["SIGN_IN_REFUSED"]}, {"code": {}}, {"code": "sign_in_refused"})
        for spoke in (False, True)
    ),
]


@pytest.mark.parametrize(("code", "spoke", "again", "losses"), CODES)
def test_the_code_of_the_last_error_decides_what_is_sent_again(
    code: dict[str, Any], spoke: bool, again: list[str], losses: tuple[int, bool]
) -> None:
    async def scenario() -> None:
        node = offline()
        node._ws = Link()
        for sent in (result("long", LONG), result("short"), result("bare", task_id=False), Result.failure(task("failed"), "no")):
            await node._deliver(sent)
        if spoke:
            await node._heed(to_json(Error("c-other", "workflow inactive")))
        assert await node._heed(json.dumps({"t": "error", "message": "bye", **code})) is None
        await node._results.ended(node._ending, True)
        waiting = list(node._results._waiting)
        assert [e.correlation_id.removeprefix("c-") for e in waiting if not e.long] == again
        assert [(e.closes + e.cuts, e.suspect) for e in waiting if e.long] == [losses]

    play(scenario)


def test_the_code_is_not_shown_by_the_error_message() -> None:
    read = from_json('{"t":"error","message":"no","code":"SIGN_IN_REFUSED"}')
    assert read == Error(None, "no")
    assert "code" not in to_json(read)


def test_a_failure_sent_before_fermion_spoke_is_named_when_the_connection_just_ends(caplog: pytest.LogCaptureFixture) -> None:
    async def scenario() -> None:
        node = offline()
        node._ws = Link()
        await node._deliver(Result.failure(task("failed"), "private"))
        await node._deliver(result("ok"))
        await node._results.ended(None, False)
        assert not node._results._waiting
        assert node._results.success_of("ok") is not None

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    lines = [r.getMessage() for r in caplog.records if "result-unknown" in r.getMessage()]
    assert len(lines) == 1
    assert "taskId=failed" in lines[0]
    assert "private" not in lines[0]


def test_what_is_kept_beside_the_queue_is_bounded(monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    monkeypatch.setattr(fermion, "_REMEMBERED_COUNT", 1)

    async def scenario() -> None:
        node = offline(config=FermionClientConfig(result_queue_size=1))
        node._ws = Link()
        for name in ("one", "two"):
            await node._deliver(result(name, LONG))
        assert [e.task_id for e in node._results._unconfirmed] == ["two"], "the oldest is taken for delivered"
        assert node._results.success_of("one") is not None
        for name in ("three", "four"):
            await node._deliver(Result.failure(task(name), "no"))
        assert [e.task_id for e in node._results._early] == ["four"]

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert ["taskId=three" in r.getMessage() for r in caplog.records] == [True]


def test_a_cancel_drops_a_long_result_that_is_not_confirmed() -> None:
    async def scenario() -> None:
        node = offline()
        node._ws = Link()
        await node._deliver(result("t-1", LONG))
        node._results.cancel(Cancel("c-t-1", "s", "ANSWER", "deleted", False, "t-1"))
        await node._results.ended(None, True)
        assert not node._results._waiting

    play(scenario)


@pytest.mark.usefixtures("short_probation")
def test_the_results_held_back_follow_on_a_quiet_connection() -> None:
    async def scenario() -> None:
        link = Link()
        node = offline(connector=links(link))
        for name in ("one", "two", "three"):
            await node._deliver(result(name, LONG))
        for entry in node._results._waiting:
            entry.suspect = True
        session = asyncio.create_task(node.run())
        await until(lambda: names(link) == ["one"], "the first")
        await asyncio.sleep(PROBATION / 2)
        assert names(link) == ["one"], "alone"
        await until(lambda: names(link) == ["one", "two", "three"], "the others, one after the other")
        await node.stop()
        await session

    play(scenario)


@pytest.mark.usefixtures("short_probation")
def test_a_result_held_back_that_the_connection_ends_on_has_one_more_loss() -> None:
    async def scenario() -> None:
        first = Link(stalls=lambda frame: isinstance(frame, Result) and frame.task_id == "two")
        second = Link()
        node = offline(connector=links(first, second), reconnect_interval=0.01)
        for name in ("one", "two"):
            await node._deliver(result(name, LONG))
        for entry in node._results._waiting:
            entry.suspect = True
        session = asyncio.create_task(node.run())
        await until(lambda: len(node._results._waiting) == 1 and names(first) == ["one"], "the first is sent")
        await until(lambda: node._results._lock.locked(), "the second is on its way")
        await first.close()
        await until(lambda: names(second) == ["two"], "the second, on the next connection")
        assert [e.cuts for e in node._results._unconfirmed] == [1]
        await node.stop()
        await session

    play(scenario)


@pytest.mark.usefixtures("short_probation")
def test_a_short_result_whose_send_stalled_is_tried_again_on_the_same_connection() -> None:
    async def scenario() -> None:
        tries: list[Any] = []

        def stalls(frame: Any) -> bool:
            if isinstance(frame, Result):
                tries.append(frame)
            return isinstance(frame, Result) and len(tries) < 3

        link = Link(stalls=stalls)
        node = offline(connector=links(link), config=FermionClientConfig(send_timeout=0.05))
        session = asyncio.create_task(node.run())
        await until(lambda: node.connected, "the connection")
        await node._deliver(result("t-1"))
        assert node.queued_result_count == 1
        await until(lambda: names(link) == ["t-1"], "the result")
        assert node.queued_result_count == 0
        await node.stop()
        await session

    play(scenario)
