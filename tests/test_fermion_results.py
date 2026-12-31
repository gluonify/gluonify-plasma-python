"""What becomes of a result: confirmed, sent again, sent alone, or given up, as in the Rust SDK.

The tests look at what a peer receives, at the log and at the counters of the node, never at what it keeps inside: they can be run
against another version of the kit."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from typing import Any

import pytest
from test_fermion import Link, links
from test_fermion_frames import Answers, StrictServer, command, noise, play, running, until

from gluonify import fermion
from gluonify.fermion import Command, Error, FermionClientConfig, FermionNode, Result, SkillHandler, Start, from_json, to_json

INGRESS_LIMIT = 262_144
LONG = "x" * 60_000
PROBATION = 0.2
UNHEARD = 0.4


@pytest.fixture(autouse=True)
def short_delays(monkeypatch: pytest.MonkeyPatch) -> None:
    for name, value in (("_PROBATION", PROBATION), ("_PROBATION_UNHEARD", UNHEARD)):
        monkeypatch.setattr(fermion, name, value, raising=False)


class Peer(Link):
    """The far end of one connection: ends it by a close of its own or by a cut, at once or on a long result."""

    def __init__(self, on_long: str | None = None, stalls: Callable[[Any], bool] = lambda _frame: False) -> None:
        super().__init__(stalls)
        self.closed_by_peer = False
        self.on_long = on_long

    def end(self, how: str | None) -> None:
        """``close``, ``cut``, or the ``code`` (``None``: none) of an ``error`` without ``correlationId``."""
        if how in ("close", "cut"):
            self.closed_by_peer = how == "close"
            self.closed.set()
        else:
            self.says({"t": "error", "message": "bye"} | ({} if how is None else {"code": how}))

    def says(self, frame: dict[str, Any]) -> None:
        self.inbox.put_nowait(json.dumps(frame))

    def speaks(self) -> None:
        """Something about another execution: the connection was not refused."""
        self.says({"t": "error", "correlationId": "c-other", "message": "workflow inactive"})

    async def send(self, message: str) -> None:
        await super().send(message)
        if self.on_long is not None and '"t":"result"' in message and len(message) > len(LONG):
            self.end(self.on_long)

    @property
    def results(self) -> list[Result]:
        return [m for m in self.sent if isinstance(m, Result)]

    @property
    def names(self) -> list[str]:
        return [r.correlation_id.removeprefix("c-") for r in self.results]


@asynccontextmanager
async def serving(*peers: Peer, handlers: tuple[SkillHandler, ...] = (), **options: Any) -> AsyncIterator[FermionNode]:
    """A node that meets ``peers`` one after the other."""
    settings = {"reconnect_interval": 0.01, "heartbeat_interval": 0, **options}
    node = FermionNode("http://127.0.0.1:9", "a", "0", lambda: "t", handlers, connector=links(*peers), **settings)
    session = asyncio.create_task(node.run())
    try:
        await until(lambda: node.connected, "the connection")
        yield node
    finally:
        await node.stop()
        await asyncio.wait_for(session, 5)


def task(name: str, task_id: bool = True) -> Command:
    return Command(f"c-{name}", "g", "ANSWER", {}, "s", name if task_id else None)


def result(name: str, text: str = "", task_id: bool = True) -> Result:
    return Result.ok(task(name, task_id), {"text": text})


def failure(name: str, kind: str | None = None, text: str = "no", task_id: bool = True) -> Result:
    return Result.failure(task(name, task_id), text, kind)


async def heard(node: FermionNode, peer: Peer) -> None:
    """Fermion speaks, and the node reads it."""
    read: list[Any] = []
    node.on_error(lambda *error: read.append(error))
    peer.speaks()
    await until(lambda: bool(read), "the frame of the peer")


async def settled(node: FermionNode, peer: Peer) -> None:
    """The next connection is there, and what had to be sent at once on it was."""
    await until(lambda: node._ws is peer, "the next connection")
    await asyncio.sleep(0.05)


def lines(caplog: pytest.LogCaptureFixture, name: str) -> list[str]:
    """The warnings that name the result."""
    return [
        r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING and f"correlationId=c-{name} " in r.getMessage()
    ]


# ----- on real connections -----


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


def test_a_long_result_whose_connection_is_cut_just_after_it_left_is_sent_again() -> None:
    async def scenario() -> None:
        server = StrictServer(None)
        handler = Answers(noise(200_000))
        async with server.listening() as url, running(url, handler) as node:
            await server.connections[0].send(to_json(command()))
            for cuts in range(1, 5):  # a cut is not a refusal: it is not given up after three
                await until(lambda n=cuts: len(server.of(Result)) == n, f"the result, {cuts} times")
                server.connections[-1].transport.abort()  # read here, but nothing says that fermion applied it
            await until(lambda: len(server.of(Result)) == 5, "the result again")
            assert all(r.success for r in server.of(Result))
            assert node.sessions == 5
            await asyncio.sleep(1.5 * UNHEARD)  # confirmed
            server.connections[-1].transport.abort()
            await until(lambda: node.sessions == 6 and node.connected, "the next connection")
            await asyncio.sleep(0.1)
            assert len(server.of(Result)) == 5, "delivered: not sent again by itself"
            await server.connections[-1].send(to_json(command()))
            await until(lambda: len(server.of(Result)) == 6, "the answer to a resend")
            assert len(handler.commands) == 1

    play(scenario)


def test_a_long_result_does_not_count_as_delivered_while_its_ping_is_not_answered() -> None:
    async def scenario() -> None:
        server = StrictServer(None)
        async with server.listening() as url, running(url, Answers()) as node:
            peer = server.connections[0]
            peer.transport.pause_reading()
            await node._deliver(result("t-1", LONG))  # taken by the network, not by the peer
            await asyncio.sleep(1.5 * UNHEARD)
            peer.transport.abort()
            await until(lambda: len(server.of(Result)) == 1, "the result on the next connection")

    play(scenario)


def test_a_long_result_given_up_that_still_arrives_is_not_sent_twice() -> None:
    async def scenario() -> None:
        server = StrictServer(None)
        async with server.listening() as url, running(url, Answers(), config=FermionClientConfig(send_timeout=0.2)) as node:
            server.connections[0].transport.pause_reading()
            await node._deliver(result("t-1", noise(8_000_000)))
            assert node.queued_result_count == 1
            server.connections[0].transport.resume_reading()
            await until(lambda: len(server.of(Result)) == 1, "the rest of it")
            await node._deliver(result("t-2"))
            await until(lambda: server.of(Result)[-1].task_id == "t-2", "the next result")
            assert [r.task_id for r in server.of(Result)] == ["t-1", "t-2"]
            assert node.queued_result_count == 0

    play(scenario)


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
            await until(lambda: bool(server.of(Result)), "the result")

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert "fermion-node=shutdown node=a-0 results=1 sent, not confirmed" in [r.getMessage() for r in caplog.records]


# ----- the order, and who is accused -----


def test_the_results_a_connection_ended_on_leave_last_and_one_at_a_time() -> None:
    async def scenario() -> None:
        first, second = Peer(), Peer()
        async with serving(first, second) as node:
            for name in ("one", "two"):
                await node._deliver(result(name, LONG))
            first.end("close")
            await until(lambda: not node.connected, "the end")
            await node._deliver(result("three", LONG))
            await node._deliver(result("short"))
            await settled(node, second)
            assert second.names == ["short", "three"], "the two are held back behind the long one"
            await until(lambda: len(second.names) == 3, "the first of the two")
            await node._deliver(result("four", LONG))
            await asyncio.sleep(PROBATION / 2)
            assert second.names == ["short", "three", "one"], "alone: neither the other nor a new one beside it"
            await until(lambda: len(second.names) == 5, "the others")
            assert sorted(second.names[3:]) == ["four", "two"]
            assert all(r.success for r in second.results), "of two, none was accused"

    play(scenario)


def test_a_result_held_back_does_not_give_way_for_ever(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(fermion, "_PATIENCE", 1.0, raising=False)

    async def scenario() -> None:
        first, second = Peer("close"), Peer()
        async with serving(first, second) as node:
            await node._deliver(result("held", LONG))
            await until(lambda: not node.connected, "the end")
            await node._deliver(result("n0", LONG))
            await settled(node, second)
            assert second.names == ["n0"]
            for n in range(1, 40):  # the one before is never confirmed yet
                await node._deliver(result(f"n{n}", LONG))
                await asyncio.sleep(PROBATION / 2)
                if "held" in second.names:
                    break
            assert "held" in second.names
            assert second.names.index("held") > 5, "it gives way at first"

    play(scenario)


@pytest.mark.parametrize(("how", "losses"), [("close", 3), ("cut", 10), ("CONNECTION_ENDED", 10)])
def test_a_long_result_is_given_up_at_its_last_loss(how: str, losses: int) -> None:
    async def scenario() -> None:
        ending, last = [Peer(how) for _ in range(losses)], Peer()
        async with serving(*ending, last) as node:
            await node._deliver(failure("failed", text=LONG))
            await until(lambda: bool(last.names), "the last connection")
            assert [p.names for p in ending] == [["failed"]] * losses
            assert {r.error for p in ending for r in p.results} == {LONG}
            given_up = last.results[0]
            assert (given_up.error_kind, given_up.step_id, given_up.global_transaction_id, given_up.task_id) == (
                "RESULT_NOT_DELIVERABLE",
                "s",
                "g",
                "failed",
            )

    play(scenario)


def test_a_short_result_is_never_given_up() -> None:
    async def scenario() -> None:
        ending = [Peer(stalls=lambda frame: isinstance(frame, Result)) for _ in range(12)]
        last = Peer()
        for peer in ending:
            peer.closed_by_peer = True
        async with serving(*ending, last, config=FermionClientConfig(send_timeout=0.02)) as node:
            ending[0].end("cut")
            await until(lambda: not node.connected, "the end")
            await node._deliver(failure("failed"))
            await until(lambda: bool(last.names), "the last connection")
            assert last.results == [failure("failed")]

    play(scenario)


def test_a_connection_fermion_ends_without_a_known_code_is_a_cut_even_when_it_closes_it_too() -> None:
    class Ends(Peer):
        def end(self, how: str | None) -> None:
            self.speaks()
            super().end(how)
            self.closed_by_peer = True

    async def scenario() -> None:
        ending, last = [Ends("UNHEARD_OF") for _ in range(5)], Peer()
        async with serving(*ending, last) as node:
            await node._deliver(result("t-1", LONG))
            await until(lambda: bool(last.names), "the last connection")
            assert last.results[0].success, "five cuts, not three refusals"

    play(scenario)


def test_losses_far_apart_do_not_add_up(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(fermion, "_LOSSES_APART", 0.05, raising=False)

    async def scenario() -> None:
        ending, last = [Peer("close") for _ in range(5)], Peer()
        async with serving(*ending, last, reconnect_interval=0.1) as node:
            await node._deliver(result("t-1", LONG))
            await until(lambda: bool(last.names), "the last connection")
            assert last.results[0].success

    play(scenario)


def test_the_losses_are_forgotten_once_a_result_is_confirmed() -> None:
    async def scenario() -> None:
        handler = Answers(LONG)
        peers = [Peer("close"), Peer("close"), Peer(), Peer("close"), Peer("close"), Peer()]
        async with serving(*peers, handlers=(handler,)) as node:
            again = {"t": "command", "correlationId": "c-1", "action": "ANSWER", "stepId": "s", "taskId": "1", "payload": {}}
            peers[0].says(again)
            await until(lambda: peers[2].names == ["1"], "the third connection")
            await asyncio.sleep(1.5 * UNHEARD)  # confirmed
            peers[2].on_long = "close"
            peers[2].says(again)  # answered with the same result, on which this connection and two more end
            await until(lambda: bool(peers[4].names), "the fifth connection")
            assert [r.success for p in peers[:5] for r in p.results] == [True] * 6
            await until(lambda: bool(peers[5].names), "the last connection")
            assert (peers[5].results[0].error_kind, len(handler.commands)) == ("RESULT_NOT_DELIVERABLE", 1)
            assert node.queued_result_count == 0

    play(scenario)


def test_a_close_soon_after_a_long_event_or_start_counts_as_a_cut() -> None:
    async def scenario() -> None:
        ending, last = [Peer() for _ in range(4)], Peer()
        async with serving(*ending, last) as node:
            await node._deliver(result("t-1", LONG))
            for n, peer in enumerate(ending):
                await until(lambda p=peer: p.names == ["t-1"], f"connection {n}")
                if n % 2:
                    await node._send_progress(fermion.Progress.of(task("t-1"), None, {"log": LONG}))
                else:
                    await node.start_workflow("w", "c-1", {"text": LONG})
                peer.end("close")
            await until(lambda: bool(last.names), "the last connection")
            assert last.results[0].success, "four closes, none of them its own for sure"

    play(scenario)


def test_a_cancel_drops_a_long_result_that_is_not_confirmed() -> None:
    async def scenario() -> None:
        first, second = Peer(), Peer()
        async with serving(first, second) as node:
            await node._deliver(result("t-1", LONG))
            first.says(
                {"t": "cancel", "correlationId": "c-t-1", "stepId": "s", "action": "ANSWER", "reason": "x", "taskId": "t-1"}
            )
            await until(lambda: len(first.results) == 2, "the acknowledgement")
            await node._deliver(result("t-2", LONG))
            first.end("cut")
            await settled(node, second)
            assert second.names == ["t-2"]

    play(scenario)


def test_a_result_held_back_that_the_connection_ends_on_has_one_more_loss(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(fermion, "_LOSSES", 1, raising=False)

    async def scenario() -> None:
        first = Peer()
        second = Peer(stalls=lambda frame: isinstance(frame, Result) and frame.task_id == "two")
        third = Peer()
        async with serving(first, second, third) as node:
            for name in ("one", "two"):
                await node._deliver(result(name, LONG))
            first.end("cut")  # of two, none is accused
            await until(lambda: second.names == ["one"], "the first")
            await asyncio.sleep(1.5 * UNHEARD)  # the second is on its way, and stalls
            second.end("cut")
            await until(lambda: bool(third.names), "the next connection")
            assert [(r.task_id, r.error_kind) for r in third.results] == [("two", "RESULT_NOT_DELIVERABLE")]

    play(scenario)


# ----- the last word of fermion -----

NO_CODE: list[dict[str, Any]] = [{}, {"code": None}]
UNKNOWN_CODES: list[dict[str, Any]] = [
    {"code": 401},
    {"code": ["SIGN_IN_REFUSED"]},
    {"code": {}},
    {"code": "sign_in_refused"},
]


@pytest.mark.parametrize("code", [*NO_CODE, *UNKNOWN_CODES])
@pytest.mark.parametrize("spoke", [True, False])
def test_an_unknown_code_is_never_read_as_a_refusal(code: dict[str, Any], spoke: bool, caplog: pytest.LogCaptureFixture) -> None:
    """Without a code and with nothing said before, it is most often one (an older fermion): only then may a busy leave again."""
    all_again = code in NO_CODE and not spoke

    async def scenario() -> None:
        first, second = Peer(), Peer()
        async with serving(first, second) as node:
            for sent in (
                result("long", LONG),
                result("long-bare", LONG, task_id=False),
                failure("guarded", fermion.BUSY, LONG),
                result("short"),
                result("bare", task_id=False),
                failure("failed"),
                failure("failed-bare", task_id=False),
                failure("busy", fermion.BUSY),
            ):
                await node._deliver(sent)
            if spoke:
                await heard(node, first)
            first.says({"t": "error", "message": "bye", **code})
            await settled(node, second)
            await until(lambda: "long" in second.names, "the long one")
            await heard(node, second)
            if all_again:
                assert second.names[:6] == ["short", "bare", "failed", "failed-bare", "busy", "long"]
            else:
                assert second.names[:3] == ["short", "failed", "long"]
                assert not {"bare", "failed-bare", "busy", "guarded"} & set(second.names)
            await asyncio.sleep(1.5 * UNHEARD)
            assert ("long-bare" in second.names) == (all_again or spoke), "a cut: also without a taskId (an older fermion)"

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    named = [n for n in ("bare", "failed-bare", "long-bare", "guarded", "busy", "short", "failed", "long") if lines(caplog, n)]
    if all_again:
        assert named == []
    else:
        assert named == ["bare", "failed-bare", *([] if spoke else ["long-bare"]), "guarded", "busy"]


def test_a_refused_sign_in_counts_no_loss_and_everything_is_sent_again() -> None:
    async def scenario() -> None:
        refusing, last = [Peer("SIGN_IN_REFUSED") for _ in range(12)], Peer()
        async with serving(*refusing, last) as node:
            await node._deliver(result("long", LONG))
            await until(lambda: bool(last.names), "the last connection")
            assert last.results[0].success

    play(scenario)


def test_a_refusal_that_comes_while_the_node_sends_is_read_after_the_send_failed() -> None:
    errors: list[Any] = []

    async def scenario() -> None:
        class Refused(Peer):
            async def send(self, message: str) -> None:
                if len(message) > len(LONG):
                    self.inbox.put_nowait("not json")
                    self.end("SIGN_IN_REFUSED")
                    self.end("close")
                await super().send(message)

        refusing, last = [Refused() for _ in range(4)], Peer()
        first = Peer()
        async with serving(first, *refusing, last) as node:
            node.on_error(lambda *error: errors.append(error))
            first.end("cut")
            await until(lambda: not node.connected, "the end")
            await node._deliver(result("t-1", LONG))
            await until(lambda: bool(last.names), "the last connection")
            assert last.results[0].success, "closed four times, but refused: no loss"
            assert errors == [(None, "bye")] * 4

    play(scenario)


def test_the_code_is_not_shown_by_the_error_message() -> None:
    read = from_json('{"t":"error","message":"no","code":"SIGN_IN_REFUSED"}')
    assert read == Error(None, "no")
    assert "code" not in to_json(read)


def test_a_failure_sent_before_fermion_spoke_is_named_when_the_connection_just_ends(caplog: pytest.LogCaptureFixture) -> None:
    async def scenario() -> None:
        first, second = Peer(), Peer()
        async with serving(first, second) as node:
            await node._deliver(failure("failed", text="private"))
            await node._deliver(result("ok"))
            first.end("cut")
            await settled(node, second)
            assert second.names == []

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert (len(lines(caplog, "failed")), lines(caplog, "ok")) == (1, [])
    assert "private" not in caplog.text


@pytest.mark.parametrize("ending", ["cut", "close"])
def test_a_short_failure_sent_just_before_a_plain_end_is_named_once_fermion_spoke(
    ending: str, caplog: pytest.LogCaptureFixture
) -> None:
    async def scenario() -> None:
        first, second = Peer(), Peer()
        async with serving(first, second) as node:
            await node._deliver(failure("long", text=LONG))
            await asyncio.sleep(1.5 * UNHEARD)  # the silent connection outlived it
            await heard(node, first)
            await node._deliver(failure("old"))
            await asyncio.sleep(1.5 * PROBATION)
            for sent in (failure("failed", text="private"), result("bare", task_id=False), result("ok")):
                await node._deliver(sent)
            first.end(ending)
            await settled(node, second)
            assert second.names == []

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert [len(lines(caplog, n)) for n in ("long", "old", "failed", "bare", "ok")] == [0, 0, 1, 1, 0]
    assert "private" not in caplog.text


def test_a_long_failure_a_silent_connection_outlived_is_not_named_when_fermion_spoke_just_before_a_cut(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def scenario() -> None:
        first, second = Peer(), Peer()
        async with serving(first, second) as node:
            await node._deliver(failure("long", text=LONG))
            await asyncio.sleep(1.5 * UNHEARD)
            await node._deliver(result("next"))  # the node looks at what is confirmed
            await heard(node, first)
            first.end("cut")
            await settled(node, second)
            assert second.names == []

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert lines(caplog, "long") == []


def test_a_refused_sign_in_is_one_even_once_fermion_spoke(caplog: pytest.LogCaptureFixture) -> None:
    async def scenario() -> None:
        first, second = Peer(), Peer()
        async with serving(first, second) as node:
            await heard(node, first)
            for sent in (result("bare", task_id=False), failure("busy", fermion.BUSY), failure("failed")):
                await node._deliver(sent)
            first.end("SIGN_IN_REFUSED")
            await settled(node, second)
            assert second.names == ["bare", "busy", "failed"], "nothing was applied"

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert [lines(caplog, n) for n in ("bare", "busy", "failed")] == [[], [], []]


def test_a_result_without_a_task_id_that_was_not_written_whole_is_sent_after_an_unknown_code(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def scenario() -> None:
        server = StrictServer(None)
        ended: list[Any] = []
        async with server.listening() as url, running(url, Answers(), config=FermionClientConfig(send_timeout=0.2)) as node:
            node.on_error(lambda *error: ended.append(error))
            peer = server.connections[0]
            peer.transport.pause_reading()
            await node._deliver(result("bare", noise(8_000_000), task_id=False))  # more than the network takes
            await peer.send(json.dumps({"t": "error", "message": "bye", "code": "UNHEARD_OF"}))
            await until(lambda: bool(ended), "the last word")
            peer.transport.abort()
            await until(lambda: bool(server.of(Result)), "the result on the next connection")
            assert (node.sessions, server.of(Result)[0].correlation_id) == (2, "c-bare")

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert [line for line in lines(caplog, "bare") if "result-unknown" in line] == []


def test_a_waiting_result_over_the_bound_once_the_connection_ended_is_dropped() -> None:
    async def scenario() -> None:
        first = Peer()
        async with serving(first, config=FermionClientConfig(result_queue_bytes=len(LONG))) as node:
            await node._deliver(result("t-1", LONG))
            first.end("cut")
            await until(lambda: node.dropped_result_count == 1, "the drop")
            assert node.queued_result_count == 0

    play(scenario)


# ----- busy and interrupted -----


@pytest.mark.parametrize("kind", [fermion.BUSY, fermion.INTERRUPTED])
@pytest.mark.parametrize("text", ["no", LONG], ids=["short", "long"])
@pytest.mark.parametrize(
    ("ending", "again"),
    [("CONNECTION_ENDED", False), ("SIGN_IN_REFUSED", True), ("UNHEARD_OF", False), (None, True)],
    ids=["ended", "refused", "unknown", "no-code"],
)
def test_a_busy_or_an_interrupted_is_named_and_not_sent_again_unless_the_sign_in_was_refused(
    kind: str, text: str, ending: str | None, again: bool, caplog: pytest.LogCaptureFixture
) -> None:
    async def scenario() -> None:
        outage, first, second = Peer(), Peer(), Peer()
        async with serving(outage, first, second, reconnect_interval=0.05) as node:
            outage.end("cut")
            await until(lambda: not node.connected, "the outage")
            await node._deliver(failure("guarded", kind, text))
            await node._deliver(failure("ordinary"))
            await until(lambda: len(first.names) == 2, "the results that waited")
            first.end(ending)
            await settled(node, second)
            assert "ordinary" in second.names, "fermion drops a second one by its taskId"
            assert ("guarded" in second.names) == again

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert len(lines(caplog, "guarded")) == (0 if again else 1)
    assert LONG not in caplog.text


@pytest.mark.parametrize("kind", [fermion.BUSY, fermion.INTERRUPTED])
@pytest.mark.parametrize("text", ["no", LONG], ids=["short", "long"])
@pytest.mark.parametrize("ending", ["cut", "close"])
@pytest.mark.parametrize("spoke", [True, False])
def test_a_busy_or_an_interrupted_is_named_and_not_sent_again_after_a_connection_that_ends_without_a_word(
    kind: str, text: str, ending: str, spoke: bool, caplog: pytest.LogCaptureFixture
) -> None:
    """Fermion says nothing when it applies one: a cut does not tell that it did not."""

    async def scenario() -> None:
        first, second = Peer(), Peer()
        async with serving(first, second) as node:
            if spoke:
                await heard(node, first)
            await node._deliver(failure("guarded", kind, text))
            await node._deliver(failure("ordinary", text=LONG))
            first.end(ending)
            await settled(node, second)
            assert second.names == ["ordinary"]

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert len(lines(caplog, "guarded")) == 1
    assert LONG not in caplog.text


@pytest.mark.parametrize("text", ["no", LONG], ids=["short", "long"])
def test_a_busy_that_was_never_written_is_sent_after_the_next_hello(text: str, caplog: pytest.LogCaptureFixture) -> None:
    class Breaks(Peer):
        """Its connection is lost just before the node sends, and it says so."""

        is_open = True

        async def send(self, message: str) -> None:
            if '"t":"result"' in message:
                self.end("cut")
            self.is_open = '"t":"hello"' not in message
            await super().send(message)

    async def scenario() -> None:
        first, second, third = Peer(), Breaks(), Peer()
        async with serving(first, second, third) as node:
            first.end("cut")
            await until(lambda: not node.connected, "the end")
            await node._deliver(failure("kept", fermion.BUSY, text))  # offline, then on a connection that does not take it
            await until(lambda: third.names == ["kept"], "the connection that takes it")
            assert (second.names, node.sessions) == ([], 3)

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert [line for line in lines(caplog, "kept") if "result-unknown" in line] == []


def test_a_busy_whose_connection_is_lost_once_it_was_handed_to_the_network_is_not_sent_again(
    caplog: pytest.LogCaptureFixture,
) -> None:
    class Full(Peer):
        """Says whether it is open, as the node's own connection; the network has the frame, and makes the sender wait."""

        @property
        def is_open(self) -> bool:
            return not self.closed.is_set()

    async def scenario() -> None:
        first, second = Full(stalls=lambda frame: isinstance(frame, Result)), Peer()
        async with serving(first, second) as node:
            sending = asyncio.create_task(node._deliver(failure("busy", fermion.BUSY)))
            await asyncio.sleep(0.05)
            first.end("cut")
            await sending
            await settled(node, second)
            assert (second.names, node.queued_result_count) == ([], 0)

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert len([line for line in lines(caplog, "busy") if "result-unknown" in line]) == 1


@pytest.mark.parametrize("written", [True, False], ids=["whole", "half"])
def test_a_long_busy_given_up_is_sent_again_only_when_its_last_frame_did_not_leave(
    written: bool, caplog: pytest.LogCaptureFixture
) -> None:
    async def scenario() -> None:
        server = StrictServer(None)
        size = 100_000 if written else 8_000_000  # what the network takes, or not
        async with server.listening() as url, running(url, Answers(), config=FermionClientConfig(send_timeout=0.2)) as node:
            peer = server.connections[0]
            peer.transport.pause_reading()
            await node._deliver(failure("busy", fermion.BUSY, noise(size)))
            assert node.queued_result_count == (0 if written else 1)
            peer.transport.abort()
            await until(lambda: node.sessions == 2 and node.connected, "the next connection")
            if not written:
                await until(lambda: bool(server.of(Result)), "the result")
            await asyncio.sleep(0.1)
            assert len(server.of(Result)) == (0 if written else 1)

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert len([line for line in lines(caplog, "busy") if "result-unknown" in line]) == (1 if written else 0)


@pytest.mark.parametrize("ending", ["cut", "CONNECTION_ENDED", None])
def test_a_busy_whose_send_stalled_is_not_sent_again(ending: str | None, caplog: pytest.LogCaptureFixture) -> None:
    async def scenario() -> None:
        first, second = Peer(stalls=lambda frame: isinstance(frame, Result)), Peer()
        async with serving(first, second, config=FermionClientConfig(send_timeout=0.05)) as node:
            await heard(node, first)
            await node._deliver(failure("busy", fermion.BUSY))
            first.end(ending)
            await settled(node, second)
            assert (second.names, node.queued_result_count) == ([], 0)

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert len([line for line in lines(caplog, "busy") if "result-unknown" in line]) == 1


@pytest.mark.parametrize("ending", ["cut", "SIGN_IN_REFUSED", None])
@pytest.mark.parametrize("kind", [fermion.BUSY, None], ids=["busy", "failure"])
def test_a_stalled_result_of_a_task_that_came_back_and_runs_is_forgotten(ending: str | None, kind: str | None) -> None:
    class Second(Answers):
        async def handle(self, context: Any) -> dict[str, Any]:
            self.commands.append(context.command)
            if len(self.commands) == 1:
                raise fermion.SkillFailure(kind, "full") if kind else RuntimeError("first run")
            await asyncio.Event().wait()
            return {}

    async def scenario() -> None:
        first, second = Peer(stalls=lambda frame: isinstance(frame, Result)), Peer()
        handler = Second()
        async with serving(first, second, handlers=(handler,), config=FermionClientConfig(send_timeout=0.05)) as node:
            again = {"t": "command", "correlationId": "c-1", "action": "ANSWER", "stepId": "s", "taskId": "1", "payload": {}}
            first.says(again)
            await until(lambda: node.queued_result_count == 1 and not node._results._lock.locked(), "the send given up")
            first.says(again)
            await until(lambda: len(handler.commands) == 2, "the second run")
            first.end(ending)
            await settled(node, second)
            assert second.names == [], "it would answer the new command"

    play(scenario)


def test_a_result_that_waits_for_a_task_that_runs_again_is_forgotten() -> None:
    class Second(Answers):
        async def handle(self, context: Any) -> dict[str, Any]:
            await super().handle(context)
            await asyncio.Event().wait()
            return {}

    async def scenario() -> None:
        first, second, third = Peer(), Peer(), Peer()
        handler = Second()
        async with serving(first, second, third, handlers=(handler,)) as node:
            for name in ("one", "two"):
                await node._deliver(failure(name, text=LONG))
            first.end("cut")
            await settled(node, second)
            assert second.names == ["one"], "the other waits behind it"
            second.says(json.loads(to_json(task("two"))))
            await until(lambda: len(handler.commands) == 1, "its new run")
            second.end("cut")
            await settled(node, third)
            await asyncio.sleep(1.5 * UNHEARD)
            assert third.names == ["one"]

    play(scenario)


# ----- what was sent just before the end, or long before a late refusal -----


def test_short_results_sent_just_before_the_end_of_a_signed_in_connection_are_sent_again_or_named(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def scenario() -> None:
        first, second = Peer(), Peer()
        async with serving(first, second) as node:
            await heard(node, first)
            await node._deliver(failure("old"))
            await asyncio.sleep(1.5 * PROBATION)
            for sent in (failure("one"), result("two", task_id=False), result("three"), failure("four", task_id=False)):
                await node._deliver(sent)
            await node._deliver(failure("busy", fermion.BUSY))
            first.end("CONNECTION_ENDED")
            await settled(node, second)
            assert second.names == ["one", "three"]

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert [len(lines(caplog, n)) for n in ("old", "one", "two", "three", "four", "busy")] == [0, 0, 1, 0, 1, 1]


def test_the_results_beyond_the_bound_just_before_the_end_are_counted_in_one_line(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(fermion, "_REMEMBERED_COUNT", 2)

    def counted() -> list[str]:
        return [r.getMessage() for r in caplog.records if "beyond" in r.getMessage()]

    async def scenario() -> None:
        first, second, third, fourth = Peer(), Peer(), Peer(), Peer()
        async with serving(first, second, third, fourth) as node:
            await heard(node, first)
            for n in range(4):
                await node._deliver(failure(f"old{n}"))
            await asyncio.sleep(1.5 * PROBATION)
            for n in range(5):
                await node._deliver(failure(f"n{n}"))
            first.end("CONNECTION_ENDED")
            await settled(node, second)
            assert second.names == ["n3", "n4"]
            assert len(counted()) == 1
            assert "at least 3 results" in counted()[0]
            await heard(node, second)
            for n in range(3):
                await node._deliver(failure(f"m{n}"))
            second.end("cut")  # the count starts again with each connection
            await settled(node, third)
            assert len(counted()) == 2
            assert "at least 3 results" in counted()[1], "the two sent again, and the first of the three"
            await heard(node, third)
            await node._deliver(failure("last"))
            third.end("CONNECTION_ENDED")
            await settled(node, fourth)
            assert fourth.names == ["last"]
            assert len(counted()) == 2

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)


@pytest.mark.parametrize(("ending", "again"), [("SIGN_IN_REFUSED", True), ("UNHEARD_OF", True), ("CONNECTION_ENDED", False)])
def test_a_long_result_a_silent_connection_outlived_is_sent_again_after_a_late_refusal_only(
    ending: str, again: bool, caplog: pytest.LogCaptureFixture
) -> None:
    async def scenario() -> None:
        first, second = Peer(), Peer()
        async with serving(first, second) as node:
            await node._deliver(failure("failed", text=LONG))
            await node._deliver(failure("busy", fermion.BUSY, LONG))
            await asyncio.sleep(1.5 * UNHEARD)
            first.end(ending)
            await settled(node, second)
            assert second.names == (["failed"] if again else [])

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert (len(lines(caplog, "failed")), len(lines(caplog, "busy"))) == (0, 1), "a busy is named, never kept to be sent twice"


@pytest.mark.parametrize("spoke", [False, True])
def test_a_result_pushed_out_by_the_bounds_before_it_is_confirmed_is_named(
    spoke: bool, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(fermion, "_REMEMBERED_COUNT", 1)

    async def scenario() -> None:
        first = Peer()
        async with serving(first, config=FermionClientConfig(result_queue_size=1)) as node:
            if spoke:
                await heard(node, first)
            for name in ("one", "two", "three"):
                await node._deliver(failure(name, text=LONG))
            await node._deliver(result("four", LONG))
            await node._deliver(result("five", LONG))

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert [len(lines(caplog, n)) for n in ("one", "two", "four")] == [1, 1, 0]


def test_the_former_failure_of_a_task_that_runs_again_is_not_sent_again() -> None:
    class Fails(Answers):
        async def handle(self, context: Any) -> dict[str, Any]:
            self.commands.append(context.command)
            if len(self.commands) == 1:
                raise RuntimeError("first run")
            await asyncio.Event().wait()
            return {}

    async def scenario() -> None:
        first, second = Peer(), Peer()
        handler = Fails()
        async with serving(first, second, handlers=(handler,)) as node:
            again = {"t": "command", "correlationId": "c-1", "action": "ANSWER", "stepId": "s", "taskId": "1", "payload": {}}
            first.says(again)
            await until(lambda: first.names == ["1"], "the failure")
            first.says(again)
            await until(lambda: len(handler.commands) == 2, "the second run")
            first.end("CONNECTION_ENDED")
            await settled(node, second)
            assert second.names == [], "it would end the new run"

    play(scenario)


def test_a_stop_counts_the_results_sent_to_a_fermion_that_said_nothing(caplog: pytest.LogCaptureFixture) -> None:
    async def scenario() -> None:
        async with serving(Peer()) as node:
            await node._deliver(failure("failed"))

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert "fermion-node=shutdown node=a-0 results=1 sent, not confirmed" in [r.getMessage() for r in caplog.records]


# ----- a send that stalls -----


@pytest.mark.parametrize(
    ("ending", "spoke", "again"),
    [
        ("UNHEARD_OF", False, False),
        ("UNHEARD_OF", True, False),
        (None, True, False),
        ("CONNECTION_ENDED", False, False),
        ("cut", False, False),
        ("cut", True, False),
        ("close", True, False),
        (None, False, True),
        ("SIGN_IN_REFUSED", False, True),
    ],
)
@pytest.mark.parametrize("fails", [False, True], ids=["given-up", "failed"])
def test_a_short_result_without_a_task_id_whose_send_failed_once_written_is_named_as_one_that_was_sent(
    ending: str | None, spoke: bool, again: bool, fails: bool, caplog: pytest.LogCaptureFixture
) -> None:
    class Raises(Peer):
        """A connection of the application's own: it does not say whether the frame left."""

        async def send(self, message: str) -> None:
            if fails and '"t":"result"' in message:
                raise ConnectionError("lost")
            await super().send(message)

    async def scenario() -> None:
        first, second = Raises(stalls=lambda frame: isinstance(frame, Result)), Peer()
        async with serving(first, second, config=FermionClientConfig(send_timeout=0.05)) as node:
            if spoke:
                await heard(node, first)
            await node._deliver(failure("bare", task_id=False))
            await node._deliver(failure("ordinary"))
            first.end(ending)
            await settled(node, second)
            assert second.names == (["bare", "ordinary"] if again else ["ordinary"])

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert len([line for line in lines(caplog, "bare") if "result-unknown" in line]) == (0 if again else 1)


@pytest.mark.parametrize("text", ["no", LONG], ids=["short", "long"])
@pytest.mark.parametrize("says", [None, True, False], ids=["silent", "open", "closed"])
def test_a_busy_whose_send_failed_on_a_connection_of_the_application_is_named_unless_it_was_closed_before(
    text: str, says: bool | None, caplog: pytest.LogCaptureFixture
) -> None:
    """Without an ``is_open``, nothing tells whether the frame left: it may have."""

    class Raises(Peer):
        async def send(self, message: str) -> None:
            if '"t":"result"' in message:
                raise ConnectionError("lost")
            await super().send(message)

    async def scenario() -> None:
        first, second = Raises(), Peer()
        async with serving(first, second) as node:
            if says is not None:
                first.is_open = says  # type: ignore[attr-defined]
            await node._deliver(failure("busy", fermion.BUSY, text))
            first.end("cut")
            await settled(node, second)
            assert second.names == (["busy"] if says is False else [])

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert len([line for line in lines(caplog, "busy") if "result-unknown" in line]) == (0 if says is False else 1)


def test_a_short_result_whose_send_stalled_is_written_once_on_its_connection() -> None:
    async def scenario() -> None:
        server = StrictServer(None)
        config = FermionClientConfig(send_timeout=0.1)
        async with server.listening() as url, running(url, Answers(), config=config) as node:
            peer = server.connections[0]
            peer.transport.pause_reading()
            await node._deliver(result("filler", noise(8_000_000)))  # what the network cannot take
            peer.transport.resume_reading()
            await until(lambda: bool(server.of(Result)), "the filler")
            peer.transport.pause_reading()
            count = 0
            while node.queued_result_count == 0:  # until the buffers are full
                count += 1
                await node._deliver(result(f"n{count}", noise(50_000)))
            await asyncio.sleep(8 * PROBATION)
            peer.transport.resume_reading()
            await until(lambda: node.queued_result_count == 0, "the answer of the peer")
            await node._deliver(result("last"))
            await until(lambda: server.of(Result)[-1].task_id == "last", "the last result")
            assert [r.task_id for r in server.of(Result)] == ["filler", *(f"n{n + 1}" for n in range(count)), "last"]
            assert node.sessions == 1

    play(scenario)


def test_a_short_result_whose_send_stalled_waits_for_the_next_connection_when_nobody_answers() -> None:
    async def scenario() -> None:
        tries: list[Any] = []

        def stalls(frame: Any) -> bool:
            if isinstance(frame, Result):
                tries.append(frame)
            return isinstance(frame, Result)

        first, second = Peer(stalls=stalls), Peer()
        async with serving(first, second, config=FermionClientConfig(send_timeout=0.05)) as node:
            await node._deliver(result("t-1"))
            assert node.queued_result_count == 1
            await asyncio.sleep(3 * PROBATION)
            assert len(tries) == 1, "one copy on a connection"
            first.end("close")
            await until(lambda: second.names == ["t-1"], "the next connection")
            assert node.queued_result_count == 0

    play(scenario)


@pytest.mark.parametrize("asks", [False, True])
def test_a_stalled_short_result_holds_back_a_long_one_already_lost_only_when_a_ping_asks_for_it(asks: bool) -> None:
    """Without an ``ask`` (a connector of one's own), nothing will ever say that the short one arrived."""

    class Asks(Peer):
        def ask(self, _receipt: Any) -> None:
            """Never answered."""

    async def scenario() -> None:
        first = Peer()
        second = (Asks if asks else Peer)(stalls=lambda frame: isinstance(frame, Result) and frame.task_id == "short")
        async with serving(first, second, config=FermionClientConfig(send_timeout=0.05)) as node:
            for name in ("one", "two"):
                await node._deliver(result(name, LONG))
            first.end("cut")
            await settled(node, second)
            await node._deliver(result("short"))
            assert (second.names, node.queued_result_count) == (["one"], 2)
            await asyncio.sleep(2 * UNHEARD)  # the first one is confirmed
            assert second.names == (["one"] if asks else ["one", "two"])

    play(scenario)


@pytest.mark.parametrize("text", ["", LONG], ids=["short", "long"])
def test_a_result_that_did_not_get_its_turn_behind_a_long_one_leaves_on_the_same_connection(text: str) -> None:
    async def scenario() -> None:
        server = StrictServer(None)
        async with server.listening() as url, running(url, Answers(), config=FermionClientConfig(send_timeout=0.1)) as node:
            peer = server.connections[0]
            peer.transport.pause_reading()
            await node._deliver(result("first", noise(8_000_000)))
            await node._deliver(result("second", text))
            assert node.queued_result_count == 2
            peer.transport.resume_reading()
            await until(lambda: len(server.of(Result)) == 2, "both")
            await asyncio.sleep(2 * PROBATION)
            assert [r.task_id for r in server.of(Result)] == ["first", "second"]
            assert (node.sessions, node.queued_result_count) == (1, 0)

    play(scenario)


def test_a_stop_does_not_say_of_a_long_result_just_sent_that_it_was_not_delivered(caplog: pytest.LogCaptureFixture) -> None:
    async def scenario() -> None:
        server = StrictServer(None)
        async with server.listening() as url, running(url, Answers()) as node:
            peer = server.connections[0]
            peer.transport.pause_reading()
            sending = asyncio.create_task(node._deliver(result("t-1", noise(8_000_000))))
            await until(lambda: node._ws._sending is not None, "the first frames")
            asyncio.get_running_loop().call_later(0.2, peer.transport.resume_reading)
            await node.stop()
            await sending
            await until(lambda: len(server.of(Result)) == 1, "the result")

    with caplog.at_level(logging.WARNING, logger="gluonify.fermion"):
        play(scenario)
    assert "not delivered" not in caplog.text
    assert "results=1 sent, not confirmed" in caplog.text
