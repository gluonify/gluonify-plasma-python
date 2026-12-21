"""The Fermion node client: the protocol twin (fixtures shared byte for byte with Java) and FermionNode against a fake fermion."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from websockets.asyncio.server import ServerConnection, serve

from gluonify import fermion
from gluonify.fermion import (
    BUSY,
    ENV_MATRIX,
    INTERRUPTED,
    Auth,
    Cancel,
    Command,
    Done,
    Error,
    FermionNode,
    FermionProtocolError,
    FermionQueueFullError,
    Hello,
    NodeCapacity,
    Progress,
    Result,
    SkillDescriptor,
    SkillFailure,
    SkillHandler,
    SkillParam,
    Start,
    TaskContext,
    Window,
    from_json,
    to_json,
)

FIXTURES = Path(__file__).parent / "fixtures" / "fermion"
JAVA_FIXTURES = Path(__file__).resolve().parents[2] / "gluonify-plasma" / "sdk" / "src" / "test" / "resources" / "fermion"
NAMES = sorted(p.stem for p in FIXTURES.glob("*.json"))
RUN = "AGENT_RUN_L0_EDGE"


# ----- protocol -----


@pytest.mark.parametrize("name", NAMES)
def test_every_fixture_is_written_back_byte_for_byte(name: str) -> None:
    text = (FIXTURES / f"{name}.json").read_text(encoding="utf-8")
    assert to_json(from_json(text)) + "\n" == text


@pytest.mark.skipif(not JAVA_FIXTURES.is_dir(), reason="gluonify-plasma is not checked out next to this repository")
def test_the_fixtures_are_those_of_the_java_sdk() -> None:
    java = sorted(p.name for p in JAVA_FIXTURES.glob("*.json"))
    assert sorted(p.name for p in FIXTURES.glob("*.json")) == java
    for name in java:
        assert (FIXTURES / name).read_bytes() == (JAVA_FIXTURES / name).read_bytes(), name


def test_done_and_cancel_carry_their_fields() -> None:
    done = from_json((FIXTURES / "done.json").read_text())
    assert isinstance(done, Done)
    assert done.payload["answer"] == "8080"
    cancel = from_json((FIXTURES / "cancel.json").read_text())
    assert isinstance(cancel, Cancel)
    assert cancel.resumable
    assert cancel.step_id == "Task_Run"
    assert to_json(Done("c", None, "w", None)) == '{"t":"done","correlationId":"c","workflow":"w","payload":{}}'  # type: ignore[arg-type]


TASK_ID = "5f0c9a52-3d7e-4b1e-9a43-2b8c1d0e7f61"
EXECUTION_ID = "0b6f2c1e-8d44-4c7a-b1f9-6a2e5d3c9b80"


def test_command_task_id_is_read_and_written() -> None:
    command = from_json((FIXTURES / "command-task-id.json").read_text())
    assert isinstance(command, Command)
    assert command.task_id == TASK_ID
    assert command.step_id == "Task_Run"


def test_command_without_task_id_reads_none_and_writes_none_out() -> None:
    command = from_json((FIXTURES / "command.json").read_text())
    assert isinstance(command, Command)
    assert command.task_id is None
    assert "taskId" not in to_json(command)
    assert Command("c", None, RUN).task_id is None


def test_task_context_exposes_the_task_id() -> None:
    async def send(_msg: fermion.FermionMsg) -> None:
        return None

    assert TaskContext(Command("c", "g", RUN, {}, "S", TASK_ID), send).task_id == TASK_ID
    assert TaskContext(Command("c", "g", RUN), send).task_id is None


def test_result_progress_and_cancel_read_the_task_id_when_present() -> None:
    result = from_json((FIXTURES / "result-task-id.json").read_text())
    progress = from_json((FIXTURES / "progress-task-id.json").read_text())
    cancel = from_json((FIXTURES / "cancel-task-id.json").read_text())
    assert isinstance(result, Result)
    assert isinstance(progress, Progress)
    assert isinstance(cancel, Cancel)
    assert (result.task_id, result.step_id, result.payload) == (TASK_ID, "Task_Run", {"branch": "run/T-1/run-7", "cost": 0.5})
    assert (progress.task_id, progress.data) == (TASK_ID, {"phase": "gate"})
    assert (cancel.task_id, cancel.resumable, cancel.reason) == (TASK_ID, False, "superseded by its boundary timer")


@pytest.mark.parametrize("name", ["result", "result-interrupted", "progress", "progress-heartbeat", "cancel"])
def test_the_earlier_frames_read_without_a_task_id_and_write_none_out(name: str) -> None:
    msg = from_json((FIXTURES / f"{name}.json").read_text())
    assert isinstance(msg, Result | Progress | Cancel)
    assert msg.task_id is None
    assert "taskId" not in to_json(msg)


def test_results_and_progress_of_a_command_echo_its_task_id() -> None:
    entry = Command("c", "g", RUN, {}, "Task_Run", TASK_ID)
    older = Command("c", "g", RUN, {}, "Task_Run")
    assert Result.ok(entry, {}).task_id == TASK_ID
    assert Result.failure(entry, "x", BUSY).task_id == TASK_ID
    assert Progress.of(entry).task_id == TASK_ID
    assert Progress.of(entry, "gate", {"phase": "gate"}).task_id == TASK_ID
    assert [Result.ok(older).task_id, Result.failure(older, "x").task_id, Progress.of(older).task_id] == [None, None, None]
    assert "taskId" not in to_json(Result.ok(older))


def test_the_task_context_builds_results_with_the_ids_of_its_task() -> None:
    async def send(_msg: fermion.FermionMsg) -> None:
        return None

    context = TaskContext(Command("c", "g", RUN, {}, "Task_Run", TASK_ID), send)
    assert context.ok({"n": 1}) == Result("c", "g", RUN, True, None, None, {"n": 1}, "Task_Run", TASK_ID)
    assert context.failure("disk is gone", "STORAGE_UNAVAILABLE") == Result(
        "c", "g", RUN, False, "disk is gone", "STORAGE_UNAVAILABLE", {}, "Task_Run", TASK_ID
    )
    assert TaskContext(Command("c", None, RUN), send).ok().task_id is None


def test_the_not_running_acknowledgement_repeats_the_cancel_and_its_task_id() -> None:
    cancel = from_json((FIXTURES / "cancel-task-id.json").read_text())
    assert isinstance(cancel, Cancel)
    ack = Result.interrupted(cancel)
    assert ack == Result("c-1", None, RUN, False, "superseded by its boundary timer", INTERRUPTED, {}, "Task_Run", TASK_ID)
    assert to_json(ack) == (
        '{"t":"result","correlationId":"c-1","action":"AGENT_RUN_L0_EDGE","success":false,'
        '"error":"superseded by its boundary timer","errorKind":"interrupted","payload":{},"stepId":"Task_Run",'
        f'"taskId":"{TASK_ID}"}}'
    )
    older = from_json((FIXTURES / "cancel.json").read_text())
    assert isinstance(older, Cancel)
    assert Result.interrupted(older).task_id is None


def test_an_earlier_peer_ignores_the_echoed_task_id() -> None:
    @dataclass(frozen=True, slots=True)
    class EarlierResult(fermion._Record):
        correlation_id: str
        action: str
        success: bool
        step_id: str | None = None

    data = json.loads((FIXTURES / "result-task-id.json").read_text())
    earlier = EarlierResult(**EarlierResult._kwargs(data))
    assert earlier == EarlierResult("c-1", RUN, True, "Task_Run")


def test_done_and_error_execution_id_are_read_and_written() -> None:
    done = from_json((FIXTURES / "done-execution-id.json").read_text())
    error = from_json((FIXTURES / "error-execution-id.json").read_text())
    assert isinstance(done, Done)
    assert isinstance(error, Error)
    assert done.execution_id == EXECUTION_ID
    assert error.execution_id == EXECUTION_ID


def test_done_and_error_without_execution_id_read_none_and_write_none_out() -> None:
    done = from_json((FIXTURES / "done.json").read_text())
    error = from_json((FIXTURES / "error.json").read_text())
    assert isinstance(done, Done)
    assert isinstance(error, Error)
    assert done.execution_id is None
    assert error.execution_id is None
    assert "executionId" not in to_json(done)
    assert "executionId" not in to_json(error)


def test_empty_values_are_left_out_like_jackson() -> None:
    command = Command("c", "g", RUN, {}, "Task_Run")
    assert Progress.of(command, None, {}).data is None
    assert "data" not in to_json(Progress.of(command))
    hello = Hello("a", "n", None, None, None, NodeCapacity())  # type: ignore[arg-type]
    assert hello.capacity is None
    assert to_json(hello) == '{"t":"hello","appId":"a","nodeId":"n","skills":[],"usedWorkflows":[]}'
    skill = SkillDescriptor(RUN, [], [], [], "PT12H", {"model": 1, "heavy": 1})
    assert list(skill.requires or {}) == ["heavy", "model"]
    assert SkillDescriptor(RUN, requires={}).requires is None


def test_unknown_fields_are_ignored_and_absent_booleans_are_false() -> None:
    msg = from_json('{"t":"result","correlationId":"c","action":"A","future":1}')
    assert isinstance(msg, Result)
    assert msg.success is False
    assert msg.payload == {}
    assert from_json('{"t":"auth","token":"x"}') == Auth("x", 1)
    param = SkillParam.from_dict({"name": "n"})
    assert (param.required, param.store, param.type) == (False, False, None)


@pytest.mark.parametrize(
    "text",
    ['{"t":"teleport"}', "not json", "[1]", '{"t":"hello","appId":"a","capacity":{"closed":[{"from":"25:00","to":"01:00"}]}}'],
)
def test_a_bad_frame_raises_a_protocol_error(text: str) -> None:
    with pytest.raises(FermionProtocolError):
        from_json(text)


def test_auth_never_shows_its_token() -> None:
    assert "secret-value" not in repr(Auth("secret-value"))


def test_hello_carries_the_matrix_version_only_when_announced() -> None:
    announced = Hello("tracker", "0", matrix=" 0.9.5 ")
    assert announced.matrix == "0.9.5"
    text = to_json(announced)
    assert text == '{"t":"hello","appId":"tracker","nodeId":"0","skills":[],"usedWorkflows":[],"matrix":"0.9.5"}'
    assert from_json(text) == announced
    assert Hello("a", "n", matrix="  ").matrix is None, "a blank version is no announcement"
    assert Hello("a", "n").matrix is None, "absent by default"
    assert "matrix" not in to_json(Hello("a", "n", matrix="")), "the former JSON"


def test_an_older_hello_without_matrix_is_read_and_a_later_field_is_ignored() -> None:
    old = from_json((FIXTURES / "hello-plain.json").read_text(encoding="utf-8"))
    assert isinstance(old, Hello)
    assert old.matrix is None, "a node built before the field announces nothing"
    later = from_json('{"t":"hello","appId":"a","nodeId":"n","matrix":"1.0.0","later":{"x":1}}')
    assert isinstance(later, Hello)
    assert later.matrix == "1.0.0"
    blank = from_json('{"t":"hello","appId":"a","nodeId":"n","matrix":" "}')
    assert isinstance(blank, Hello)
    assert blank.matrix is None
    with pytest.raises(FermionProtocolError, match="matrix"):
        from_json('{"t":"hello","appId":"a","nodeId":"n","matrix":1}')


def test_results_answer_their_command() -> None:
    command = Command("c", "g", RUN, {}, "Task_Run")
    ok = Result.ok(command, {"branch": "run/T-1"})
    assert (ok.success, ok.step_id, ok.global_transaction_id, ok.payload) == (True, "Task_Run", "g", {"branch": "run/T-1"})
    failed = Result.failure(command, "stopped", INTERRUPTED)
    assert (failed.success, failed.error_kind) == (False, "interrupted")


def test_capacity_parses_its_configuration_form() -> None:
    capacity = NodeCapacity.of({"heavy": 1, "claude": 3}, ["23:30-07:00", "sat,Sun 00:00-00:00"])
    assert list(capacity.slots) == ["claude", "heavy"]
    assert [str(w) for w in capacity.closed] == ["23:30-07:00", "SAT,SUN 00:00-00:00"]
    assert capacity.closed[0].zone == "Europe/Paris"
    assert not capacity.empty
    assert NodeCapacity().empty


@pytest.mark.parametrize("window", ["23:30", "7-8", "25:00-07:00", "XYZ 01:00-02:00", "23:30-07:00 extra", None])
def test_a_malformed_window_is_refused(window: str | None) -> None:
    with pytest.raises(ValueError, match="window"):
        Window.parse(window)


def test_a_negative_slot_and_an_unknown_zone_are_refused() -> None:
    with pytest.raises(ValueError, match="zero or more"):
        NodeCapacity.of({"heavy": -1})
    with pytest.raises(ValueError, match="zone"):
        NodeCapacity.of({}, ["23:00-01:00"], "Mars/Olympus")


def at(text: str) -> datetime:
    return datetime.fromisoformat(text)


def test_a_window_crossing_midnight_closes_both_evenings() -> None:
    night = Window.parse("23:30-07:00", "UTC")
    assert night.contains(at("2026-10-20T23:30:00+00:00"))
    assert night.contains(at("2026-10-21T06:59:00+00:00"))
    assert not night.contains(at("2026-10-21T07:00:00+00:00"))
    assert not night.contains(at("2026-10-20T23:29:00+00:00"))


def test_a_window_restricted_to_days_starts_only_on_them() -> None:
    bench = Window.parse("MON 00:00-06:00", "UTC")
    assert bench.contains(at("2026-10-26T03:00:00+00:00"))
    assert not bench.contains(at("2026-10-27T03:00:00+00:00"))
    sunday_night = Window.parse("SUN 22:00-02:00", "UTC")
    assert sunday_night.contains(at("2026-10-26T01:00:00+00:00"))
    assert not sunday_night.contains(at("2026-10-27T01:00:00+00:00"))
    assert Window.parse("SAT 00:00-00:00", "UTC").contains(at("2026-10-24T12:00:00+00:00"))


def test_a_window_uses_its_zone() -> None:
    paris = NodeCapacity.of({}, ["23:30-07:00"])
    assert paris.closed_at(at("2026-10-20T22:00:00+00:00"))
    assert not paris.closed_at(at("2026-10-20T20:00:00+00:00"))
    assert fermion.now_utc().tzinfo is UTC


def test_the_node_url_and_the_durations_follow_the_java_client() -> None:
    assert fermion.ws_url("https://fermion.lan/", "superposition", "mac") == "wss://fermion.lan/ws/fermion/superposition-mac"
    assert fermion.ws_url("http://10.0.0.5:8080", "a", "0") == "ws://10.0.0.5:8080/ws/fermion/a-0"
    assert fermion.ws_url("ws://127.0.0.1", "a", "0") == "ws://127.0.0.1/ws/fermion/a-0"
    assert fermion.ws_url("http://[::1]:9", "a", "0") == "ws://[::1]:9/ws/fermion/a-0"
    assert fermion.ws_url("http://localhost:9/", "a", "0") == "ws://localhost:9/ws/fermion/a-0"
    assert fermion.ws_url("http://169.254.1.2", "a", "0") == "ws://169.254.1.2/ws/fermion/a-0"
    assert fermion.ws_url("WSS://fermion.example.org:443", "a", "0") == "wss://fermion.example.org:443/ws/fermion/a-0"
    with pytest.raises(ValueError, match="fermion URL"):
        fermion.ws_url("ftp://f", "a", "0")


@pytest.mark.parametrize("url", ["http://fermion.example.org", "ws://f:8080", "http://8.8.8.8:80", "ws://fermion.lan"])
def test_a_token_never_travels_in_clear_outside_the_internal_network(url: str) -> None:
    with pytest.raises(ValueError, match="plaintext is accepted only"):
        fermion.ws_url(url, "a", "0")
    assert fermion._iso(timedelta(hours=12)) == "PT12H"
    assert fermion._iso(timedelta(minutes=90, seconds=5)) == "PT1H30M5S"
    assert fermion._iso(timedelta(0)) == "PT0S"
    assert [t.language for t in fermion.translations("a", "b", "c", "d", "e")] == ["EN", "FR", "ES", "IT", "DE"]


# ----- node against a fake fermion -----


class FakeFermion:
    """Records the frames of each session; sends frames to the open connection; can cut it."""

    def __init__(self) -> None:
        self.frames: list[Any] = []
        self.connection: ServerConnection | None = None
        self.sessions = 0
        self.port = 0

    async def handler(self, connection: ServerConnection) -> None:
        self.connection = connection
        self.sessions += 1
        async for raw in connection:
            self.frames.append(from_json(raw))

    def of(self, kind: type[Any]) -> list[Any]:
        return [f for f in self.frames if isinstance(f, kind)]

    async def send(self, msg: Any) -> None:
        assert self.connection is not None
        await self.connection.send(to_json(msg))

    async def send_raw(self, text: str) -> None:
        assert self.connection is not None
        await self.connection.send(text)

    async def cut(self) -> None:
        assert self.connection is not None
        await self.connection.close()


async def until(condition: Callable[[], bool], what: str) -> None:
    for _ in range(400):
        if condition():
            return
        await asyncio.sleep(0.01)
    raise AssertionError(f"timeout: {what}")


class Echo(SkillHandler):
    action = "ECHO"
    inputs = (SkillParam("text", "STRING"),)
    descriptions = tuple(fermion.translations("Echo", "Écho", "Eco", "Eco", "Echo"))

    async def handle(self, context: TaskContext) -> Mapping[str, Any] | None:
        return {"upper": str(context.payload["text"]).upper()}


class Fail(SkillHandler):
    action = "FAIL"

    async def handle(self, context: TaskContext) -> Mapping[str, Any] | None:
        raise SkillFailure("STORAGE_UNAVAILABLE", "disk is gone")


class Boom(SkillHandler):
    action = "BOOM"

    async def handle(self, context: TaskContext) -> Mapping[str, Any] | None:
        raise RuntimeError("boom")


class Run(SkillHandler):
    """Holds the heavy slot, reports its phase, stops when cancelled."""

    action = RUN
    expected_duration = timedelta(hours=12)
    requires = {"heavy": 1}  # noqa: RUF012 (class-level constant of the handler)
    started: asyncio.Event
    seen: list[Cancel]

    def __init__(self) -> None:
        self.started = asyncio.Event()
        self.seen = []

    async def handle(self, context: TaskContext) -> Mapping[str, Any] | None:
        await context.progress({"phase": "edit"})
        await context.progress({})
        self.started.set()
        await context.cancelled.wait()
        raise SkillFailure(INTERRUPTED, f"stopped: {context.cancel.reason if context.cancel else '?'}")

    async def on_cancel(self, context: TaskContext, cancel: Cancel) -> None:
        self.seen.append(cancel)


class BadCancel(Run):
    action = "BAD_CANCEL"

    async def on_cancel(self, context: TaskContext, cancel: Cancel) -> None:
        raise RuntimeError("cancel hook failure")


@asynccontextmanager
async def running(
    server: FakeFermion, handlers: list[SkillHandler], token: Callable[[], str | None] = lambda: "test-token", **options: Any
) -> AsyncIterator[FermionNode]:
    async with serve(server.handler, "127.0.0.1", server.port) as ws_server:
        server.port = next(iter(ws_server.sockets)).getsockname()[1]
        node = FermionNode(
            f"http://127.0.0.1:{server.port}",
            "superposition",
            "mac",
            token,
            handlers,
            capacity=NodeCapacity.of({"heavy": 1}, ["23:30-07:00"]),
            open_api_url="http://agent/q/openapi",
            reconnect_interval=0.05,
            **options,
        )
        task = asyncio.create_task(node.run())
        try:
            yield node
        finally:
            await node.stop()
            await asyncio.wait_for(task, 5)


def play(scenario: Callable[[], Awaitable[None]]) -> None:
    asyncio.run(scenario())


def test_the_node_authenticates_announces_itself_and_runs_tasks() -> None:
    async def scenario() -> None:
        server = FakeFermion()
        async with running(server, [Echo(), Fail(), Boom(), Run()]) as node:
            await until(lambda: len(server.frames) >= 2, "auth and hello")
            assert server.frames[0] == Auth("test-token")
            hello = server.frames[1]
            assert isinstance(hello, Hello)
            assert [s.id for s in hello.skills] == [RUN, "BOOM", "ECHO", "FAIL"]
            run = next(s for s in hello.skills if s.id == RUN)
            assert (run.expected_duration, run.requires) == ("PT12H", {"heavy": 1})
            assert hello.capacity is not None
            assert hello.capacity.slots == {"heavy": 1}
            assert node.connected
            assert "superposition-mac" in repr(node)

            tasks = (("c1", "ECHO", {"text": "abc"}), ("c2", "FAIL", {}), ("c3", "BOOM", {}), ("c4", "NOPE", {}))
            for corr, action, payload in tasks:
                await server.send(Command(corr, "g", action, payload, f"Task_{action}"))
            await until(lambda: len(server.of(Result)) == 4, "four results")
            by = {r.correlation_id: r for r in server.of(Result)}
            assert by["c1"].payload == {"upper": "ABC"}
            assert by["c1"].step_id == "Task_ECHO"
            assert (by["c2"].error_kind, by["c2"].error) == ("STORAGE_UNAVAILABLE", "disk is gone")
            assert (by["c3"].success, by["c3"].error_kind, by["c3"].error) == (False, None, "boom")
            assert by["c4"].error_kind == "NO_HANDLER"

    play(scenario)


def test_a_cancel_reaches_the_running_handler_which_stops_as_interrupted() -> None:
    async def scenario() -> None:
        server = FakeFermion()
        run = Run()
        async with running(server, [run, BadCancel()], heartbeat_interval=0.02):
            await until(lambda: len(server.frames) >= 2, "hello")
            await server.send(Command("k1", "g", RUN, {}, "Task_Run"))
            await asyncio.wait_for(run.started.wait(), 5)
            await until(lambda: len(server.of(Progress)) >= 3, "event then heartbeats")
            events = [p for p in server.of(Progress) if p.data]
            assert [e.data for e in events] == [{"phase": "edit"}], "an empty event is not sent"
            await server.send(Cancel("k1", "Task_Run", RUN, "kill switch", True))
            await until(lambda: bool(server.of(Result)), "interrupted result")
            result = server.of(Result)[0]
            assert (result.error_kind, result.error) == (INTERRUPTED, "stopped: kill switch")
            assert run.seen[0].resumable
            beats = len(server.of(Progress))
            await asyncio.sleep(0.1)
            assert len(server.of(Progress)) == beats, "no heartbeat after the result"

            # Without step id the task is found by its instance; a failing on_cancel hook is logged, the task still ends.
            await server.send(Command("k2", None, "BAD_CANCEL", {}))
            await until(lambda: any(p.correlation_id == "k2" for p in server.of(Progress)), "k2 runs")
            await server.send(Cancel("k2", None, "BAD_CANCEL", "deleted", False))
            await until(lambda: len(server.of(Result)) == 2, "k2 interrupted")

            # A cancel for a task that does not run here is acknowledged at once.
            await server.send(Cancel("gone", "Task_X", "ECHO", "deleted", False))
            await until(lambda: len(server.of(Result)) == 3, "ack")
            ack = server.of(Result)[2]
            assert (ack.correlation_id, ack.step_id, ack.error_kind, ack.error) == ("gone", "Task_X", INTERRUPTED, "deleted")

    play(scenario)


def test_done_and_errors_reach_the_callbacks_and_bad_frames_are_ignored() -> None:
    async def scenario() -> None:
        server = FakeFermion()
        done: list[tuple[str, dict[str, Any]]] = []
        errors: list[tuple[str | None, str | None]] = []
        async with running(server, [Echo()]) as node:
            node.on_done(lambda corr, payload: done.append((corr, payload)))

            async def on_error(corr: str | None, message: str | None) -> None:
                errors.append((corr, message))

            node.on_error(on_error)
            await until(lambda: len(server.frames) >= 2, "hello")
            await server.send(Done("q1", "g", "ask-question", {"answer": "8080"}))
            await server.send(Error("q2", "workflow inactive"))
            await until(lambda: bool(done) and bool(errors), "callbacks called")
            await server.send_raw("not json")
            await server.send(Hello("x", "y"))
            node.on_done(lambda corr, payload: 1 / 0)
            await server.send(Done("q3", None, "ask-question", {}))
            await asyncio.sleep(0.1)  # q3 reaches the failing callback, which is logged
            node.on_done(None)
            await server.send(Done("q4", None, "ask-question", {}))
            await server.send(Command("e1", None, "ECHO", {"text": "alive"}))
            await until(lambda: bool(server.of(Result)), "the node still answers")
            assert done == [("q1", {"answer": "8080"})]
            assert errors == [("q2", "workflow inactive")]

    play(scenario)


def test_starts_are_sent_queued_during_an_outage_replayed_and_bounded() -> None:
    async def scenario() -> None:
        server = FakeFermion()
        async with running(server, [], queue_size=2) as node:
            await until(lambda: node.connected, "connected")
            await node.start_workflow("ask-question", "s1", {"q": "port?"}, "run-7")
            await until(lambda: bool(server.of(Start)), "start")
            assert server.of(Start)[0] == Start("ask-question", "s1", "run-7", {"q": "port?"})

            # A send that fails is queued (the connection died under the node).
            sessions = server.sessions
            await server.cut()
            await until(lambda: server.sessions > sessions, "reconnected")
            await until(lambda: node.connected, "connected again")
            assert sum(isinstance(f, Auth) for f in server.frames) == 2

    play(scenario)

    async def outage() -> None:
        node = FermionNode("http://127.0.0.1:9", "a", "0", lambda: "t", reconnect_interval=0.01)
        await node.start_workflow("w", "q1")
        await node.start_workflow("w", "q2")
        assert node.pending_count == 2
        node._queue_size = 2
        with pytest.raises(FermionQueueFullError):
            await node.start_workflow("w", "q3")

        class Broken:
            async def send(self, message: str) -> None:
                raise ConnectionError("gone")

        node._pending.clear()
        node._ws = Broken()
        await node.start_workflow("w", "q4")
        assert node.pending_count == 1, "a failed send is queued"

    play(outage)


class Slow(SkillHandler):
    """Reports a phase, waits for :attr:`go`, reports again, then answers: a task that outlives its connection."""

    action = "SLOW"

    def __init__(self) -> None:
        self.started = asyncio.Event()
        self.go = asyncio.Event()

    async def handle(self, context: TaskContext) -> Mapping[str, Any] | None:
        await context.progress({"phase": "read"})
        self.started.set()
        await self.go.wait()
        await context.progress({"phase": "write"})
        return {"text": "done"}


def test_a_task_that_outlives_its_connection_delivers_on_the_next_one() -> None:
    async def scenario() -> None:
        server = FakeFermion()
        slow = Slow()
        async with running(server, [slow], heartbeat_interval=0) as node:
            await until(lambda: node.connected, "connected")
            await server.send(Command("r6", "g", "SLOW", {}, "Task_Slow"))
            await asyncio.wait_for(slow.started.wait(), 5)
            sessions = server.sessions
            await server.cut()
            await until(lambda: not node.connected, "disconnected")
            slow.go.set()
            await until(lambda: server.sessions > sessions, "reconnected")
            await until(lambda: bool(server.of(Result)), "the result on the new connection")
            assert server.of(Result)[0].payload == {"text": "done"}
            assert [p.data for p in server.of(Progress)] == [{"phase": "read"}, {"phase": "write"}]
            assert node.outbox_count == 0

    play(scenario)

    async def outage() -> None:
        node = FermionNode("http://127.0.0.1:9", "a", "0", lambda: "t", queue_size=2)
        command = Command("c", None, RUN)

        class Broken:
            async def send(self, message: str) -> None:
                raise ConnectionError("gone")

        node._ws = Broken()
        await node._deliver(Progress.of(command, None, {"phase": "a"}))
        node._ws = None
        await node._deliver(Result.ok(command, {}))
        await node._deliver(Result.ok(command, {"n": 2}))
        assert node.outbox_count == 2, "a full outbox drops its oldest progress first"
        assert all(isinstance(m, Result) for m in node._outbox)
        await node._deliver(Result.ok(command, {"n": 3}))
        assert [m.payload for m in node._outbox] == [{"n": 2}, {"n": 3}]

    play(outage)


def test_queued_starts_are_replayed_after_auth_and_hello() -> None:
    async def scenario() -> None:
        server = FakeFermion()
        node_holder: list[FermionNode] = []

        def token() -> str | None:
            return "test-token" if node_holder and node_holder[0].pending_count else None

        async with running(server, [], token=token) as node:
            node_holder.append(node)
            await asyncio.sleep(0.1)
            assert not node.connected, "no token yet: no connection"
            await node.start_workflow("w", "late")
            await until(lambda: bool(server.of(Start)), "replayed start")
            assert [type(f).__name__ for f in server.frames[:3]] == ["Auth", "Hello", "Start"]
            assert node.pending_count == 0

    play(scenario)


def test_busy_is_a_kind_the_handler_may_raise() -> None:
    assert BUSY == "busy"
    assert SkillFailure(BUSY, "model loaded").error_kind == "busy"
    assert json.loads(to_json(Result.failure(Command("c", None, RUN), "x", BUSY)))["errorKind"] == "busy"


def test_edge_paths_of_the_node() -> None:
    with pytest.raises(ValueError, match="HH:mm"):
        Window("07:00:00", "08:00")

    async def scenario() -> None:
        idle = FermionNode("http://127.0.0.1:9", "a", "0", lambda: "t")
        await idle.stop()
        await asyncio.wait_for(idle.run(), 1)  # stopped before it started: returns at once

        async def failing(_msg: Any) -> None:
            raise ConnectionError("gone")

        await fermion._safe(failing, Progress("c", None, RUN))  # logged, never raised

        server = FakeFermion()
        run = Run()
        async with running(server, [run], heartbeat_interval=0) as node:
            await until(lambda: len(server.frames) >= 2, "hello")
            await server.send(Command("k3", "g", RUN, {}, "Task_Run"))
            await asyncio.wait_for(run.started.wait(), 5)
            # A cancel without step id finds the task by its instance.
            await server.send(Cancel("k3", None, RUN, "by instance", False))
            await until(lambda: bool(server.of(Result)), "interrupted")
            assert not any(p.data is None for p in server.of(Progress)), "no heartbeat when disabled"

            second = Run()
            node._handlers[RUN] = second
            await server.send(Command("k4", "g", RUN, {}, "Task_Run"))
            await asyncio.wait_for(second.started.wait(), 5)
        assert not node._tasks, "stop cancels the running tasks"

    play(scenario)


def test_the_node_announces_its_matrix_version_from_the_argument_then_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    def node(**options: Any) -> FermionNode:
        return FermionNode("http://127.0.0.1:1", "tracker", "0", lambda: None, **options)

    monkeypatch.delenv(ENV_MATRIX, raising=False)
    assert ENV_MATRIX == "GLUONIFY_FERMION_CLIENT_MATRIX"
    assert node().hello().matrix is None, "neither: nothing announced"
    assert node(matrix="0.9.5").hello().matrix == "0.9.5"
    monkeypatch.setenv(ENV_MATRIX, " 0.9.6 ")
    assert node().hello().matrix == "0.9.6"
    assert node(matrix=" ").hello().matrix == "0.9.6", "a blank argument falls back to the environment"
    assert node(matrix="0.9.5").hello().matrix == "0.9.5", "the argument comes first"
    monkeypatch.setenv(ENV_MATRIX, "  ")
    assert node().hello().matrix is None, "a blank variable is no announcement"


def test_the_matrix_version_travels_in_the_hello_frame(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(ENV_MATRIX, raising=False)

    async def scenario() -> None:
        server = FakeFermion()
        async with running(server, [Echo()], matrix="0.9.5"):
            await until(lambda: len(server.frames) >= 2, "auth and hello")
            hello = server.frames[1]
            assert isinstance(hello, Hello)
            assert hello.matrix == "0.9.5"

    play(scenario)


@pytest.mark.parametrize(
    ("configured", "announced"),
    [("0.9.4", "0.9.4"), (" 0.9.4 ", "0.9.4"), ("01.2.3", "1.2.3"), ("0.09.0005", "0.9.5"), ("9999.0.10", "9999.0.10")],
)
def test_a_release_matrix_version_is_announced_in_its_canonical_form(
    configured: str, announced: str, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.delenv(ENV_MATRIX, raising=False)
    caplog.set_level(logging.DEBUG, logger="gluonify.fermion")
    node = FermionNode("http://127.0.0.1:1", "tracker", "0", lambda: None, matrix=configured)
    assert node.hello().matrix == announced
    assert [(r.levelno, r.getMessage()) for r in caplog.records] == [
        (logging.INFO, f"fermion-node=matrix version={announced} announced (configured {configured.strip()})")
    ]


DEV_MODE = "(expected in dev mode)"


@pytest.mark.parametrize("configured", ["@gluonify.matrix.version@", "${gluonify.matrix.version}", " @gluonify.matrix.version@ "])
def test_an_unfiltered_placeholder_is_announced_as_nothing_with_one_info_line(
    configured: str, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setenv(ENV_MATRIX, configured)
    caplog.set_level(logging.DEBUG, logger="gluonify.fermion")
    node = FermionNode("http://127.0.0.1:1", "tracker", "0", lambda: None)
    assert node.hello().matrix is None
    node.hello()
    assert [(r.levelno, r.getMessage()) for r in caplog.records] == [
        (
            logging.INFO,
            f"fermion-node=matrix value={configured.strip()} is an unfiltered placeholder {DEV_MODE}, nothing announced",
        )
    ], "one line, at construction"


@pytest.mark.parametrize(
    "configured",
    ["1.2", "1.2.3-rc1", "1.2.3.4", "[1.0.0,2.0.0)", "1..2", "12345.0.0", "+1.2.3", "v1.2.3", "@", "${x", "\u0661.\u0662.\u0663"],
)
def test_any_other_matrix_value_is_announced_as_nothing_with_one_warning(
    configured: str, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.delenv(ENV_MATRIX, raising=False)
    caplog.set_level(logging.DEBUG, logger="gluonify.fermion")
    node = FermionNode("http://127.0.0.1:1", "tracker", "0", lambda: None, matrix=configured)
    assert node.hello().matrix is None
    assert [(r.levelno, r.getMessage()) for r in caplog.records] == [
        (
            logging.WARNING,
            f"fermion-node=matrix value={configured} is not a release version x.y.z (one to four digits each), nothing announced",
        )
    ]


@pytest.mark.parametrize("configured", [None, "", "   "])
def test_no_matrix_version_logs_only_at_debug(
    configured: str | None, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.delenv(ENV_MATRIX, raising=False)
    caplog.set_level(logging.DEBUG, logger="gluonify.fermion")
    node = FermionNode("http://127.0.0.1:1", "tracker", "0", lambda: None, matrix=configured)
    assert node.hello().matrix is None
    assert [(r.levelno, r.getMessage()) for r in caplog.records] == [
        (logging.DEBUG, "fermion-node=matrix none configured, nothing announced")
    ]


def test_a_hello_built_by_hand_keeps_any_matrix_text() -> None:
    assert Hello("a", "n", matrix="1.2.3-rc1").matrix == "1.2.3-rc1", "the contract is unchanged: only the node filters"


class Entries(SkillHandler):
    """Each task reports its number ``n``, then waits for its release (a success) or its cancel (a failure "stopped <n>")."""

    action = "ENTRY"

    def __init__(self) -> None:
        self.started: list[str] = []
        self.release: dict[str, asyncio.Event] = {}

    def gate(self, n: str) -> asyncio.Event:
        return self.release.setdefault(n, asyncio.Event())

    async def handle(self, context: TaskContext) -> Mapping[str, Any] | None:
        n = str(context.payload["n"])
        await context.progress({"n": n})
        self.started.append(n)
        waits = {asyncio.create_task(context.cancelled.wait()), asyncio.create_task(self.gate(n).wait())}
        _, pending = await asyncio.wait(waits, return_when=asyncio.FIRST_COMPLETED)
        for wait in pending:
            wait.cancel()
        if context.cancelled.is_set():
            raise SkillFailure(INTERRUPTED, f"stopped {n}")
        return {"n": n}


def entry(correlation_id: str, n: str, task_id: str | None, step_id: str = "Task_S") -> Command:
    return Command(correlation_id, "g", "ENTRY", {"n": n}, step_id, task_id)


async def answer(server: FakeFermion, error: str) -> Result:
    """The result whose error is ``error`` (a handler's "stopped <n>" or an acknowledgement's reason)."""
    await until(lambda: any(r.error == error for r in server.of(Result)), error)
    return next(r for r in server.of(Result) if r.error == error)


def test_results_heartbeats_and_events_echo_the_command_task_id() -> None:
    async def scenario() -> None:
        server = FakeFermion()
        entries = Entries()
        async with running(server, [entries], heartbeat_interval=0.02):
            await until(lambda: len(server.frames) >= 2, "hello")
            await server.send(entry("e1", "1", "t-1"))
            await until(lambda: sum(p.correlation_id == "e1" and p.data is None for p in server.of(Progress)) >= 2, "heartbeats")
            entries.gate("1").set()
            await until(lambda: any(r.correlation_id == "e1" for r in server.of(Result)), "e1 result")
            await server.send(entry("e2", "2", None))
            await server.send(Command("e3", "g", "NOPE", {}, "Task_S", "t-3"))
            entries.gate("2").set()
            await until(lambda: len(server.of(Result)) == 3, "three results")
            by = {r.correlation_id: r for r in server.of(Result)}
            assert (by["e1"].success, by["e1"].task_id, by["e1"].payload) == (True, "t-1", {"n": "1"})
            assert (by["e2"].success, by["e2"].task_id) == (True, None)
            assert (by["e3"].error_kind, by["e3"].task_id) == ("NO_HANDLER", "t-3")
            progress = {p.correlation_id: set() for p in server.of(Progress)}
            for p in server.of(Progress):
                progress[p.correlation_id].add(p.task_id)
            assert progress == {"e1": {"t-1"}, "e2": {None}}
            assert any(p.data == {"n": "1"} for p in server.of(Progress)), "the handler's event"

    play(scenario)


def test_two_entries_of_one_step_run_at_once_and_a_cancel_stops_only_its_own() -> None:
    async def scenario() -> None:
        server = FakeFermion()
        entries = Entries()
        async with running(server, [entries], heartbeat_interval=0):
            await until(lambda: len(server.frames) >= 2, "hello")
            await server.send(entry("c1", "1", "t-1"))
            await server.send(entry("c1", "2", "t-2"))
            await until(lambda: len(entries.started) == 2, "both entries run")
            await server.send(Cancel("c1", "Task_S", "ENTRY", "superseded", False, "t-1"))
            stopped = await answer(server, "stopped 1")
            assert (stopped.error_kind, stopped.task_id) == (INTERRUPTED, "t-1")
            # an entry that does not run here is acknowledged at once; t-2 (another entry) is not stopped in its place
            await server.send(Cancel("c1", "Task_S", "ENTRY", "not here", False, "t-9"))
            ack = await answer(server, "not here")
            assert (ack.success, ack.error_kind, ack.step_id, ack.task_id) == (False, INTERRUPTED, "Task_S", "t-9")
            await server.send(Cancel("c1", "Task_S", "ENTRY", "deleted", False, "t-2"))
            assert (await answer(server, "stopped 2")).task_id == "t-2"

    play(scenario)


def test_the_end_of_a_task_removes_only_its_own_registration() -> None:
    async def scenario() -> None:
        server = FakeFermion()
        entries = Entries()
        async with running(server, [entries], heartbeat_interval=0):
            await until(lambda: len(server.frames) >= 2, "hello")
            await server.send(entry("c2", "3", "t-3"))
            await until(lambda: entries.started == ["3"], "first delivery")
            await server.send(entry("c2", "4", "t-3"))  # the same entry delivered again: its registration replaces the first
            await until(lambda: entries.started == ["3", "4"], "second delivery")
            entries.gate("3").set()
            await until(lambda: bool(server.of(Result)), "the first delivery ends")
            await server.send(Cancel("c2", "Task_S", "ENTRY", "deleted", False, "t-3"))
            assert (await answer(server, "stopped 4")).task_id == "t-3"

    play(scenario)


def test_a_cancel_finds_a_task_started_without_an_entry_and_an_entry_by_its_step_or_instance() -> None:
    async def scenario() -> None:
        server = FakeFermion()
        entries = Entries()
        async with running(server, [entries], heartbeat_interval=0):
            await until(lambda: len(server.frames) >= 2, "hello")
            await server.send(entry("c3", "5", None))
            await server.send(entry("c4", "6", "t-6"))
            await server.send(entry("c5", "7", "t-7"))
            await until(lambda: len(entries.started) == 3, "three tasks run")
            # a cancel naming an entry stops a task started without one (a command sent before fermion named its entries)
            await server.send(Cancel("c3", "Task_S", "ENTRY", "deleted", False, "t-5"))
            assert (await answer(server, "stopped 5")).task_id is None
            # a cancel without an entry: by instance and step, else by instance
            await server.send(Cancel("c4", "Task_Other", "ENTRY", "wrong step", False))
            assert (await answer(server, "wrong step")).task_id is None
            await server.send(Cancel("c4", "Task_S", "ENTRY", "deleted", False))
            assert (await answer(server, "stopped 6")).task_id == "t-6"
            await server.send(Cancel("c5", None, "ENTRY", "deleted", False))
            assert (await answer(server, "stopped 7")).task_id == "t-7"

    play(scenario)
