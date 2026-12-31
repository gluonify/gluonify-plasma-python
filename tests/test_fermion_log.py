"""What FermionNode never lets into a log line, a representation or an exception: the token and the user part of its address."""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import logging.config
import ssl
import traceback
from collections.abc import Callable, Iterator
from dataclasses import replace
from typing import Any

import pytest
from test_fermion_frames import Answers, StrictServer, command, noise, play, until
from websockets.exceptions import InvalidURI

from gluonify import fermion
from gluonify.fermion import Cancel, FermionNode, Result, SkillFailure, Start, to_json, ws_url

TOKEN = "marker-token-9f3a"
PASSWORD = "marker-password-7c1e"
USER = "marker-user"
SECRETS = (TOKEN, PASSWORD, USER, base64.b64encode(f"{USER}:{PASSWORD}".encode()).decode())
WITH_USER = f"//{USER}:{PASSWORD}@"


class Everything(logging.Handler):
    """Keeps each record as a formatter would write it, traceback included, and its arguments. Not those of ``websockets.server``:
    the peer of these tests lives in this process, and its own library writes what it receives."""

    def __init__(self) -> None:
        super().__init__(logging.NOTSET)
        self.lines: list[str] = []
        self.messages: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        if record.name == "gluonify.fermion":
            self.messages.append(record.getMessage())
        if record.name != "websockets.server":
            self.lines.append(f"{record.levelname} {record.name} {self.format(record)} {record.args!r}")

    @property
    def text(self) -> str:
        return "\n".join(self.lines)


def every_logger_at_debug(handler: logging.Handler) -> None:
    root = logging.getLogger()
    root.setLevel(logging.DEBUG)
    if handler not in root.handlers:
        root.addHandler(handler)
    for name in ["websockets", "websockets.client", "gluonify.fermion", "asyncio"]:
        logging.getLogger(name).setLevel(logging.DEBUG)


@pytest.fixture
def logged() -> Iterator[Everything]:
    names = [None, "websockets", "websockets.client", "gluonify.fermion", "asyncio"]
    before = {name: logging.getLogger(name).level for name in names}
    handler = Everything()
    every_logger_at_debug(handler)
    yield handler
    logging.getLogger().removeHandler(handler)
    for name, level in before.items():
        logging.getLogger(name).setLevel(level)


def clean(text: str) -> None:
    assert [secret for secret in SECRETS if secret in text] == []


def dict_config(handler: Everything) -> None:
    loggers = {name: {"level": "DEBUG"} for name in ("websockets", "websockets.client")}
    logging.config.dictConfig({"version": 1, "incremental": True, "loggers": loggers, "root": {"level": "DEBUG"}})
    every_logger_at_debug(handler)


@pytest.mark.parametrize("configure", [lambda _: None, every_logger_at_debug, dict_config], ids=["before", "levels", "dict"])
def test_neither_the_token_nor_the_password_is_logged_whatever_the_level(
    logged: Everything, configure: Callable[[Everything], None]
) -> None:
    async def scenario() -> None:
        asyncio.get_running_loop().set_debug(True)
        asyncio.get_running_loop().slow_callback_duration = 0  # asyncio then describes each callback
        server = StrictServer()
        async with server.listening() as url:
            node = FermionNode(
                url.replace("//", WITH_USER, 1),
                "app",
                "1",
                lambda: TOKEN,
                [Answers()],
                reconnect_interval=0.01,
                heartbeat_interval=0,
            )
            running = asyncio.create_task(node.run())
            await until(lambda: node.connected, "the connection")
            configure(logged)
            assert "/ws/fermion/app-1" in logged.text
            await node.start_workflow("w", "s1")
            await server.connections[0].send(to_json(command()))
            await until(lambda: bool(server.of(Result) and server.of(Start)), "the frames")
            server.connections[0].transport.abort()
            await until(lambda: node.sessions == 2 and len(server.connections) == 2, "the next connection")
            clean(repr(node))
            await node.stop()
            await asyncio.wait_for(running, 5)
        assert any(TOKEN in message for message in server.messages), "it was sent"
        assert server.connections[0].request.headers["Authorization"].startswith("Basic "), "so was the password"

    play(scenario)
    clean(logged.text)
    assert "fermion-node=connected url=ws://127.0.0.1:" in logged.text, "the address is still told"


def test_the_library_still_says_what_is_above_debug(logged: Everything) -> None:
    async def scenario() -> None:
        server = StrictServer()
        async with server.listening() as url:
            node = FermionNode(url, "app", "1", lambda: TOKEN, [Answers()], heartbeat_interval=0)
            running = asyncio.create_task(node.run())
            await until(lambda: node.connected, "the connection")
            node._ws.logger.debug("a detail")
            node._ws.logger.warning("a %s", "warning")
            await node.stop()
            await asyncio.wait_for(running, 5)

    play(scenario)
    assert "WARNING websockets.client a warning" in logged.text
    assert "a detail" not in logged.text


@pytest.mark.parametrize(
    "url",
    [
        f"ws:{WITH_USER}127.0.0.1:9",  # refused
        f"wss:{WITH_USER}127.0.0.1:x",  # the error quotes the port
        f"wss://{USER}:{PASSWORD}/more@127.0.0.1",  # a raw / : the password is read as the port
        f"wss://{USER}:more@{PASSWORD}@127.0.0.1:9",
        f"wss://{USER}:{PASSWORD}?more@127.0.0.1:9",  # the address is cut at the ?, and keeps no @
        f"wss://{USER}:{PASSWORD}#more@127.0.0.1:9",
        f"wss://{PASSWORD}@127.0.0.1:9",  # a user alone: the library's error quotes the address
    ],
)
def test_an_address_that_fails_is_told_without_its_user_part(logged: Everything, url: str) -> None:
    async def scenario() -> None:
        node = FermionNode(url, "app", "1", lambda: TOKEN, reconnect_interval=0.01)
        running = asyncio.create_task(node.run())
        await until(lambda: "fermion-node=connect " in logged.text, "the failure")
        clean(repr(node))
        await node.stop()
        await asyncio.wait_for(running, 5)

    play(scenario)
    clean(logged.text)
    assert "fermion-node=connect url=ws" in logged.text


def test_an_error_of_a_connector_that_quotes_the_address_is_told_without_its_user_part(logged: Everything) -> None:
    def refuses(url: str) -> Any:
        raise RuntimeError(f"cannot open {url} through http://{USER}:{PASSWORD}@proxy:3128")

    async def scenario() -> None:
        node = FermionNode(f"wss:{WITH_USER}fermion", "app", "me@host", lambda: TOKEN, connector=refuses)
        running = asyncio.create_task(node.run())
        await until(lambda: "cannot open" in logged.text, "the failure")
        await node.stop()
        await asyncio.wait_for(running, 5)

    play(scenario)
    clean(logged.text)
    assert "url=wss://fermion/ws/fermion/app-me@host" in logged.text


@pytest.mark.parametrize(
    "url",
    [
        f"http:{WITH_USER}example.com",
        f"ftp:{WITH_USER}host",
        f"http://{USER}:{PASSWORD}/more@127.0.0.1",
        f"https:{WITH_USER}[::1",
        f"https:{WITH_USER}host\u2100",
        f"{USER}:{PASSWORD}@host",
    ],
)
def test_a_refused_address_is_named_without_its_user_part(url: str) -> None:
    with pytest.raises(ValueError, match="fermion URL") as refused:
        ws_url(url, "app", "1")
    clean("".join(traceback.format_exception(refused.value)))


def test_the_connection_still_uses_the_whole_address() -> None:
    assert ws_url(f"https:{WITH_USER}host", "app", "1") == f"wss:{WITH_USER}host/ws/fermion/app-1"


def failure(logged: Everything, url: str, connector: Any = None) -> str:
    """The first line of a node that cannot connect to ``url``."""

    async def scenario() -> None:
        options = {} if connector is None else {"connector": connector}
        node = FermionNode(url, "app", "1", lambda: TOKEN, reconnect_interval=0.01, **options)
        running = asyncio.create_task(node.run())
        await until(lambda: "fermion-node=connect " in logged.text, "the failure")
        await node.stop()
        await asyncio.wait_for(running, 5)

    play(scenario)
    clean(logged.text)
    return next(line for line in logged.lines if "fermion-node=connect " in line)


@pytest.fixture
def no_proxy(monkeypatch: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    for scheme in ("ws", "wss", "http", "https", "all", "socks", "no"):
        monkeypatch.delenv(f"{scheme}_proxy", raising=False)
        monkeypatch.delenv(f"{scheme}_PROXY".upper(), raising=False)
    monkeypatch.setenv("no_proxy", "nothing.invalid")  # else a loopback address is never asked through a proxy
    return monkeypatch


@pytest.mark.parametrize(
    "proxy",
    [
        f"{USER}:{PASSWORD}@proxy:3128",
        f"{USER}:{PASSWORD} with a space@proxy:3128",
        f"{USER}:with a space {PASSWORD}@proxy:3128",
        f"{PASSWORD}@proxy:3128",
        f"http://{USER}:{PASSWORD}@proxy:3128/path",
        f"http://{USER}:more@{PASSWORD}@proxy:3128/path",
        f"http://{USER}:{PASSWORD}/more@proxy:3128",
        f"http://{USER}:{PASSWORD}#more@proxy:3128",
        f"http://{PASSWORD}@proxy:3128",
        f"ftp://{USER}:{PASSWORD}@proxy:3128",
        f"//{USER}:{PASSWORD}@proxy:3128",
        f"{USER}:{PASSWORD}://more@proxy:3128",
        f"{USER}:more://{PASSWORD}@proxy:3128",
        f"//{USER}:{PASSWORD}://more@proxy:3128",
        f"{PASSWORD}/x://more@proxy:3128",
        f"http:{USER}:{PASSWORD}://more@proxy:3128",
    ],
)
@pytest.mark.parametrize("variable", ["https_proxy", "HTTPS_PROXY", "wss_proxy", "WSS_PROXY", "socks_proxy", "SOCKS_PROXY"])
def test_the_password_of_a_proxy_is_never_told(
    logged: Everything, no_proxy: pytest.MonkeyPatch, variable: str, proxy: str
) -> None:
    no_proxy.setenv(variable, proxy)
    assert "url=wss://127.0.0.1:9/ws/fermion/app-1 error=" in failure(logged, "wss://127.0.0.1:9")


@pytest.mark.parametrize("variable", ["http_proxy", "HTTP_PROXY", "ws_proxy", "all_proxy", "ALL_PROXY"])
def test_the_other_proxy_variables_neither(logged: Everything, no_proxy: pytest.MonkeyPatch, variable: str) -> None:
    no_proxy.setenv(variable, f"{USER}:{PASSWORD}@proxy:3128")
    failure(logged, "ws://127.0.0.1:9")


def test_a_refused_proxy_is_still_named(logged: Everything, no_proxy: pytest.MonkeyPatch) -> None:
    no_proxy.setenv("https_proxy", f"{USER}:{PASSWORD}@proxy:3128")
    assert "InvalidProxy: ...proxy:3128 isn't a valid proxy" in failure(logged, "wss://127.0.0.1:9")


def test_no_proxy_is_still_followed(logged: Everything, no_proxy: pytest.MonkeyPatch) -> None:
    no_proxy.setenv("https_proxy", f"{USER}:{PASSWORD}@proxy:3128")
    no_proxy.setenv("no_proxy", "127.0.0.1")
    assert "proxy" not in failure(logged, "wss://127.0.0.1:9")


def test_a_password_with_a_space_is_not_told_by_an_error_on_another_address(logged: Everything) -> None:
    def redirects(url: str) -> Any:
        raise InvalidURI(url.replace("/ws/fermion/app-1", "/other"), "it is not one")

    line = failure(logged, f"wss://{USER}:with a space {PASSWORD}@fermion", redirects)
    assert "wss://fermion/other isn't a valid URI" in line


@pytest.mark.parametrize("user", ["", f"{USER}:{PASSWORD}@"])
def test_the_reason_of_a_tls_failure_is_told(logged: Everything, user: str) -> None:
    def refuses(url: str) -> Any:
        raise ssl.SSLCertVerificationError(1, "certificate verify failed: certificate has expired")

    assert "certificate has expired" in failure(logged, f"wss://{user}fermion", refuses)


def test_an_error_that_quotes_two_addresses_tells_neither_user_part(logged: Everything) -> None:
    def refuses(url: str) -> Any:
        raise RuntimeError(f"via {USER}:{PASSWORD}@proxy to https://x@y")

    assert "error=RuntimeError: ...y" in failure(logged, "wss://fermion", refuses)


@pytest.mark.parametrize("mark", ["?", "#", "/?", "/path?"])
def test_what_follows_the_path_of_the_address_is_not_told(logged: Everything, mark: str) -> None:
    def refuses(url: str) -> Any:
        raise RuntimeError(f"cannot open {url}")

    url = f"wss://fermion{mark}token={TOKEN}"
    clean(repr(FermionNode(url, "app", "1", lambda: TOKEN)))
    line = failure(logged, url, refuses)
    assert f"url=wss://fermion{mark[:-1].rstrip('/')}/ws/fermion/app-1 error=cannot open wss://fermion" in line


def test_a_port_that_is_a_piece_of_a_password_is_not_told(logged: Everything) -> None:
    def redirects(url: str) -> Any:
        raise ValueError(f"Port could not be cast to integer value as '{PASSWORD}'")  # of an address badly cut

    assert "the port is not a number" in failure(logged, "wss://fermion", redirects)


def test_an_error_without_a_text_is_told_by_its_type(logged: Everything) -> None:
    def refuses(url: str) -> Any:
        raise TimeoutError

    assert "error=TimeoutError" in failure(logged, "wss://fermion", refuses)


# ----- one line per frame -----


def test_each_frame_leaves_one_debug_line_with_its_type_its_ids_and_its_size(logged: Everything) -> None:
    sent: list[str] = []

    async def scenario() -> None:
        server = StrictServer()
        async with server.listening() as url:
            node = FermionNode(url, "app", "1", lambda: TOKEN, [Answers("marker-result")], heartbeat_interval=0)
            running = asyncio.create_task(node.run())
            await until(lambda: node.connected, "the connection")
            await node.start_workflow("w", "s1", {"text": "marker-payload"})
            await node._send_beat(command())
            text = to_json(replace(command(), payload={"text": "marker-task"}))
            await server.connections[0].send(text)
            sent.append(text)
            await server.connections[0].send(to_json(Cancel("c-other", "s", "A", "stopped", task_id="t-other")))
            await until(lambda: len(server.of(Result)) == 2, "the frames")
            sent.extend(server.messages)
            await node.stop()
            await asyncio.wait_for(running, 5)

    play(scenario)
    lines = [line.partition(" (")[0] for line in logged.lines if "fermion-node=frame-" in line]
    assert all(line.startswith("DEBUG gluonify.fermion ") for line in lines)
    told = [line.removeprefix("DEBUG gluonify.fermion fermion-node=") for line in lines]
    kinds = [line.split(" correlationId")[0].removeprefix("frame-") for line in told]
    out = ["out type=" + kind for kind in ("auth", "hello", "progress", "result", "result", "start")]
    assert sorted(kinds) == ["in type=cancel", "in type=command", *out]
    c = command()
    assert f"frame-in type=command correlationId={c.correlation_id} taskId={c.task_id} bytes={len(sent[0].encode())}" in told
    start = next(m for m in sent if '"t":"start"' in m)
    assert f"frame-out type=start correlationId=s1 taskId=None bytes={len(start.encode())}" in told
    assert [w for w in ("marker-result", "marker-payload", "marker-task", TOKEN) if w in logged.text] == []


@pytest.mark.parametrize("kind", ["start", "progress", "result"])
def test_a_frame_has_its_line_when_its_turn_comes(logged: Everything, kind: str) -> None:
    async def scenario() -> None:
        server = StrictServer(None)
        config = fermion.FermionClientConfig(send_timeout=0.1)
        async with server.listening() as url:
            node = FermionNode(url, "app", "1", lambda: TOKEN, [Answers()], heartbeat_interval=0, config=config)
            running = asyncio.create_task(node.run())
            await until(lambda: node.connected, "the connection")
            peer = server.connections[0]
            peer.transport.pause_reading()
            first = Result.ok(replace(command(), correlation_id="long"), {"text": noise(8_000_000)})
            await node._deliver(first)  # given up, its rest is still leaving
            if kind == "start":
                await node.start_workflow("w", "late")
            elif kind == "progress":
                await node._send_progress(fermion.Progress.of(replace(command(), correlation_id="late")))
            else:
                await node._deliver(Result.ok(replace(command(), correlation_id="late", task_id="t-2"), {"text": noise(60_000)}))
            assert "type=result correlationId=long" in logged.text
            assert f"frame-out type={kind} correlationId=late" not in logged.text
            peer.transport.abort()
            await node.stop()
            await asyncio.wait_for(running, 5)

    play(scenario)


def test_a_frame_is_not_measured_when_nobody_reads_its_line(logged: Everything) -> None:
    logging.getLogger("gluonify.fermion").setLevel(logging.INFO)
    fermion._trace("in", None, None)  # type: ignore[arg-type]
    assert logged.messages == []


# ----- what the other side writes -----


FORGED = "c1\r\nWARNING forged\x1b[2J\u2028"


def test_an_id_or_a_text_of_the_other_side_cannot_forge_a_line(logged: Everything) -> None:
    class Fails(Answers):
        async def handle(self, context: Any) -> dict[str, Any]:
            raise SkillFailure(FORGED, FORGED)

    async def scenario() -> None:
        server = StrictServer()
        async with server.listening() as url:
            node = FermionNode(url, "app", "1", lambda: TOKEN, [Fails()], heartbeat_interval=0, reconnect_interval=0.01)
            running = asyncio.create_task(node.run())
            await until(lambda: node.connected, "the connection")
            peer = server.connections[0]
            forged = replace(command(), correlation_id=FORGED, step_id=FORGED, task_id=FORGED)
            await node._deliver(Result.ok(replace(forged, task_id="known"), {}))
            for frame in (
                forged,
                replace(forged, task_id="known"),
                replace(forged, action=FORGED),
                Cancel(FORGED, FORGED, FORGED, FORGED, task_id="t-other"),
            ):
                await peer.send(to_json(frame))
            await peer.send(json.dumps({"t": FORGED}))
            await until(lambda: len(server.of(Result)) == 5 and "unknown frame type" in logged.text, "the answers")
            await peer.send(json.dumps({"t": "error", "message": FORGED}))
            await until(lambda: "fermion-node=ended" in logged.text, "the end")
            await node._deliver(Result.failure(forged, FORGED, FORGED))
            await node.stop()
            await asyncio.wait_for(running, 5)

    play(scenario)
    messages = [m for m in logged.messages if "forged" in m]
    assert len({m.split(" ")[0].split(" correlationId")[0] for m in messages}) >= 5
    assert [m for m in messages if not m.isprintable()] == []


def test_a_long_text_of_the_other_side_is_cut(logged: Everything) -> None:
    logging.getLogger("gluonify.fermion").warning("a %s %d %s", "x" * 5_000, 3, None)
    assert logged.messages[-1] == "a " + "x" * 500 + "... 3 None"
