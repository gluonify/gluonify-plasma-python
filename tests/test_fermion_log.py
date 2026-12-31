"""What FermionNode never lets into a log line, a representation or an exception: the token and the user part of its address."""

from __future__ import annotations

import asyncio
import base64
import logging
import logging.config
import traceback
from collections.abc import Callable, Iterator
from typing import Any

import pytest
from test_fermion_frames import Answers, StrictServer, command, play, until

from gluonify.fermion import FermionNode, Result, Start, to_json, ws_url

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

    def emit(self, record: logging.LogRecord) -> None:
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
        f"wss://{USER}:{PASSWORD}@more@127.0.0.1:9",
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
