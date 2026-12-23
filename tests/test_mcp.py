"""MCP tools of an application: tools/list, tools/call, identity, write right, limits, errors, marker."""

from __future__ import annotations

import asyncio
import json
import tomllib
from pathlib import Path
from typing import Any

import pytest
from conftest import FakeCharm
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import BaseModel, Field

from gluonify import CharmVerifier, GluonifyServices, Principal, markers
from gluonify.fastapi import WRITE_ROLE, GluonifyAuth, McpRegistry, create_app, mcp_tool
from gluonify.fastapi import mcp as mcp_module

ISS = "https://id.gluonify.lan/realms/gluonify"
ROOT = Path(__file__).resolve().parents[1]


class Echo(BaseModel):
    text: str = Field(min_length=1, max_length=20)
    times: int = 1


def build(charm: FakeCharm, reg: McpRegistry) -> FastAPI:
    auth = GluonifyAuth(lambda: CharmVerifier("u", audience="gluonify-source", issuer=ISS, fetch=charm.jwks))
    return create_app("test", audience="gluonify-source", services=GluonifyServices({}), auth=auth, mcp=reg)


@pytest.fixture
def reg() -> McpRegistry:
    r = McpRegistry()

    @r.tool(name="echo", description="Repeats a text.")
    def echo(args: Echo) -> dict[str, Any]:
        return {"text": args.text * args.times}

    @r.tool(name="whoami", description="The caller.")
    async def whoami(p: Principal) -> str:
        return p.subject

    @r.tool(name="raw", description="Raw arguments.", input_schema={"type": "object", "properties": {"a": {"type": "integer"}}})
    def raw(arguments: dict[str, Any]) -> list[int]:
        return [arguments.get("a", 0)]

    @r.tool(name="reset_counter", description="Resets the counter.", write=True)
    def reset() -> str:
        return "done"

    @r.tool(name="boom", description="Fails.")
    def boom() -> str:
        raise RuntimeError("secret detail")

    @r.tool(name="big", description="Large response.")
    def big() -> str:
        return "x" * (mcp_module.MAX_RESPONSE_BYTES + 1)

    @r.tool(name="opaque", description="Not serialisable.")
    def opaque() -> object:
        return object()

    return r


def prism(charm: FakeCharm, **kw: Any) -> str:
    """A token like the application-to-service token of Prism."""
    return charm.token(gluonify_kind="service", gluonify_app="prism", **kw)


def rpc(c: TestClient, token: str | None, method: str, params: Any = None, id_: Any = 1, **kw: Any) -> Any:
    body: dict[str, Any] = {"jsonrpc": "2.0", "id": id_, "method": method}
    if params is not None:
        body["params"] = params
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    return c.post("/mcp", json=body, headers=headers, **kw)


def call(c: TestClient, token: str, name: str, arguments: Any = None) -> Any:
    params: dict[str, Any] = {"name": name}
    if arguments is not None:
        params["arguments"] = arguments
    return rpc(c, token, "tools/call", params)


@pytest.fixture
def client(charm: FakeCharm, reg: McpRegistry) -> TestClient:
    return TestClient(build(charm, reg))


def test_initialize(client: TestClient, charm: FakeCharm) -> None:
    r = rpc(client, prism(charm), "initialize", {"protocolVersion": "2025-03-26"}).json()
    assert r["id"] == 1
    assert r["result"]["protocolVersion"] == "2025-03-26"
    assert r["result"]["capabilities"] == {"tools": {"listChanged": False}}
    assert rpc(client, prism(charm), "initialize").json()["result"]["protocolVersion"] == "2025-06-18"


def test_tools_list_shape(client: TestClient, charm: FakeCharm) -> None:
    tools = rpc(client, prism(charm), "tools/list").json()["result"]["tools"]
    assert [t["name"] for t in tools] == ["big", "boom", "echo", "opaque", "raw", "reset_counter", "whoami"]
    echo = next(t for t in tools if t["name"] == "echo")
    assert echo["description"] == "Repeats a text."
    assert echo["inputSchema"]["type"] == "object"
    assert set(echo["inputSchema"]["properties"]) == {"text", "times"}
    assert echo["inputSchema"]["required"] == ["text"]
    assert echo["write"] is False
    assert echo["annotations"] == {"readOnlyHint": True}
    reset = next(t for t in tools if t["name"] == "reset_counter")
    assert reset["write"] is True
    assert reset["annotations"] == {"readOnlyHint": False}
    assert reset["inputSchema"] == {"type": "object", "properties": {}}
    assert next(t for t in tools if t["name"] == "raw")["inputSchema"]["properties"] == {"a": {"type": "integer"}}


def test_read_tool_call(client: TestClient, charm: FakeCharm) -> None:
    r = call(client, prism(charm, sub="prism"), "echo", {"text": "ab", "times": 2}).json()["result"]
    assert r["isError"] is False
    assert r["structuredContent"] == {"text": "abab"}
    assert r["content"] == [{"type": "text", "text": '{"text":"abab"}'}]
    assert call(client, prism(charm, sub="prism"), "whoami").json()["result"]["content"][0]["text"] == "prism"
    assert call(client, prism(charm), "raw", {"a": 7}).json()["result"]["content"][0]["text"] == "[7]"
    assert call(client, prism(charm), "whoami", None).status_code == 200
    null_args = rpc(client, prism(charm), "tools/call", {"name": "whoami", "arguments": None}).json()
    assert null_args["result"]["isError"] is False


def test_write_tool_needs_the_write_role(client: TestClient, charm: FakeCharm) -> None:
    r = call(client, prism(charm, roles=["gluonify:mcp:read"]), "reset_counter")
    assert r.status_code == 403
    assert r.json() == {"error": f"missing role: {WRITE_ROLE}"}
    assert call(client, prism(charm), "reset_counter").status_code == 403
    ok = call(client, prism(charm, roles=[WRITE_ROLE]), "reset_counter").json()["result"]
    assert ok["content"][0]["text"] == "done"
    # the write role does not matter for reads, and listing needs no write role
    assert call(client, prism(charm, roles=[WRITE_ROLE]), "whoami").status_code == 200
    assert WRITE_ROLE == "gluonify:mcp:write"


@pytest.mark.parametrize("header", [None, "", "Basic abc", "Bearer ", "Bearer not-a-jwt"])
def test_401_without_a_valid_token(client: TestClient, header: str | None) -> None:
    body = {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
    r = client.post("/mcp", json=body, headers={} if header is None else {"Authorization": header})
    assert r.status_code == 401
    assert r.headers["www-authenticate"] == "Bearer"


def test_wrong_audience_and_expired_are_401(client: TestClient, charm: FakeCharm) -> None:
    assert rpc(client, prism(charm, aud="other"), "tools/list").status_code == 401
    assert rpc(client, prism(charm, ttl=-600), "tools/list").status_code == 401


def test_unknown_method_and_tool(client: TestClient, charm: FakeCharm) -> None:
    e = rpc(client, prism(charm), "resources/list", id_="abc").json()
    assert e["id"] == "abc"
    assert e["error"]["code"] == -32601
    e = call(client, prism(charm), "nope").json()["error"]
    assert e["code"] == -32602
    assert "unknown tool" in e["message"]


def test_invalid_params(client: TestClient, charm: FakeCharm) -> None:
    t = prism(charm)
    assert rpc(client, t, "tools/call").json()["error"]["code"] == -32602
    assert rpc(client, t, "tools/call", {"name": 3}).json()["error"]["code"] == -32602
    assert rpc(client, t, "tools/call", {"name": "echo", "arguments": [1]}).json()["error"]["code"] == -32602
    e = call(client, t, "echo", {"text": ""}).json()["error"]
    assert e["code"] == -32602
    assert "text" in e["message"]
    assert call(client, t, "echo", {}).json()["error"]["code"] == -32602


def test_protocol_errors(client: TestClient, charm: FakeCharm) -> None:
    h = {"Authorization": f"Bearer {prism(charm)}"}
    assert client.post("/mcp", content=b"{not json", headers=h).json()["error"]["code"] == -32700
    assert client.post("/mcp", json=[1], headers=h).json()["error"]["code"] == -32600
    assert client.post("/mcp", json={"jsonrpc": "1.0", "id": 1, "method": "x"}, headers=h).json()["error"]["code"] == -32600
    assert client.post("/mcp", json={"jsonrpc": "2.0", "id": True, "method": "x"}, headers=h).json()["error"]["code"] == -32600
    n = client.post("/mcp", json={"jsonrpc": "2.0", "method": "notifications/initialized"}, headers=h)
    assert n.status_code == 202
    assert n.content == b""


def test_limits(client: TestClient, charm: FakeCharm) -> None:
    t = prism(charm)
    huge = {"text": "x" * (mcp_module.MAX_ARGUMENTS_BYTES + 1)}
    assert call(client, t, "echo", huge).json()["error"]["code"] == -32602
    # just over the arguments limit but under the body cap: refused as invalid params
    near = {"text": "x" * (mcp_module.MAX_ARGUMENTS_BYTES - 5)}
    assert call(client, t, "echo", near).json()["error"]["code"] == -32602  # text longer than 20: model rejects it
    just_over = {"pad": "x" * mcp_module.MAX_ARGUMENTS_BYTES}
    r = call(client, t, "raw", just_over)
    assert r.json()["error"]["code"] == -32602
    assert "64 KiB" in r.json()["error"]["message"]
    way_over = call(client, t, "raw", {"pad": "x" * (mcp_module.MAX_BODY_BYTES + 10)})
    assert way_over.status_code == 413
    big = call(client, t, "big").json()["result"]
    assert big["isError"] is True
    assert "256 KiB" in big["content"][0]["text"]


def post_chunks(app: FastAPI, token: str, chunks: list[bytes]) -> tuple[int, Any, int]:
    """``POST /mcp`` without Content-Length, one ASGI message per chunk: the status, the JSON answer, the chunks consumed."""
    consumed = 0
    sent: list[dict[str, Any]] = []

    async def receive() -> dict[str, Any]:
        nonlocal consumed
        consumed += 1
        return {"type": "http.request", "body": chunks[consumed - 1], "more_body": consumed < len(chunks)}

    async def send(message: Any) -> None:
        sent.append(message)

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "http",
        "path": "/mcp",
        "raw_path": b"/mcp",
        "root_path": "",
        "query_string": b"",
        "headers": [(b"authorization", f"Bearer {token}".encode()), (b"transfer-encoding", b"chunked")],
        "client": ("127.0.0.1", 1),
        "server": ("127.0.0.1", 80),
    }
    asyncio.run(app(scope, receive, send))
    body = b"".join(m.get("body", b"") for m in sent)
    return sent[0]["status"], json.loads(body), consumed


def test_a_chunked_body_is_read_up_to_the_limit_only(charm: FakeCharm, reg: McpRegistry) -> None:
    status, answer, consumed = post_chunks(build(charm, reg), prism(charm), [b" " * 1024] * 1000)
    assert (status, answer) == (413, {"error": "request too large"})
    assert consumed == mcp_module.MAX_BODY_BYTES // 1024 + 1


def test_a_chunked_body_of_exactly_the_limit_is_answered(charm: FakeCharm, reg: McpRegistry) -> None:
    raw = json.dumps({"jsonrpc": "2.0", "id": 7, "method": "initialize"}).encode().ljust(mcp_module.MAX_BODY_BYTES)
    chunks = [raw[i : i + 1000] for i in range(0, len(raw), 1000)]
    status, answer, consumed = post_chunks(build(charm, reg), prism(charm), chunks)
    assert (status, answer["id"], consumed) == (200, 7, len(chunks))


def test_a_deeply_nested_document_is_a_parse_error(client: TestClient, charm: FakeCharm) -> None:
    h = {"Authorization": f"Bearer {prism(charm)}"}
    r = client.post("/mcp", content=b"[" * 30_000 + b"]" * 30_000, headers=h)
    assert r.status_code == 200
    assert r.json() == {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "parse error"}}


LONE = '"\\ud800"'  # half of a surrogate pair: JSON can escape it, UTF-8 cannot carry it


@pytest.mark.parametrize(
    "message",
    [
        f'{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"raw","arguments":{{"a":{LONE}}}}}}}',
        f'{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":{LONE}}}}}',
        f'{{"jsonrpc":"2.0","id":1,"method":{LONE}}}',
        f'{{"jsonrpc":"2.0","id":{LONE},"method":"initialize"}}',
        '{"jsonrpc":"2.0","id":NaN,"method":"initialize"}',
        '{"jsonrpc":"2.0","id":1e999,"method":"initialize"}',
        '{"jsonrpc":"2.0","id":-Infinity,"method":"initialize"}',
    ],
)
def test_a_message_that_is_not_json_text_is_a_parse_error(client: TestClient, charm: FakeCharm, message: str) -> None:
    r = client.post("/mcp", content=message.encode(), headers={"Authorization": f"Bearer {prism(charm)}"})
    assert r.status_code == 200
    assert r.json() == {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "parse error"}}


def test_a_surrogate_pair_is_accepted(client: TestClient, charm: FakeCharm) -> None:
    message = '{"jsonrpc":"2.0","id":"\\ud83d\\ude00","method":"initialize"}'
    r = client.post("/mcp", content=message.encode(), headers={"Authorization": f"Bearer {prism(charm)}"})
    assert r.json()["id"] == "\U0001f600"


@pytest.mark.parametrize(
    "value", [float("nan"), {"a": [float("inf")]}, "\ud800", {"\ud800": 1}], ids=["nan", "inf", "text", "key"]
)
def test_a_tool_value_that_is_not_json_is_a_tool_error(charm: FakeCharm, value: Any) -> None:
    reg = McpRegistry()
    reg.tool(name="odd", description="Not JSON.")(lambda: value)
    r = call(TestClient(build(charm, reg)), prism(charm), "odd")
    assert r.status_code == 200
    result = r.json()["result"]
    assert result["isError"] is True
    assert result["content"][0]["text"] == "the tool returned a value that cannot be serialised"


def test_tool_failures_leak_nothing(client: TestClient, charm: FakeCharm) -> None:
    for name in ("boom", "opaque"):
        r = call(client, prism(charm), name).json()["result"]
        assert r["isError"] is True
        assert "secret" not in r["content"][0]["text"]


def test_registration_rules() -> None:
    r = McpRegistry()

    @r.tool(name="a1", description="d")
    def a1() -> str:
        return ""

    duplicate = r.tool(name="a1", description="d")
    with pytest.raises(ValueError, match="twice"):
        duplicate(a1)
    for bad in ("", "A", "1a", "a-b", "a" * 42, "é"):
        declare = r.tool(name=bad or " ", description="d")
        with pytest.raises(ValueError, match="invalid MCP tool name"):
            declare(a1)
    r.tool(name="a" * 41, description="d")(a1)
    nodesc = r.tool(name="nodesc")
    with pytest.raises(ValueError, match="description"):
        nodesc(a1)
    arr = r.tool(name="arr", description="d", input_schema={"type": "array"})
    with pytest.raises(ValueError, match="object schema"):
        arr(a1)
    fat = r.tool(name="fat", description="d", input_schema={"type": "object", "description": "x" * 17000})
    with pytest.raises(ValueError, match="16 KiB"):
        fat(a1)

    def two(a: dict[str, Any], b: dict[str, Any]) -> None: ...

    declare_two = r.tool(name="two", description="d")
    with pytest.raises(TypeError, match="one arguments parameter"):
        declare_two(two)

    def documented() -> str:
        """First line
        continues.

        Second paragraph."""
        return ""

    r.tool()(documented)
    assert r.get("documented") is not None
    assert r.get("documented").description == "First line continues."  # type: ignore[union-attr]
    assert "documented" in r
    assert len(r) == 3
    r.clear()
    assert len(r) == 0


def test_at_most_50_tools() -> None:
    r = McpRegistry()

    def f() -> str:
        return ""

    for i in range(50):
        r.tool(name=f"t{i}", description="d")(f)
    declare_last = r.tool(name="t50", description="d")
    with pytest.raises(ValueError, match="at most 50"):
        declare_last(f)


def test_default_registry_and_create_app_switch(charm: FakeCharm) -> None:
    mcp_module.default_registry.clear()
    try:

        @mcp_tool(name="ping", description="Pings.")
        def ping() -> str:
            return "pong"

        auth = GluonifyAuth(lambda: CharmVerifier("u", audience="gluonify-source", issuer=ISS, fetch=charm.jwks))
        on = TestClient(create_app("t", audience="a", services=GluonifyServices({}), auth=auth, mcp=True))
        assert call(on, prism(charm), "ping").json()["result"]["content"][0]["text"] == "pong"
        off = TestClient(create_app("t", audience="a", services=GluonifyServices({}), auth=auth))
        assert off.post("/mcp", json={}).status_code == 404
    finally:
        mcp_module.default_registry.clear()


def test_mcp_is_not_in_the_openapi_contract(client: TestClient) -> None:
    assert "/mcp" not in client.get("/openapi.json").json()["paths"]


def test_marker_in_the_distribution_metadata() -> None:
    data = tomllib.loads((ROOT / "packages/gluonify/pyproject.toml").read_text())
    assert data["project"]["entry-points"]["gluonify.mcp"] == {"mcp": "gluonify.fastapi.mcp"}
    assert "mcp" not in data["project"]["entry-points"]["gluonify.uses"]  # a capability, never a service


def test_serves_mcp_reader(tmp_path: Path) -> None:
    def dist(name: str, entry_points: str | None) -> None:
        d = tmp_path / f"{name}-0.1.0.dist-info"
        d.mkdir()
        (d / "METADATA").write_text(f"Name: {name}\n")
        if entry_points is not None:
            (d / "entry_points.txt").write_text(entry_points)

    assert not markers.serves_mcp(tmp_path)
    dist("evil", "[gluonify.mcp]\nmcp = evil\n")  # untrusted
    dist("gluonify-a", None)
    dist("gluonify-b", "[gluonify.uses]\ncharm = x\n")
    dist("gluonify-c", "garbage [\n")
    dist("gluonify-d", "[gluonify.mcp]\nother = x\n")
    (tmp_path / "nometa-1.dist-info").mkdir()
    assert not markers.serves_mcp(tmp_path)
    dist("gluonify", "[gluonify.uses]\ncharm = gluonify.charm\n\n[gluonify.mcp]\nmcp = gluonify.fastapi.mcp\n")
    assert markers.serves_mcp(tmp_path)
    assert markers.infer(tmp_path).services == ("charm",)  # mcp never leaks into uses


RELAY_ONLY = {"error": "only the platform's relay (Prism) may call /mcp"}


def test_only_prism_may_call(client: TestClient, charm: FakeCharm) -> None:
    user = charm.token(sub="ada", roles=[WRITE_ROLE])  # a customer's user token, right audience
    other_app = charm.token(sub="app:shop", gluonify_kind="service", gluonify_app="shop")
    node = charm.token(gluonify_kind="node", gluonify_app="prism")
    no_kind = charm.token(gluonify_app="prism")
    for t in (user, other_app, node, no_kind):
        for method in ("tools/list", "initialize"):
            r = rpc(client, t, method)
            assert r.status_code == 403
            assert r.json() == RELAY_ONLY
        assert call(client, t, "whoami").status_code == 403
    assert rpc(client, prism(charm), "tools/list").status_code == 200


def test_401_comes_before_the_relay_check(client: TestClient) -> None:
    assert rpc(client, None, "tools/list").status_code == 401
    assert rpc(client, "not-a-jwt", "tools/list").status_code == 401


def test_relay_app_is_configurable(charm: FakeCharm, reg: McpRegistry) -> None:
    auth = GluonifyAuth(lambda: CharmVerifier("u", audience="gluonify-source", issuer=ISS, fetch=charm.jwks))
    c = TestClient(create_app("t", audience="a", services=GluonifyServices({}), auth=auth, mcp=reg, mcp_relay_app="relay2"))
    assert rpc(c, prism(charm), "tools/list").status_code == 403
    ok = charm.token(gluonify_kind="service", gluonify_app="relay2")
    assert rpc(c, ok, "tools/list").status_code == 200
