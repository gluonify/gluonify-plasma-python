from __future__ import annotations

from typing import Any

import pytest
from conftest import FakeCharm
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient
from pydantic import BaseModel, Field

from gluonify import CharmVerifier, GluonifyServices, GluonifyServicesError, Principal
from gluonify.fastapi import GluonifyAuth, create_app, current_principal, optional_principal, require_roles

ISS = "https://id.gluonify.lan/realms/gluonify"


class Body(BaseModel):
    title: str = Field(min_length=1, max_length=5)


def build(charm: FakeCharm, **kw: Any) -> FastAPI:
    services = kw.pop("services", GluonifyServices({}))
    auth = kw.pop("auth", None) or GluonifyAuth(
        lambda: CharmVerifier("u", audience="gluonify-source", issuer=ISS, fetch=charm.jwks), **kw
    )
    app = create_app("test", audience="gluonify-source", services=services, auth=auth)

    @app.get("/read")
    async def read(p: Principal = Depends(require_roles("source:read"))) -> dict[str, Any]:  # noqa: B008
        return {"sub": p.subject}

    @app.get("/me")
    async def me(p: Principal = Depends(current_principal)) -> dict[str, Any]:  # noqa: B008
        return {"sub": p.subject}

    @app.get("/maybe")
    async def maybe(p: Principal | None = Depends(optional_principal)) -> dict[str, Any]:  # noqa: B008
        return {"sub": p.subject if p else None}

    @app.post("/body")
    async def body(b: Body) -> Body:
        return b

    return app


def bearer(t: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {t}"}


def test_roles(charm: FakeCharm) -> None:
    c = TestClient(build(charm))
    assert c.get("/read", headers=bearer(charm.token(roles=["source:read"]))).json() == {"sub": "ada"}
    r = c.get("/read", headers=bearer(charm.token(roles=["source:write"])))
    assert r.status_code == 403
    assert r.json() == {"error": "missing role: source:read"}
    assert c.get("/me", headers=bearer(charm.token())).json() == {"sub": "ada"}


@pytest.mark.parametrize("header", [None, "", "Basic abc", "Bearer ", "Bearer not-a-jwt"])
def test_401(charm: FakeCharm, header: str | None) -> None:
    c = TestClient(build(charm))
    r = c.get("/read", headers={} if header is None else {"Authorization": header})
    assert r.status_code == 401
    assert r.headers["www-authenticate"] == "Bearer"
    assert "error" in r.json()


def test_wrong_audience_is_401(charm: FakeCharm) -> None:
    r = TestClient(build(charm)).get("/read", headers=bearer(charm.token(aud="other", roles=["source:read"])))
    assert r.status_code == 401
    assert "audience" in r.json()["error"]


def test_charm_unavailable_is_503(charm: FakeCharm) -> None:
    def factory() -> CharmVerifier:
        raise GluonifyServicesError("charm not granted")

    r = TestClient(build(charm, auth=GluonifyAuth(factory))).get("/read", headers=bearer("a.b.c"))
    assert r.status_code == 503
    assert "charm not granted" in r.json()["error"]
    r = TestClient(build(charm, auth=GluonifyAuth(None))).get("/read", headers=bearer("a.b.c"))
    assert r.status_code == 503


def test_keys_that_cannot_be_read_are_503_and_a_refused_token_401(charm: FakeCharm) -> None:
    c = TestClient(build(charm))
    charm.down = True
    for path in ("/me", "/maybe"):
        r = c.get(path, headers=bearer(charm.token()))
        assert r.status_code == 503
        assert r.headers["retry-after"] == "1"
        assert "www-authenticate" not in r.headers
        assert r.json() == {"error": "authentication unavailable: Charm's keys are not reachable (OSError)"}
    assert c.get("/me", headers=bearer("x.y.z")).status_code == 401  # refused on its own merits, Charm down or not


def test_an_unknown_key_is_401_when_charm_answers(charm: FakeCharm) -> None:
    other = FakeCharm(kid="k9")
    r = TestClient(build(charm)).get("/me", headers=bearer(other.token()))
    assert r.status_code == 401
    assert r.headers["www-authenticate"] == "Bearer"
    assert "retry-after" not in r.headers


def test_verifier_built_once(charm: FakeCharm) -> None:
    built: list[int] = []

    def factory() -> CharmVerifier:
        built.append(1)
        return CharmVerifier("u", audience="gluonify-source", issuer=ISS, fetch=charm.jwks)

    c = TestClient(build(charm, auth=GluonifyAuth(factory)))
    for _ in range(3):
        c.get("/me", headers=bearer(charm.token()))
    assert built == [1]


def test_optional_principal(charm: FakeCharm) -> None:
    c = TestClient(build(charm))
    assert c.get("/maybe").json() == {"sub": None}
    assert c.get("/maybe", headers=bearer(charm.token())).json() == {"sub": "ada"}
    assert c.get("/maybe", headers=bearer("x.y.z")).status_code == 401


def test_dev_identity(charm: FakeCharm) -> None:
    dev = Principal("dev", frozenset({"source:read"}), {})
    app = build(charm, dev_identity=dev)
    c = TestClient(app)
    assert c.get("/read").json() == {"sub": "dev"}
    assert c.get("/maybe").json() == {"sub": "dev"}
    assert not app.state.gluonify_auth.sign_in_required


def test_dev_identity_refused_on_the_platform() -> None:
    services = GluonifyServices({"GLUONIFY_ENVIRONMENT": "PRD"})
    identity = Principal("dev", frozenset(), {})
    with pytest.raises(RuntimeError, match="refused on the platform"):
        create_app("x", audience="a", services=services, dev_identity=identity)


def test_default_auth_uses_the_environment(charm: FakeCharm, monkeypatch: pytest.MonkeyPatch) -> None:
    s = GluonifyServices({"GLUONIFY_ENVIRONMENT": "SBX", "GLUONIFY_SERVICE_CHARM_URL": "http://charm"})
    app = create_app("x", audience="gluonify-source", services=s)
    v = app.state.gluonify_auth.verifier()
    assert v.jwks_url == "http://charm/realms/gluonify/protocol/openid-connect/certs"
    assert v.audience == "gluonify-source"
    assert app.state.gluonify_auth.sign_in_required


def test_default_auth_reads_the_realm_of_the_organization() -> None:
    env = {"GLUONIFY_ENVIRONMENT": "SBX", "GLUONIFY_SERVICE_CHARM_URL": "http://charm", "GLUONIFY_OIDC_REALM": "org-acme"}
    app = create_app("x", audience="gluonify-source", services=GluonifyServices(env))
    assert app.state.gluonify_auth.verifier().jwks_url == "http://charm/realms/org-acme/protocol/openid-connect/certs"


def test_not_created_by_the_factory() -> None:
    app = FastAPI()

    @app.get("/x")
    async def x(p: Principal = Depends(current_principal)) -> str:  # noqa: B008
        return p.subject

    assert TestClient(app).get("/x").status_code == 500


def test_validation_errors_are_400(charm: FakeCharm) -> None:
    c = TestClient(build(charm))
    r = c.post("/body", json={"title": "too long"})
    assert r.status_code == 400
    body = r.json()
    assert body["error"] == "invalid body"
    assert body["violations"][0]["field"] == "title"


def test_health(charm: FakeCharm) -> None:
    app = build(charm)
    c = TestClient(app)
    assert c.get("/health/live").json() == {"status": "UP", "checks": []}
    state = {"ok": True}
    app.state.health.readiness("store", lambda: (state["ok"], {"store": "memory"}))
    app.state.health.liveness("alive", lambda: True)
    r = c.get("/health/ready")
    assert r.status_code == 200
    assert r.json() == {"status": "UP", "checks": [{"name": "store", "status": "UP", "data": {"store": "memory"}}]}
    state["ok"] = False
    r = c.get("/health/ready")
    assert r.status_code == 503
    assert r.json()["status"] == "DOWN"
    assert c.get("/health/live").status_code == 200

    def boom() -> bool:
        raise ValueError("x")

    app.state.health.readiness("boom", boom)
    r = c.get("/health")
    assert r.status_code == 503
    assert {"name": "boom", "status": "DOWN", "data": {"error": "ValueError"}} in r.json()["checks"]


def test_openapi_and_swagger_paths(charm: FakeCharm) -> None:
    c = TestClient(build(charm))
    assert c.get("/q/health/ready").status_code == 404  # /q/ is the Quarkus namespace
    assert c.get("/openapi.json").json()["info"]["title"] == "test"
    docs = c.get("/docs")
    assert docs.status_code == 200
    assert "/openapi.json" in docs.text
    assert "read-only" not in docs.text  # off the platform: interactive
    for old in ("/q/openapi", "/q/swagger-ui", "/redoc"):
        assert c.get(old).status_code == 404
    assert "/docs" not in c.get("/openapi.json").json()["paths"]


def test_swagger_is_read_only_on_the_platform() -> None:
    app = create_app("x", audience="a", services=GluonifyServices({"GLUONIFY_ENVIRONMENT": "DEV"}))
    c = TestClient(app)
    page = c.get("/docs")
    assert page.status_code == 200
    assert "Swagger UI is read-only in production" in page.text
    assert page.text.index("swagger-ui-bundle.js") < page.text.index("requestInterceptor")
    assert ".authorization__btn,.try-out,.btn.execute" in page.text
    assert c.get("/docs/oauth2-redirect").status_code == 404
    assert c.get("/openapi.json").json()["info"]["title"] == "x"
    assert "/docs" not in c.get("/openapi.json").json()["paths"]


def test_swagger_read_only_can_be_forced_and_paths_overridden() -> None:
    app = create_app("x", audience="a", swagger_read_only=True, docs_url="/api/docs", openapi_url="/api/openapi.json")
    c = TestClient(app)
    assert "read-only in production" in c.get("/api/docs").text
    assert "/api/openapi.json" in c.get("/api/docs").text
    assert c.get("/docs").status_code == 404
    assert TestClient(create_app("x", audience="a", docs_url=None)).get("/docs").status_code == 404
    assert c.get("/nothing").json() == {"error": "Not Found"}


def test_top_on_app_state() -> None:
    app = create_app("x", audience="a", services=GluonifyServices({"APP_K": "v"}))
    assert app.state.top.get("k") == "v"


def test_import_without_the_extra_says_how_to_install(monkeypatch: pytest.MonkeyPatch) -> None:
    import importlib
    import sys

    for name in [m for m in sys.modules if m == "gluonify.fastapi" or m.startswith("gluonify.fastapi.")]:
        monkeypatch.delitem(sys.modules, name)
    monkeypatch.setitem(sys.modules, "fastapi", None)
    with pytest.raises(ImportError, match=r'pip install "gluonify\[fastapi\]"'):
        importlib.import_module("gluonify.fastapi")
