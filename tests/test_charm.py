from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import jwt
import pytest
from conftest import FakeCharm

from gluonify import CharmVerifier, GluonifyServices, GluonifyServicesError, InvalidTokenError
from gluonify import charm as charm_module

ISS = "https://id.gluonify.lan/realms/gluonify"


def verifier(charm: FakeCharm, clock: Any = None, **kw: Any) -> CharmVerifier:
    kw.setdefault("audience", "gluonify-source")
    kw.setdefault("issuer", ISS)
    if clock is not None:
        kw["clock"] = clock
    return CharmVerifier("http://charm/certs", fetch=charm.jwks, **kw)


def test_valid_token(charm: FakeCharm) -> None:
    p = verifier(charm).verify(charm.token(roles=["source:read", "source:write", 3], org="acme"))
    assert p.subject == "ada"
    assert p.roles == {"source:read", "source:write"}
    assert p.has_role("source:read")
    assert p.has_all("source:read", "source:write")
    assert not p.has_all("source:read", "admin")
    assert p.organization == "acme"
    assert "claims" not in repr(p)


def test_roles_as_a_string_or_missing(charm: FakeCharm) -> None:
    v = verifier(charm)
    assert v.verify(charm.token(roles="a b")).roles == {"a", "b"}
    assert v.verify(charm.token()).roles == frozenset()
    assert v.verify(charm.token(roles={"x": 1})).roles == frozenset()  # type: ignore[arg-type]
    assert v.verify(charm.token()).organization is None


def test_audience_list(charm: FakeCharm) -> None:
    assert verifier(charm).verify(charm.token(aud=["other", "gluonify-source"])).subject == "ada"


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({"aud": "gluonify-other"}, "audience"),
        ({"iss": "https://evil/realms/gluonify"}, "issuer"),
        ({"ttl": -120}, "expired"),
    ],
)
def test_refused_claims(charm: FakeCharm, kwargs: dict[str, Any], message: str) -> None:
    check = verifier(charm)
    signed = charm.token(**kwargs)
    with pytest.raises(InvalidTokenError, match=message):
        check.verify(signed)


def test_audience_and_issuer_checks_can_be_off(charm: FakeCharm) -> None:
    v = verifier(charm, audience=None, issuer=None)
    assert v.verify(charm.token(aud="anything", iss="any")).subject == "ada"


def test_sub_is_required(charm: FakeCharm) -> None:
    tok = jwt.encode(
        {"aud": "gluonify-source", "iss": ISS, "exp": 9999999999},
        charm.keys["k1"],
        algorithm="ES256",
        headers={"kid": "k1"},
    )
    check = verifier(charm)
    with pytest.raises(InvalidTokenError, match="token refused"):
        check.verify(tok)


@pytest.mark.parametrize("bad", ["", "abc", "a.b", "a.b.c"])
def test_not_a_jwt(charm: FakeCharm, bad: str) -> None:
    check = verifier(charm)
    with pytest.raises(InvalidTokenError, match="not a JWT"):
        check.verify(bad)


def test_hs256_and_none_are_refused(charm: FakeCharm) -> None:
    hs = jwt.encode({"sub": "x"}, "k" * 32, algorithm="HS256")
    check = verifier(charm)
    with pytest.raises(InvalidTokenError, match="ES256 only"):
        check.verify(hs)
    none = jwt.encode({"sub": "x"}, None, algorithm="none")
    with pytest.raises(InvalidTokenError, match="ES256 only"):
        check.verify(none)


def test_wrong_signature(charm: FakeCharm) -> None:
    other = FakeCharm()
    check = verifier(charm)
    signed = other.token()
    with pytest.raises(InvalidTokenError, match="InvalidSignatureError"):
        check.verify(signed)


def test_jwks_is_cached_then_refreshed(charm: FakeCharm, clock: Any) -> None:
    v = verifier(charm, clock)
    v.verify(charm.token())
    v.verify(charm.token())
    assert charm.fetches == 1
    clock.now += 301
    v.verify(charm.token())
    assert charm.fetches == 2


def test_key_rotation_refetches_at_most_every_30_seconds(charm: FakeCharm, clock: Any) -> None:
    v = verifier(charm, clock)
    v.verify(charm.token())
    charm.add_key("k2")
    signed = charm.token(kid="k2")
    with pytest.raises(InvalidTokenError, match="unknown signing key"):
        v.verify(signed)  # fetched less than 30 s ago
    assert charm.fetches == 1
    clock.now += 31
    assert v.verify(charm.token(kid="k2")).subject == "ada"
    assert charm.fetches == 2


def test_charm_outage_keeps_the_last_keys(charm: FakeCharm, clock: Any) -> None:
    v = verifier(charm, clock)
    v.verify(charm.token())
    charm.down = True
    clock.now += 400
    assert v.verify(charm.token()).subject == "ada"


def test_an_outage_costs_one_fetch_per_interval_not_one_per_request(charm: FakeCharm, clock: Any) -> None:
    v = verifier(charm, clock)
    signed = charm.token()
    v.verify(signed)
    charm.down = True
    clock.now += 301
    for _ in range(5):
        assert v.verify(signed).subject == "ada"
    assert charm.fetches == 2  # the first read, then one attempt
    clock.now += 31
    for _ in range(5):
        v.verify(signed)
    assert charm.fetches == 3


def test_unknown_keys_during_an_outage_share_the_same_attempt(charm: FakeCharm, clock: Any) -> None:
    v = verifier(charm, clock)
    v.verify(charm.token())
    charm.add_key("k2")
    charm.down = True
    clock.now += 301
    signed = charm.token(kid="k2")
    for _ in range(3):
        with pytest.raises(InvalidTokenError, match="unknown signing key"):
            v.verify(signed)
    assert charm.fetches == 2
    charm.down = False
    clock.now += 31
    assert v.verify(signed).subject == "ada"


def test_a_key_withdrawn_during_an_outage_is_refused_at_the_next_attempt(charm: FakeCharm, clock: Any) -> None:
    v = verifier(charm, clock)
    withdrawn = charm.token()
    v.verify(withdrawn)
    charm.down = True
    clock.now += 301
    v.verify(withdrawn)
    charm.down = False
    charm.add_key("k2")
    del charm.keys["k1"]
    clock.now += 31
    with pytest.raises(InvalidTokenError, match="unknown signing key"):
        v.verify(withdrawn)


def test_a_ttl_shorter_than_the_refetch_interval_is_honoured(charm: FakeCharm, clock: Any) -> None:
    v = verifier(charm, clock, ttl=10.0)
    v.verify(charm.token())
    clock.now += 11
    v.verify(charm.token())
    assert charm.fetches == 2


class SlowCharm:
    """Wraps the JWKS read: once ``slow`` is set, a read waits for ``release`` (never a sleep)."""

    def __init__(self, charm: FakeCharm) -> None:
        self.charm = charm
        self.slow = False
        self.started = threading.Event()
        self.release = threading.Event()

    def jwks(self, url: str) -> dict[str, Any]:
        if self.slow:
            self.started.set()
            assert self.release.wait(30)
        return self.charm.jwks(url)


def test_known_keys_serve_while_another_thread_fetches(charm: FakeCharm, clock: Any) -> None:
    slow = SlowCharm(charm)
    v = CharmVerifier("u", audience="gluonify-source", issuer=ISS, fetch=slow.jwks, clock=clock)
    signed = charm.token()
    v.verify(signed)
    slow.slow = True
    clock.now += 301
    with ThreadPoolExecutor(2) as pool:
        try:
            fetching = pool.submit(v.verify, signed)
            assert slow.started.wait(30)
            assert pool.submit(v.verify, signed).result(timeout=3).subject == "ada"
            assert not fetching.done()
        finally:
            slow.release.set()
        assert fetching.result(timeout=30).subject == "ada"
    assert charm.fetches == 2


class CountingClock:
    """A fixed clock that tells when it was read ``expected`` times: that many verifications reached the keys."""

    def __init__(self, expected: int) -> None:
        self.now = 1000.0
        self.left = expected
        self.reached = threading.Event()
        self._lock = threading.Lock()

    def __call__(self) -> float:
        with self._lock:
            self.left -= 1
            if self.left == 0:
                self.reached.set()
        return self.now


@pytest.mark.parametrize("down", [True, False])
def test_without_any_key_the_waiting_requests_share_one_fetch(charm: FakeCharm, down: bool) -> None:
    slow = SlowCharm(charm)
    slow.slow = True
    charm.down = down
    counting = CountingClock(5)
    v = CharmVerifier("u", audience="gluonify-source", issuer=ISS, fetch=slow.jwks, clock=counting)
    signed = charm.token()
    with ThreadPoolExecutor(5) as pool:
        try:
            results = [pool.submit(v.verify, signed) for _ in range(5)]
            assert counting.reached.wait(30)
        finally:
            slow.release.set()
        errors = [r.exception(timeout=30) for r in results]
    assert charm.fetches == 1
    if down:
        assert [str(e) for e in errors] == ["Charm's keys are not reachable (OSError)"] * 5
    else:
        assert errors == [None] * 5


def test_keys_over_an_hour_old_do_not_serve_during_a_fetch(charm: FakeCharm) -> None:
    slow = SlowCharm(charm)
    counting = CountingClock(-1)
    v = CharmVerifier("u", audience="gluonify-source", issuer=ISS, fetch=slow.jwks, clock=counting)
    withdrawn = charm.token()
    v.verify(withdrawn)
    charm.add_key("k2")
    del charm.keys["k1"]
    slow.slow = True
    counting.now += 3600  # an idle application: nothing was read meanwhile
    counting.left = 2
    with ThreadPoolExecutor(2) as pool:
        try:
            results = [pool.submit(v.verify, withdrawn) for _ in range(2)]
            assert counting.reached.wait(30)
        finally:
            slow.release.set()
        errors = [r.exception(timeout=30) for r in results]
    assert [str(e) for e in errors] == ["unknown signing key"] * 2
    assert charm.fetches == 2


def test_without_any_key_the_next_request_tries_again_at_once(charm: FakeCharm, clock: Any) -> None:
    v = verifier(charm, clock)
    signed = charm.token()
    charm.down = True
    with pytest.raises(InvalidTokenError, match="not reachable"):
        v.verify(signed)
    charm.down = False
    assert v.verify(signed).subject == "ada"


def test_an_interrupted_fetch_does_not_block_the_next_one(charm: FakeCharm, clock: Any) -> None:
    interrupted = [True]

    def fetch(url: str) -> dict[str, Any]:
        if interrupted.pop() if interrupted else False:
            raise KeyboardInterrupt
        return charm.jwks(url)

    v = CharmVerifier("u", audience="gluonify-source", issuer=ISS, fetch=fetch, clock=clock)
    signed = charm.token()
    with pytest.raises(KeyboardInterrupt):
        v.verify(signed)
    assert v.verify(signed).subject == "ada"


UNUSABLE = [
    pytest.param({"keys": []}, id="empty"),
    pytest.param({}, id="no-keys-member"),
    pytest.param(["not", "a", "mapping"], id="not-a-mapping"),
    pytest.param({"keys": [{"kty": "RSA", "kid": "r"}]}, id="foreign-type"),
]


class Answers:
    """A JWKS read that gives ``doc`` when set, else the keys of ``charm``."""

    def __init__(self, charm: FakeCharm) -> None:
        self.charm = charm
        self.doc: Any = None

    def jwks(self, url: str) -> Any:
        real = self.charm.jwks(url)
        return real if self.doc is None else self.doc


@pytest.mark.parametrize("doc", UNUSABLE)
def test_an_answer_without_a_usable_key_keeps_the_known_keys(charm: FakeCharm, clock: Any, doc: Any) -> None:
    answers = Answers(charm)
    v = CharmVerifier("u", audience="gluonify-source", issuer=ISS, fetch=answers.jwks, clock=clock)
    signed = charm.token()
    v.verify(signed)
    answers.doc = doc
    clock.now += 301
    for _ in range(3):
        assert v.verify(signed).subject == "ada"
    assert charm.fetches == 2
    # one usable key is enough for the withdrawal of the others
    answers.doc = None
    charm.add_key("k2")
    del charm.keys["k1"]
    clock.now += 31
    with pytest.raises(InvalidTokenError, match="unknown signing key"):
        v.verify(signed)
    assert v.verify(charm.token(kid="k2")).subject == "ada"


def test_answers_without_a_usable_key_keep_the_known_keys_one_hour_at_most(charm: FakeCharm, clock: Any) -> None:
    answers = Answers(charm)
    v = CharmVerifier("u", audience="gluonify-source", issuer=ISS, fetch=answers.jwks, clock=clock)
    signed = charm.token()
    v.verify(signed)
    answers.doc = {"keys": []}
    clock.now += 3599
    assert v.verify(signed).subject == "ada"
    clock.now += 31
    with pytest.raises(InvalidTokenError, match="unknown signing key"):
        v.verify(signed)


def test_charm_unreachable_from_the_start(charm: FakeCharm) -> None:
    charm.down = True
    check = verifier(charm)
    signed = charm.token()
    with pytest.raises(InvalidTokenError, match="not reachable"):
        check.verify(signed)


def test_unusable_jwks_entries_are_skipped(charm: FakeCharm) -> None:
    good = charm.jwks("x")["keys"][0]
    doc = {
        "keys": [
            {"kty": "RSA", "kid": "r"},
            {"kty": "EC", "use": "enc", "kid": "e"},
            "junk",
            {"kty": "EC", "kid": "bad", "crv": "P-256", "x": "AA", "y": "AA"},
            good,
        ]
    }
    v = CharmVerifier("u", audience="gluonify-source", issuer=ISS, fetch=lambda _: doc)
    assert v.verify(charm.token()).subject == "ada"
    v2 = CharmVerifier("u", audience=None, fetch=lambda _: ["not", "a", "mapping"])  # type: ignore[arg-type,return-value]
    signed = charm.token()
    with pytest.raises(InvalidTokenError, match="unknown signing key"):
        v2.verify(signed)


def test_from_env_on_the_platform(charm: FakeCharm) -> None:
    s = GluonifyServices(
        {
            "GLUONIFY_ENVIRONMENT": "SBX",
            "GLUONIFY_SERVICE_CHARM_URL": "http://charm.internal:8080/",
            "GLUONIFY_OIDC_ISSUER": ISS,
            "GLUONIFY_OIDC_AUDIENCE": "gluonify-shop",
        }
    )
    v = CharmVerifier.from_env(s, audience="gluonify-source", fetch=charm.jwks)
    assert v.jwks_url == "http://charm.internal:8080/realms/gluonify/protocol/openid-connect/certs"
    assert v.audience == "gluonify-shop"
    assert v.issuer == ISS
    assert v.verify(charm.token(aud="gluonify-shop")).subject == "ada"
    assert charm.last_url == v.jwks_url


def test_from_env_defaults_when_not_injected(charm: FakeCharm) -> None:
    s = GluonifyServices({"GLUONIFY_SERVICE_CHARM_URL": "http://localhost:8180"})
    v = CharmVerifier.from_env(s, audience="gluonify-source", issuer="x", fetch=charm.jwks)
    assert v.audience == "gluonify-source"
    assert v.issuer == "x"


ORG_ISS = "https://id.gluonify.lan/realms/org-acme"
PLATFORM_CERTS = "http://charm.internal:8080/realms/gluonify/protocol/openid-connect/certs"
ORG_CERTS = "http://charm.internal:8080/realms/org-acme/protocol/openid-connect/certs"


def platform_env(**extra: str) -> GluonifyServices:
    return GluonifyServices(
        {
            "GLUONIFY_ENVIRONMENT": "SBX",
            "GLUONIFY_SERVICE_CHARM_URL": "http://charm.internal:8080",
            "GLUONIFY_OIDC_AUDIENCE": "gluonify-shop",
            **extra,
        }
    )


def test_certs_path_of_the_platform_and_of_an_organization() -> None:
    assert charm_module.certs_path() == charm_module.CERTS_PATH
    assert charm_module.certs_path("gluonify") == "/realms/gluonify/protocol/openid-connect/certs"
    assert charm_module.certs_path("org-acme") == "/realms/org-acme/protocol/openid-connect/certs"
    assert charm_module.certs_path("org-" + "a" * 40) == "/realms/org-" + "a" * 40 + "/protocol/openid-connect/certs"
    assert charm_module.certs_path("org-0") == "/realms/org-0/protocol/openid-connect/certs"


INVALID_REALMS = [
    "org-acme/../gluonify",
    "../gluonify",
    "..",
    "org-acme/",
    "/org-acme",
    "org-acme\\x",
    "org-ac me",
    " org-acme",
    "gluonify ",
    "org-acme\n",
    "Org-Acme",
    "ORG-ACME",
    "GLUONIFY",
    "org-" + "a" * 41,
    "x" * 64,
    "org-acme%2F..",
    "org-acme%2e%2e",
    "%67luonify",
    "org-acme?x=1",
    "org-acme#x",
    "org-",
    "org--acme",
    "org-acme-",
    "org-ac_me",
    "org-ac.me",
    "master",
    "acme",
    "gluonify2",
    "org-acme\x00",
]


@pytest.mark.parametrize("realm", INVALID_REALMS)
def test_certs_path_refuses_what_charm_does_not_serve(realm: str) -> None:
    with pytest.raises(ValueError, match="not a realm Charm serves"):
        charm_module.certs_path(realm)


@pytest.mark.parametrize("realm", [None, "", "  "])
def test_from_env_reads_the_platform_realm_when_none_is_injected(charm: FakeCharm, realm: str | None) -> None:
    extra = {} if realm is None else {"GLUONIFY_OIDC_REALM": realm}
    v = CharmVerifier.from_env(platform_env(GLUONIFY_OIDC_ISSUER=ISS, **extra), fetch=charm.jwks)
    assert v.jwks_url == PLATFORM_CERTS
    assert v.verify(charm.token(aud="gluonify-shop")).subject == "ada"
    assert charm.last_url == PLATFORM_CERTS


def test_from_env_reads_the_keys_of_the_organization_realm() -> None:
    platform, org = FakeCharm(kid="platform-k1"), FakeCharm(kid="org-acme-k1")
    realms = {PLATFORM_CERTS: platform, ORG_CERTS: org}
    fetched: list[str] = []

    def fetch(url: str) -> dict[str, Any]:
        fetched.append(url)
        return realms[url].jwks(url)

    s = platform_env(GLUONIFY_OIDC_REALM="org-acme", GLUONIFY_OIDC_ISSUER=ORG_ISS)
    v = CharmVerifier.from_env(s, fetch=fetch)
    assert v.jwks_url == ORG_CERTS
    assert v.issuer == ORG_ISS
    p = v.verify(org.token(aud="gluonify-shop", iss=ORG_ISS, org="acme"))
    assert (p.subject, p.organization) == ("ada", "acme")
    assert set(fetched) == {ORG_CERTS}


def test_organization_realm_refuses_a_token_of_the_platform_realm() -> None:
    platform, org = FakeCharm(kid="platform-k1"), FakeCharm(kid="org-acme-k1")
    s = platform_env(GLUONIFY_OIDC_REALM="org-acme", GLUONIFY_OIDC_ISSUER=ORG_ISS)
    v = CharmVerifier.from_env(s, fetch=org.jwks)
    of_platform = platform.token(aud="gluonify-shop", iss=ISS)
    with_platform_issuer = org.token(aud="gluonify-shop", iss=ISS)  # the realm's key, but the platform's issuer
    with pytest.raises(InvalidTokenError, match="unknown signing key"):
        v.verify(of_platform)
    with pytest.raises(InvalidTokenError, match="issuer"):
        v.verify(with_platform_issuer)


def test_organization_realm_refuses_a_token_of_another_organization() -> None:
    acme, globex = FakeCharm(kid="org-acme-k1"), FakeCharm(kid="org-acme-k1")  # same kid, other keys
    s = platform_env(GLUONIFY_OIDC_REALM="org-acme", GLUONIFY_OIDC_ISSUER=ORG_ISS)
    v = CharmVerifier.from_env(s, fetch=acme.jwks)
    of_globex = globex.token(aud="gluonify-shop", iss=ORG_ISS)
    with pytest.raises(InvalidTokenError, match="InvalidSignatureError"):
        v.verify(of_globex)


@pytest.mark.parametrize("realm", INVALID_REALMS)
def test_from_env_refuses_an_invalid_realm_without_building_a_url(realm: str) -> None:
    fetched: list[str] = []

    def fetch(url: str) -> dict[str, Any]:
        fetched.append(url)
        return {"keys": []}

    s = platform_env(GLUONIFY_OIDC_REALM=realm, GLUONIFY_OIDC_ISSUER=ORG_ISS)
    with pytest.raises(GluonifyServicesError) as e:
        CharmVerifier.from_env(s, fetch=fetch)
    assert str(e.value) == "GLUONIFY_OIDC_REALM is not a realm Charm serves (gluonify or org-<organization>)"  # never the value
    assert fetched == []


def test_from_env_never_falls_back_to_the_platform_realm_off_the_platform() -> None:
    s = GluonifyServices({"GLUONIFY_SERVICE_CHARM_URL": "http://localhost:8180", "GLUONIFY_OIDC_REALM": "org-Acme"})
    with pytest.raises(GluonifyServicesError, match="GLUONIFY_OIDC_REALM"):
        CharmVerifier.from_env(s, audience="a")


def test_from_env_without_charm() -> None:
    services = GluonifyServices({"GLUONIFY_ENVIRONMENT": "SBX"})
    with pytest.raises(GluonifyServicesError, match='did not grant the service "charm"'):
        CharmVerifier.from_env(services, audience="a")


def test_http_fetch_refuses_other_schemes() -> None:
    with pytest.raises(GluonifyServicesError, match="http"):
        charm_module._http_fetch("file:///etc/passwd")


def test_http_fetch_reads_json(monkeypatch: pytest.MonkeyPatch) -> None:
    class Response:
        def __enter__(self) -> Response:
            return self

        def __exit__(self, *a: object) -> None:
            return None

        def read(self) -> bytes:
            return b'{"keys": []}'

    seen: dict[str, Any] = {}

    def urlopen(req: Any, timeout: float, context: Any = None) -> Response:
        seen["url"], seen["timeout"] = req.full_url, timeout
        return Response()

    monkeypatch.setattr(charm_module.urllib.request, "urlopen", urlopen)
    assert charm_module._http_fetch("https://charm/certs") == {"keys": []}
    assert seen == {"url": "https://charm/certs", "timeout": 5}
