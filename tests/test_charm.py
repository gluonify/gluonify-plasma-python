from __future__ import annotations

import inspect
import threading
import time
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


def test_the_audience_check_can_be_off(charm: FakeCharm) -> None:
    assert verifier(charm, audience=None).verify(charm.token(aud="anything")).subject == "ada"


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
        with pytest.raises(InvalidTokenError, match="not reachable"):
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
def test_without_any_key_the_waiting_requests_share_one_fetch(
    charm: FakeCharm, down: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(charm_module, "_WAIT_SECONDS", 30.0)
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


def test_during_a_long_outage_the_known_keys_serve_while_a_thread_tries_again(charm: FakeCharm, clock: Any) -> None:
    slow = SlowCharm(charm)
    v = CharmVerifier("u", audience="gluonify-source", issuer=ISS, fetch=slow.jwks, clock=clock)
    signed = charm.token()
    v.verify(signed)
    charm.down = True
    clock.now += 3600
    v.verify(signed)  # an attempt has just failed: the keys, over an hour old, are kept knowingly
    slow.slow = True
    clock.now += 31
    with ThreadPoolExecutor(2) as pool:
        try:
            fetching = pool.submit(v.verify, signed)
            assert slow.started.wait(30)
            assert pool.submit(v.verify, signed).result(timeout=3).subject == "ada"
        finally:
            slow.release.set()
        assert fetching.result(timeout=30).subject == "ada"


def test_keys_over_an_hour_old_do_not_serve_during_a_fetch(charm: FakeCharm, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(charm_module, "_WAIT_SECONDS", 30.0)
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


@pytest.mark.parametrize("answer", ["down", "empty"])
def test_without_any_key_one_attempt_per_second(charm: FakeCharm, clock: Any, answer: str) -> None:
    answers = Answers(charm)
    v = CharmVerifier("u", audience="gluonify-source", issuer=ISS, fetch=answers.jwks, clock=clock)
    signed = charm.token()
    charm.down = answer == "down"
    answers.doc = {"keys": []}
    messages = set()
    for _ in range(500):
        with pytest.raises(InvalidTokenError) as e:
            v.verify(signed)
        messages.add(str(e.value))
    assert charm.fetches == 1
    assert messages == {
        "Charm's keys are not reachable (OSError)" if answer == "down" else "Charm published no usable signing key"
    }
    charm.down = False
    answers.doc = None
    clock.now += 1
    assert v.verify(signed).subject == "ada"


def test_a_verification_that_cannot_be_made_says_when_to_try_again(charm: FakeCharm, clock: Any) -> None:
    v = verifier(charm, clock)
    signed = charm.token()
    charm.down = True
    with pytest.raises(charm_module.KeysUnavailableError) as e:
        v.verify(signed)
    assert e.value.retry_after == 1
    charm.down = False
    clock.now += 1
    v.verify(signed)
    charm.add_key("k2")
    of_k2 = charm.token(kid="k2")
    with pytest.raises(InvalidTokenError) as refused:
        v.verify(of_k2)  # the last read succeeded: this key is unknown, for good
    assert not isinstance(refused.value, charm_module.KeysUnavailableError)
    charm.down = True
    clock.now += 31
    with pytest.raises(charm_module.KeysUnavailableError) as e:
        v.verify(of_k2)
    assert e.value.retry_after == 30


def test_requests_do_not_pile_up_behind_a_slow_fetch(charm: FakeCharm, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(charm_module, "_MAX_WAITING", 2)
    monkeypatch.setattr(charm_module, "_WAIT_SECONDS", 30.0)
    slow = SlowCharm(charm)
    counting = CountingClock(-1)
    v = CharmVerifier("u", audience="gluonify-source", issuer=ISS, fetch=slow.jwks, clock=counting)
    known = charm.token()
    v.verify(known)
    charm.add_key("k2")
    rotated = charm.token(kid="k2")
    slow.slow = True
    counting.now += 31
    counting.left = 3
    with ThreadPoolExecutor(5) as pool:
        try:
            waiting = [pool.submit(v.verify, rotated) for _ in range(3)]  # one fetches, two wait
            assert counting.reached.wait(30)
            assert isinstance(pool.submit(v.verify, rotated).exception(timeout=3), InvalidTokenError)
            assert pool.submit(v.verify, known).result(timeout=3).subject == "ada"
        finally:
            slow.release.set()
        assert [w.result(timeout=30).subject for w in waiting] == ["ada"] * 3
    assert charm.fetches == 2


def test_a_request_waits_a_bounded_time_for_the_fetch(charm: FakeCharm, clock: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(charm_module, "_WAIT_SECONDS", 0.01)
    slow = SlowCharm(charm)
    slow.slow = True
    v = CharmVerifier("u", audience="gluonify-source", issuer=ISS, fetch=slow.jwks, clock=clock)
    signed = charm.token()
    with ThreadPoolExecutor(2) as pool:
        try:
            fetching = pool.submit(v.verify, signed)
            assert slow.started.wait(30)
            error = pool.submit(v.verify, signed).exception(timeout=3)
            assert str(error) == "Charm's keys are being read"
        finally:
            slow.release.set()
        assert fetching.result(timeout=30).subject == "ada"


@pytest.mark.parametrize("owner", [CharmVerifier.__init__, CharmVerifier.from_env])
def test_ages_are_measured_with_a_clock_that_never_steps_back(owner: Any) -> None:
    assert inspect.signature(owner).parameters["clock"].default is time.monotonic


def test_the_clock_of_the_ages_does_not_judge_the_token(charm: FakeCharm, clock: Any) -> None:
    clock.now = 5.0  # a machine started 5 seconds ago
    v = verifier(charm, clock)
    assert v.verify(charm.token()).subject == "ada"
    expired = charm.token(ttl=-120)
    with pytest.raises(InvalidTokenError, match="expired"):
        v.verify(expired)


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
    pytest.param({"keys": [{"kty": "EC", "kid": "k", "crv": "P-256", "x": 1, "y": [2]}]}, id="malformed-key"),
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


@pytest.mark.parametrize("doc", UNUSABLE)
def test_answers_without_a_usable_key_keep_the_known_keys_one_hour_at_most(charm: FakeCharm, clock: Any, doc: Any) -> None:
    answers = Answers(charm)
    v = CharmVerifier("u", audience="gluonify-source", issuer=ISS, fetch=answers.jwks, clock=clock)
    signed = charm.token()
    v.verify(signed)
    answers.doc = doc
    clock.now += 3599
    assert v.verify(signed).subject == "ada"
    clock.now += 31
    with pytest.raises(InvalidTokenError, match="no usable signing key"):
        v.verify(signed)


@pytest.mark.parametrize("doc", [None, {"keys": None}, {"keys": 3}], ids=["down", "null", "number"])
def test_a_failed_read_keeps_the_known_keys_without_limit(charm: FakeCharm, clock: Any, doc: Any) -> None:
    """Today's rule, plan.md item 21: a maximum age during an outage is a decision of the user."""
    answers = Answers(charm)
    v = CharmVerifier("u", audience="gluonify-source", issuer=ISS, fetch=answers.jwks, clock=clock)
    signed = charm.token()
    v.verify(signed)
    charm.down = doc is None
    answers.doc = doc
    for _ in range(3):
        clock.now += 3600
        assert v.verify(signed).subject == "ada"
    assert charm.fetches == 4


def test_after_an_idle_period_a_known_key_is_never_refused_by_a_slow_failing_read(
    charm: FakeCharm, clock: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(charm_module, "_WAIT_SECONDS", 0.05)
    slow = SlowCharm(charm)
    v = CharmVerifier("u", audience="gluonify-source", issuer=ISS, fetch=slow.jwks, clock=clock)
    signed = charm.token()
    v.verify(signed)
    slow.slow = charm.down = True
    clock.now += 7200
    others = charm_module._MAX_WAITING + 3  # more than may wait
    with ThreadPoolExecutor(others + 1) as pool:
        try:
            reading = pool.submit(v.verify, signed)
            assert slow.started.wait(30)
            waiting = [pool.submit(v.verify, signed) for _ in range(others)]
            errors = [w.exception(timeout=30) for w in waiting]  # all answered while the read is still blocked
            assert not reading.done()
        finally:
            slow.release.set()
        assert reading.result(timeout=30).subject == "ada"
    assert errors == [None] * others
    assert charm.fetches == 2


def test_a_withdrawn_key_is_refused_30_seconds_and_one_read_after_charm_is_back(charm: FakeCharm, clock: Any) -> None:
    slow = SlowCharm(charm)
    v = CharmVerifier("u", audience="gluonify-source", issuer=ISS, fetch=slow.jwks, clock=clock)
    withdrawn = charm.token()
    v.verify(withdrawn)
    charm.down = True
    clock.now += 301
    v.verify(withdrawn)  # the attempt that fails
    charm.down = False  # Charm is back at once, without the key
    charm.add_key("k2")
    del charm.keys["k1"]
    clock.now += 29
    assert v.verify(withdrawn).subject == "ada"
    slow.slow = True
    clock.now += 1
    with ThreadPoolExecutor(2) as pool:
        try:
            reading = pool.submit(v.verify, withdrawn)
            assert slow.started.wait(30)
            assert pool.submit(v.verify, withdrawn).result(timeout=30).subject == "ada"
        finally:
            slow.release.set()
        assert str(reading.exception(timeout=30)) == "unknown signing key"
    with pytest.raises(InvalidTokenError, match="unknown signing key"):
        v.verify(withdrawn)


def test_a_first_read_interrupted_does_not_condemn_the_waiting_tokens(monkeypatch: pytest.MonkeyPatch, charm: FakeCharm) -> None:
    monkeypatch.setattr(charm_module, "_WAIT_SECONDS", 30.0)
    release = threading.Event()

    def fetch(_: str) -> dict[str, Any]:
        assert release.wait(30)
        raise SystemExit

    counting = CountingClock(2)
    v = CharmVerifier("u", audience="gluonify-source", issuer=ISS, fetch=fetch, clock=counting)
    signed = charm.token()
    with ThreadPoolExecutor(2) as pool:
        try:
            results = [pool.submit(v.verify, signed) for _ in range(2)]
            assert counting.reached.wait(30)
        finally:
            release.set()
        errors = {type(r.exception(timeout=30)) for r in results}
    assert errors == {SystemExit, charm_module.KeysUnavailableError}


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
    v2 = CharmVerifier("u", audience=None, issuer=ISS, fetch=lambda _: ["not", "a", "mapping"])  # type: ignore[arg-type,return-value]
    signed = charm.token()
    with pytest.raises(InvalidTokenError, match="no usable signing key"):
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


# ----- no issuer configured: the one Charm announces -----

DISCOVERY = "http://charm.internal:8080/realms/gluonify/.well-known/openid-configuration"


@pytest.mark.parametrize("off", [None, ""])
def test_without_an_issuer_the_one_charm_announces_is_checked(charm: FakeCharm, off: str | None) -> None:
    v = CharmVerifier.from_env(platform_env(), issuer=off, fetch=charm.jwks)
    assert v.verify(charm.token(aud="gluonify-shop")).subject == "ada"
    signed = charm.token(aud="gluonify-shop", iss="https://evil/realms/gluonify")
    with pytest.raises(InvalidTokenError, match="another issuer") as refused:
        v.verify(signed)
    assert "'https://evil/realms/gluonify'" in str(refused.value)
    assert f"'{ISS}'" in str(refused.value), "both values are named"
    assert signed not in str(refused.value)
    assert charm.discoveries == [DISCOVERY], "read once"


def test_without_an_issuer_a_token_that_names_none_is_refused(charm: FakeCharm) -> None:
    v = CharmVerifier.from_env(platform_env(), fetch=charm.jwks)
    claims = {"sub": "ada", "aud": "gluonify-shop", "exp": int(time.time()) + 300}
    signed = jwt.encode(claims, charm.keys["k1"], algorithm="ES256", headers={"kid": "k1"})
    with pytest.raises(InvalidTokenError, match="MissingRequiredClaimError"):
        v.verify(signed)


def test_the_discovery_document_read_is_the_one_of_the_realm(charm: FakeCharm) -> None:
    charm.discovery = {"issuer": ORG_ISS, "jwks_uri": "x"}
    v = CharmVerifier.from_env(platform_env(GLUONIFY_OIDC_REALM="org-acme"), fetch=charm.jwks)
    assert v.verify(charm.token(aud="gluonify-shop", iss=ORG_ISS)).subject == "ada"
    assert charm.discoveries == ["http://charm.internal:8080/realms/org-acme/.well-known/openid-configuration"]
    signed = charm.token(aud="gluonify-shop", iss=ISS)
    with pytest.raises(InvalidTokenError, match="another issuer"):
        v.verify(signed)


def test_a_configured_issuer_needs_no_discovery(charm: FakeCharm) -> None:
    charm.discovery = OSError("not read")
    v = CharmVerifier.from_env(platform_env(GLUONIFY_OIDC_ISSUER=ISS), fetch=charm.jwks)
    assert v.verify(charm.token(aud="gluonify-shop")).subject == "ada"
    assert charm.discoveries == []


@pytest.mark.parametrize(
    "answer",
    [
        {"issuer": ISS},
        {"jwks_uri": "x"},
        {"issuer": " ", "jwks_uri": "x"},
        {"issuer": ISS, "jwks_uri": ""},
        {"issuer": [ISS], "jwks_uri": "x"},
        {"issuer": ISS, "jwks_uri": None},
        [],
        None,
        OSError("down"),
    ],
)
def test_a_discovery_that_does_not_name_the_keys_and_the_issuer_is_asked_again(charm: FakeCharm, clock: Any, answer: Any) -> None:
    good, charm.discovery = charm.discovery, answer
    v = CharmVerifier.from_env(platform_env(), fetch=charm.jwks, clock=clock)
    signed = charm.token(aud="gluonify-shop")
    for _ in range(2):  # the second one does not ask: less than a second later
        with pytest.raises(charm_module.KeysUnavailableError) as unavailable:
            v.verify(signed)
        assert unavailable.value.retry_after == 1
        assert ("OSError" if isinstance(answer, OSError) else "does not name its keys and its issuer") in str(unavailable.value)
    assert len(charm.discoveries) == 1
    charm.discovery = good
    clock.now += 1
    assert v.verify(signed).subject == "ada"


def test_an_issuer_taken_away_after_the_keys_were_read_is_asked_for(charm: FakeCharm, clock: Any) -> None:
    v = CharmVerifier.from_env(platform_env(GLUONIFY_OIDC_ISSUER=ISS), fetch=charm.jwks, clock=clock)
    signed, other = charm.token(aud="gluonify-shop"), charm.token(aud="gluonify-shop", iss="https://evil")
    v.verify(signed)
    v.issuer = None
    with pytest.raises(charm_module.KeysUnavailableError, match="issuer is not known yet"):
        v.verify(other)
    clock.now += 1
    with pytest.raises(InvalidTokenError, match="another issuer"):
        v.verify(other)
    assert v.verify(signed).subject == "ada"


def test_the_announced_issuer_stays_known_while_charm_is_away(charm: FakeCharm, clock: Any) -> None:
    v = CharmVerifier.from_env(platform_env(), fetch=charm.jwks, clock=clock)
    signed = charm.token(aud="gluonify-shop")
    v.verify(signed)
    charm.down, charm.discovery = True, OSError("down")
    clock.now += 1000
    assert v.verify(signed).subject == "ada"


def test_keys_at_an_address_that_is_not_charms_need_an_issuer(charm: FakeCharm) -> None:
    with pytest.raises(GluonifyServicesError, match="GLUONIFY_OIDC_ISSUER"):
        CharmVerifier("http://charm/certs", audience="a", fetch=charm.jwks)
    v = CharmVerifier("http://charm/certs", audience="gluonify-source", issuer=ISS, fetch=charm.jwks)
    v.issuer = None  # neither does this turn the check off
    signed = charm.token()
    with pytest.raises(charm_module.KeysUnavailableError, match="GLUONIFY_OIDC_ISSUER"):
        v.verify(signed)


@pytest.mark.parametrize("suffix", ["?x=1", "/", "/more", "#k"])
def test_an_address_that_only_begins_as_charms_needs_an_issuer(charm: FakeCharm, suffix: str) -> None:
    certs = "http://charm/realms/gluonify/protocol/openid-connect/certs"
    CharmVerifier(certs, audience="a", fetch=charm.jwks)
    with pytest.raises(GluonifyServicesError, match="GLUONIFY_OIDC_ISSUER"):
        CharmVerifier(certs + suffix, audience="a", fetch=charm.jwks)


def test_discovery_is_read_once_whatever_the_time_that_passes(charm: FakeCharm, clock: Any) -> None:
    v = CharmVerifier.from_env(platform_env(), fetch=charm.jwks, clock=clock)
    signed = charm.token(aud="gluonify-shop")
    for wait in (0, 0.5, 1.5, 30, 1000):  # past the interval of the failed attempts, then past the age of the keys
        clock.now += wait
        assert v.verify(signed).subject == "ada"
    assert charm.discoveries == [DISCOVERY]


@pytest.mark.parametrize("change", [lambda iss: iss + "/", str.upper, lambda iss: iss.replace("http", "HTTP", 1)])
def test_the_announced_issuer_is_compared_character_for_character(charm: FakeCharm, change: Any) -> None:
    v = CharmVerifier.from_env(platform_env(), fetch=charm.jwks)
    with pytest.raises(InvalidTokenError, match="another issuer"):
        v.verify(charm.token(aud="gluonify-shop", iss=change(ISS)))
    charm.discovery = {"issuer": change(ISS), "jwks_uri": "x"}
    v = CharmVerifier.from_env(platform_env(), fetch=charm.jwks)
    with pytest.raises(InvalidTokenError, match="another issuer"):
        v.verify(charm.token(aud="gluonify-shop"))
    assert v.verify(charm.token(aud="gluonify-shop", iss=change(ISS))).subject == "ada"


def test_an_issuer_configured_afterwards_replaces_the_announced_one(charm: FakeCharm) -> None:
    v = CharmVerifier.from_env(platform_env(), fetch=charm.jwks)
    announced = charm.token(aud="gluonify-shop")
    v.verify(announced)
    v.issuer = ORG_ISS
    with pytest.raises(InvalidTokenError, match="another issuer"):
        v.verify(announced)
    assert v.verify(charm.token(aud="gluonify-shop", iss=ORG_ISS)).subject == "ada"


def test_after_the_issuer_of_charm_changed_new_tokens_are_refused_until_the_restart(charm: FakeCharm, clock: Any) -> None:
    v = CharmVerifier.from_env(platform_env(), fetch=charm.jwks, clock=clock)
    old, new = charm.token(aud="gluonify-shop"), charm.token(aud="gluonify-shop", iss="https://new/realms/gluonify")
    v.verify(old)
    charm.discovery = {"issuer": "https://new/realms/gluonify", "jwks_uri": "x"}
    clock.now += 1000
    with pytest.raises(InvalidTokenError, match="another issuer"):
        v.verify(new)
    assert v.verify(old).subject == "ada"
    assert CharmVerifier.from_env(platform_env(), fetch=charm.jwks, clock=clock).verify(new).subject == "ada"
