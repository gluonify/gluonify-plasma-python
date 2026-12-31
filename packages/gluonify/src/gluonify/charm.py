"""Verification of incoming Charm tokens (JWT, ES256) against Charm's JWKS.

Zero configuration on the platform (``"uses": ["charm"]``, inferred from the marker of this module):

* realm: ``GLUONIFY_OIDC_REALM`` (``org-<org>`` for an application of an organization, injected by Higgs), ``gluonify``
  when absent or empty; any other value than ``gluonify`` or ``org-<org>`` (what Charm serves) is a configuration error;
* JWKS: ``GLUONIFY_SERVICE_CHARM_URL`` + ``/realms/<realm>/protocol/openid-connect/certs``;
* issuer: ``GLUONIFY_OIDC_ISSUER`` (the stable public ``https://id.<zone>/realms/<realm>``, not the internal address);
  when absent, the one Charm announces in the discovery document of the realm, read once at its address: always checked;
* audience: ``GLUONIFY_OIDC_AUDIENCE`` (``gluonify-<app>``, injected by Higgs with the sign-in client of the application);
* roles: the ``roles`` claim.

Each value can be given explicitly (tests, special cases). Only ES256 is accepted; ``exp`` and ``sub`` are required.
The JWKS is kept 5 minutes and fetched again at once for an unknown ``kid`` (key rotation), at most every 30 seconds.
One thread fetches at a time; meanwhile, and while Charm does not answer, the keys already known keep verifying.
"""

from __future__ import annotations

import json
import math
import re
import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any, cast

import jwt

from . import _http
from .services import GluonifyServices, GluonifyServicesError, defaults
from .tls import client_context

__all__ = [
    "CERTS_PATH",
    "ENV_REALM",
    "PLATFORM_REALM",
    "CharmVerifier",
    "InvalidTokenError",
    "KeysUnavailableError",
    "Principal",
    "certs_path",
]

CERTS_PATH = "/realms/gluonify/protocol/openid-connect/certs"
"""The JWKS path of the platform realm (``certs_path(PLATFORM_REALM)``)."""
PLATFORM_REALM = "gluonify"
ENV_REALM = "GLUONIFY_OIDC_REALM"
ALGORITHMS = ("ES256",)

# The realms Charm serves: the platform's, and org-<org> with <org> a DNS label of 1 to 40 characters
# (gluonify-charm RealmOidcResource path template, gluonify-plasma Organizations.PATTERN).
_REALM = re.compile(r"gluonify|org-[a-z0-9](?:[a-z0-9-]{0,38}[a-z0-9])?")

# After the last answer with a usable key, how long the known keys serve during a read, or after an answer without a usable
# key: the default time Charm publishes a retired key (its key-retention, 1 h; a cluster may set another one).
_KEEP_KEYS = 3600.0
# One read of the JWKS: connection, TLS handshake, headers and body together; a real key set is a few hundred bytes.
_FETCH_SECONDS = 5.0
_FETCH_MAX_BYTES = 1024 * 1024
# Between two attempts while no key is known: an application started before Charm recovers as fast.
_NO_KEY_INTERVAL = 1.0
# Requests that need the outcome of a read in progress: how long one waits, and how many may (the thread pool of an
# application, 40 threads with Starlette, also serves its health endpoints). The others are told to try again.
_WAIT_SECONDS = 1.0
_MAX_WAITING = 16

_CERTS = "/protocol/openid-connect/certs"  # after the realm's address
_DISCOVERY = "/.well-known/openid-configuration"

JwksFetcher = Callable[[str], Mapping[str, Any]]


class InvalidTokenError(Exception):
    """The token is refused (expired, wrong signature, audience or issuer...). The message never contains the token."""


class KeysUnavailableError(InvalidTokenError):
    """The token cannot be judged now: Charm's keys are not known and cannot be read. The token itself may be good.

    :param retry_after: seconds before the next attempt can succeed
    """

    def __init__(self, message: str, retry_after: int) -> None:
        super().__init__(message)
        self.retry_after = retry_after


class _NoUsableKeyError(Exception):
    """Charm answered, without any key this verifier can use."""


class _NoIssuerError(Exception):
    """No issuer is configured, and Charm did not say which one is its own. The message holds nothing of its answer."""


def _named(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip())


@dataclass(frozen=True, slots=True)
class Principal:
    """The verified identity: subject, roles of the ``roles`` claim and all the claims."""

    subject: str
    roles: frozenset[str]
    claims: Mapping[str, Any] = field(repr=False)

    def has_role(self, role: str) -> bool:
        return role in self.roles

    def has_all(self, *roles: str) -> bool:
        return all(r in self.roles for r in roles)

    @property
    def organization(self) -> str | None:
        org = self.claims.get("org")
        return org if isinstance(org, str) else None


def certs_path(realm: str = PLATFORM_REALM) -> str:
    """The JWKS path of a realm: ``/realms/<realm>/protocol/openid-connect/certs``.

    :param realm: ``gluonify`` or ``org-<org>``, the realms Charm serves
    :raises ValueError: when the name is not one of them (checked before it goes into a URL path)
    """
    if not _REALM.fullmatch(realm):
        raise ValueError("not a realm Charm serves (gluonify or org-<organization>)")
    return f"/realms/{realm}{_CERTS}"


def _http_fetch(url: str) -> Mapping[str, Any]:
    if not url.startswith(("https://", "http://")):
        raise GluonifyServicesError(f"the JWKS address must be http(s): {url}")
    context = client_context() if url.startswith("https://") else None
    body = _http.get(url, context=context, seconds=_FETCH_SECONDS, max_bytes=_FETCH_MAX_BYTES)
    data: Mapping[str, Any] = json.loads(body.decode("utf-8"))
    return data


class _Flight:
    """One read of the JWKS in progress: the threads that need its outcome wait for ``done``."""

    __slots__ = ("done", "waiting")

    def __init__(self) -> None:
        self.done = threading.Event()
        self.waiting = 0


class CharmVerifier:
    """Verifies bearer tokens issued by Charm. Thread-safe.

    :param jwks_url: the JWKS address
    :param audience: the expected audience (``aud``); ``None`` disables the check (not advised)
    :param issuer: the expected issuer (``iss``); ``None``: the one Charm announces in its discovery document, read before the
        keys at ``<realm>/.well-known/openid-configuration`` and kept. The check cannot be turned off.
    :param fetch: reads the JWKS document, and the discovery document without an ``issuer`` (default: HTTP GET); injectable for
        tests
    :param clock: seconds from any origin, for the ages of the keys (default: ``time.monotonic``, which never steps back);
        the dates of a token are compared with the system's time, not with this clock
    :raises GluonifyServicesError: without an ``issuer``, when ``jwks_url`` is not the address of a realm's keys at Charm
    """

    def __init__(
        self,
        jwks_url: str,
        *,
        audience: str | None,
        issuer: str | None = None,
        fetch: JwksFetcher | None = None,
        clock: Callable[[], float] = time.monotonic,
        ttl: float = 300.0,
        refetch_interval: float = 30.0,
        leeway: float = 30.0,
    ) -> None:
        self.jwks_url = jwks_url
        self.audience = audience
        self.issuer = issuer
        self._fetch = fetch or _http_fetch
        self._clock = clock
        self._ttl = ttl
        self._refetch = refetch_interval
        self._leeway = leeway
        self._announced: str | None = None  # the issuer of Charm's discovery document, read when none is configured
        if issuer is None:
            try:
                self._discovery_url()
            except _NoIssuerError as e:
                raise GluonifyServicesError(str(e)) from e
        self._lock = threading.Lock()
        self._keys: dict[str, jwt.PyJWK] = {}
        self._usable_at: float | None = None  # last answer with a usable key
        self._attempted_at: float | None = None  # last attempt that ended, successful or not
        self._failure: Exception | None = None  # why the last attempt gave no key
        self._refresh_at = 0.0  # when the known keys are due for a new read
        self._flight: _Flight | None = None

    @classmethod
    def from_env(
        cls,
        services: GluonifyServices | None = None,
        *,
        audience: str | None = None,
        issuer: str | None = None,
        fetch: JwksFetcher | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> CharmVerifier:
        """The verifier of the platform: Charm resolved through ``services``; realm, issuer and audience from the environment.

        The keys are those of the realm ``GLUONIFY_OIDC_REALM`` (``gluonify`` when absent or empty). ``audience`` and
        ``issuer`` are defaults used when the platform does not inject them; with neither, the issuer is the one Charm announces.

        :raises GluonifyServicesError: when Charm cannot be resolved or ``GLUONIFY_OIDC_REALM`` is not a realm Charm serves
        """
        s = services or defaults()
        realm = s.env(ENV_REALM) or PLATFORM_REALM
        try:
            path = certs_path(realm)
        except ValueError as e:
            raise GluonifyServicesError(f"{ENV_REALM} is not a realm Charm serves (gluonify or org-<organization>)") from e
        charm = s.resolve("charm")
        return cls(
            charm.resolve(path),
            audience=s.env("GLUONIFY_OIDC_AUDIENCE") or audience,
            issuer=s.env("GLUONIFY_OIDC_ISSUER") or issuer or None,
            fetch=fetch,
            clock=clock,
        )

    # ------------------------------------------------------------------ keys

    def _discovery_url(self) -> str:
        realm, found, rest = self.jwks_url.rpartition(_CERTS)
        if not found or rest:
            raise _NoIssuerError(
                "no issuer is configured, and the address of the keys is not one of Charm, which would announce it:"
                " set GLUONIFY_OIDC_ISSUER, or give the issuer"
            )
        return realm + _DISCOVERY

    def _discover(self) -> str:
        """The issuer Charm announces. A document that does not name the keys and the issuer counts as no answer."""
        document = self._fetch(self._discovery_url())
        issuer = document.get("issuer") if isinstance(document, Mapping) else None
        if not isinstance(issuer, str) or not _named(issuer) or not _named(document.get("jwks_uri")):
            raise _NoIssuerError("Charm's discovery document does not name its keys and its issuer")
        return issuer

    def _needs_issuer(self) -> bool:
        return self.issuer is None and self._announced is None

    def _load(self) -> dict[str, jwt.PyJWK]:
        if self._needs_issuer():
            self._announced = self._discover()
        doc = self._fetch(self.jwks_url)
        keys: dict[str, jwt.PyJWK] = {}
        entries = doc.get("keys", []) if isinstance(doc, Mapping) else []
        if not isinstance(entries, list):
            raise ValueError("not a JWKS: keys is not a list")  # a failed read, as a body that is not JSON
        for k in entries:
            if not isinstance(k, Mapping) or k.get("kty") != "EC" or k.get("use", "sig") != "sig":
                continue
            try:
                key = jwt.PyJWK(dict(k), algorithm="ES256")
            except (jwt.PyJWTError, AttributeError, TypeError, ValueError):  # a malformed key does not hide the others
                continue
            keys[str(k.get("kid", ""))] = key
        if not keys:
            raise _NoUsableKeyError
        return keys

    def _key(self, kid: str) -> jwt.PyJWK:
        with self._lock:
            now = self._clock()
            known = self._keys.get(kid)
            flight = self._flight
            mine = flight is None and self._due(now, known is not None)
            if mine:
                flight = self._flight = _Flight()
            elif known is not None and not (flight and self._idle(now)):
                return known
            elif flight is not None:
                if flight.waiting >= _MAX_WAITING:
                    return self._without_waiting(kid)
                flight.waiting += 1
        if flight is not None:
            if mine:
                self._run(flight)
            elif not flight.done.wait(_WAIT_SECONDS):
                with self._lock:
                    flight.waiting -= 1
                    return self._without_waiting(kid)
        with self._lock:
            return self._outcome(kid)

    def _outcome(self, kid: str) -> jwt.PyJWK:
        """The key after the last attempt (under the lock), or why there is none."""
        key = self._keys.get(kid)
        if key is not None:
            return key
        if self._failure is None and self._keys:
            raise InvalidTokenError("unknown signing key")
        raise self._unavailable("keys are") from self._failure

    def _unavailable(self, what: str) -> KeysUnavailableError:
        """Why a token cannot be judged after the last attempt (under the lock)."""
        if self._failure is None:  # the first read was interrupted: nothing says that the key is unknown
            return KeysUnavailableError(f"Charm's {what} not known yet", 1)
        if isinstance(self._failure, _NoIssuerError):
            why = str(self._failure)
        elif isinstance(self._failure, _NoUsableKeyError):
            why = "Charm published no usable signing key"
        else:
            why = f"Charm's keys are not reachable ({type(self._failure).__name__})"
        return KeysUnavailableError(why, max(1, math.ceil(self._refresh_at - self._clock())))

    def _expected_issuer(self) -> str:
        """The issuer configured, or announced."""
        issuer = self.issuer if self.issuer is not None else self._announced
        if issuer is None:  # the keys were read while one was configured
            with self._lock:
                raise self._unavailable("issuer is") from self._failure
        return issuer

    def _without_waiting(self, kid: str) -> jwt.PyJWK:
        """The key as known before the read in progress ends (under the lock): its age alone never refuses a token."""
        key = self._keys.get(kid)
        if key is None:
            raise KeysUnavailableError("Charm's keys are being read", 1)
        return key

    def _too_old(self, now: float) -> bool:
        """Whether the last answer with a usable key is older than the known keys may serve without a newer one."""
        return self._usable_at is not None and now - self._usable_at >= _KEEP_KEYS

    def _idle(self, now: float) -> bool:
        """Whether nothing was read for long: a token whose key is known then waits too, a bounded time, for newer keys."""
        return self._too_old(now) and self._attempted_at is not None and now - self._attempted_at >= self._ttl

    def _due(self, now: float, known: bool) -> bool:
        """Whether the JWKS must be read now: the keys are due for a new read, or the key is unknown and no attempt is recent."""
        if self._attempted_at is None or now >= self._refresh_at:
            return True
        if self._needs_issuer():
            return now - self._attempted_at >= _NO_KEY_INTERVAL
        return bool(self._keys) and not known and now - self._attempted_at >= self._refetch

    def _run(self, flight: _Flight) -> None:
        """Reads the JWKS without the lock, records the outcome and wakes the threads waiting for it."""
        keys: dict[str, jwt.PyJWK] = {}
        failure: Exception | None = None
        try:
            try:
                keys = self._load()
            except Exception as e:
                failure = e
            with self._lock:
                self._settle(keys, failure)
        finally:
            with self._lock:
                self._flight = None
            flight.done.set()

    def _settle(self, keys: dict[str, jwt.PyJWK], failure: Exception | None) -> None:
        """Records an attempt (under the lock). Without a usable key the known ones stay: an outage must not refuse everyone."""
        now = self._attempted_at = self._clock()
        self._failure = failure
        if keys:
            self._keys = keys
            self._usable_at = now
            self._refresh_at = now + self._ttl
            return
        if isinstance(failure, _NoUsableKeyError) and self._too_old(now):
            self._keys = {}
        self._refresh_at = now + (self._refetch if self._keys else min(_NO_KEY_INTERVAL, self._refetch))

    # ------------------------------------------------------------------ verification

    def verify(self, token: str) -> Principal:
        """Verifies the token and returns its identity. May block for a read of the keys: not for an event loop.

        :raises KeysUnavailableError: if the token cannot be judged now (a subclass of the next one: catch it first)
        :raises InvalidTokenError: if the token is refused
        """
        if not token or token.count(".") != 2:
            raise InvalidTokenError("not a JWT")
        try:
            header = jwt.get_unverified_header(token)
        except jwt.PyJWTError as e:
            raise InvalidTokenError("not a JWT") from e
        if header.get("alg") not in ALGORITHMS:
            raise InvalidTokenError("algorithm not allowed (ES256 only)")
        key = self._key(str(header.get("kid", "")))
        issuer = self._expected_issuer()
        options: dict[str, Any] = {"require": ["exp", "sub"], "verify_aud": self.audience is not None}
        try:
            claims: dict[str, Any] = jwt.decode(
                token,
                key=key,
                algorithms=list(ALGORITHMS),
                audience=self.audience,
                issuer=issuer,
                leeway=self._leeway,
                options=cast(Any, options),
            )
        except jwt.ExpiredSignatureError as e:
            raise InvalidTokenError("token expired") from e
        except jwt.InvalidAudienceError as e:
            raise InvalidTokenError("token not issued for this application (audience)") from e
        except jwt.InvalidIssuerError as e:
            # the signature is checked first: the value is one that Charm's key signed
            named = jwt.decode(token, options={"verify_signature": False}).get("iss")
            raise InvalidTokenError(f"token of another issuer: {named!r}, not {issuer!r}") from e
        except jwt.PyJWTError as e:
            raise InvalidTokenError(f"token refused ({type(e).__name__})") from e
        roles = claims.get("roles", [])
        if isinstance(roles, str):
            roles = roles.split()
        if not isinstance(roles, list):
            roles = []
        return Principal(str(claims["sub"]), frozenset(r for r in roles if isinstance(r, str)), claims)
