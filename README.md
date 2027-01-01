# gluonify-plasma-python

The **Python SDK of [Gluonify](https://gluonify.io)**: what a Python application needs to run on the platform with **zero configuration**, the counterpart of the Java SDK (`gluonify-plasma`: `services`, `quarkus` and the `META-INF/gluonify/services/<service>` markers).

Python applications run on Gluonify through **path 3** of `gluonify-codex/python.md` (§ 3 bis): the `python3` of Debian 13 (CPython **3.13**) on each node, the code and its venv in a signed gzip built by Bup, the same systemd sandbox as native applications (`MemoryDenyWriteExecute=yes`). The web server is **FastAPI** with uvicorn, one process per instance (question 4 of python.md).

One distribution, **`gluonify`**, published on PyPI under the `gluonify` organisation (question 5), with an optional extra:

| Install | Import | Content |
|---|---|---|
| `pip install gluonify` | `gluonify` | discovery of platform services (`GLUONIFY_SERVICE_<APP>_URL`, service tokens), Charm (JWT verification against the JWKS, ES256), Top (configuration and secrets), the `uses` marker reader |
| `pip install "gluonify[fastapi]"` | `gluonify.fastapi` | adds fastapi and uvicorn: a dependency that authenticates a request with Charm and checks roles, health endpoints, the app factory |
| `pip install "gluonify[fermion]"` | `gluonify.fermion` | adds websockets: `FermionNode`, a Python process as a gluonify-fermion node (the message records need only the standard library) |

Importing `gluonify.fastapi` without the extra raises an `ImportError` that gives the `pip install` command.

The starter application that uses it is [`gluonify-source-python`](https://github.com/gluonify/gluonify-source-python).

## Contents
1. [What is supported, and what is not yet](#1-what-is-supported-and-what-is-not-yet)
2. [Quick start](#2-quick-start)
3. [Services: discovery and tokens](#3-services-discovery-and-tokens)
4. [Charm: incoming tokens](#4-charm-incoming-tokens)
5. [Top: configuration and secrets](#5-top-configuration-and-secrets)
6. [How to reach gDown](#6-how-to-reach-gdown)
7. [FastAPI](#7-fastapi)
8. [The uses markers (contract read by Bup)](#8-the-uses-markers-contract-read-by-bup)
   - [MCP tools of an application](#8-bis-mcp-tools-of-an-application)
9. [Configuration reference](#9-configuration-reference)
10. [Development](#10-development)
11. [Publishing on PyPI](#11-publishing-on-pypi)

## 1. What is supported, and what is not yet

| Feature | State | Notes |
|---|---|---|
| Service discovery on the platform (`GLUONIFY_SERVICE_<APP>_URL`, `GLUONIFY_<APP>_TOKEN_FILE` re-read at every call, `GLUONIFY_<APP>_TOKEN`) | ✅ | same keys, order and messages as `GluonifyServices` of the Java SDK; unit tests |
| Explicit override (`overrides=`, environment off the platform) | ✅ | `overrides` plays the role of Java system properties: it wins even on the platform |
| Platform variables (`GLUONIFY_ENVIRONMENT`, `GLUONIFY_REPLICA`, `GLUONIFY_SELF_URL`, `GLUONIFY_NODE_ADDRESS`) | ✅ | |
| Developer machine (`gluonify login <zone>`, `~/.gluonify`, discovery document `/.well-known/gluonify`, developer token refresh) | ❌ | Java only for now; off the platform, set `GLUONIFY_SERVICE_<APP>_URL` (and a token) by hand |
| Charm: verification of incoming JWT (ES256 only, `aud`, `iss`, `exp`, `sub`, `roles`) | ✅ | JWKS kept 5 min, refetched for an unknown `kid` (30 s at most), last keys kept during a Charm outage, or 1 h after an answer without a usable key; `KeysUnavailableError` (`503`) when a token cannot be judged ([§4](#keys-and-outages)) |
| Charm: realm of an organization (`GLUONIFY_OIDC_REALM=org-<org>`, injected by Higgs: the keys of that realm) | ✅ unit tests | absent or empty: the platform realm `gluonify`; anything but `gluonify` or `org-<org>` stops `from_env` (`GluonifyServicesError`), never a silent fallback; not yet checked end to end with a Python application of an organization |
| Charm: issuing tokens, OIDC sign-in of a browser (authorization code + PKCE) | ❌ | the browser side is the `@gluonify/ui` kit; a Python app only verifies |
| Top: configuration and secrets injected by the node agent (`APP_<KEY>` with `"top": true`, `<KEY>` with a literal `topNamespace`) | ✅ | no network call: Strange writes the keys into the environment before the start |
| Top: reading the vault at run time (HTTP API) | ❌ | not needed by applications; values change at the next start |
| gDown: no SDK client, the official `neo4j` driver used directly over Bolt with TLS (`GLUONIFY_GDOWN_BOLT_URL`, CA `GLUONIFY_GDOWN_CA_FILE`) | ✅ by design | snippet in [§6](#6-how-to-reach-gdown); `neomodel` as an OGM; `?gdown` inferred by Bup from the `neo4j` or `neomodel` distribution |
| FastAPI: `require_roles`, `current_principal`, `optional_principal`; 401 / 403 / 503 as `{"error": …}` | ✅ | |
| FastAPI: health `/health/live`, `/health/ready` (MicroProfile Health body, 503 when DOWN) | ✅ | not under `/q/` (the Quarkus namespace); Bup sends both paths to the platform, blocked at the ingress in PRD |
| FastAPI: app factory (`create_app`: OpenAPI `/openapi.json`, Swagger UI `/docs`, read-only on the platform, 400 with `violations`) | ✅ | Swagger UI does not follow a light/dark theme (no interface here) |
| FastAPI: MCP tools of an application (`@mcp_tool`, `mcp_router`, `create_app(mcp=True)`: JSON-RPC 2.0 `POST /mcp`, `initialize` / `tools/list` / `tools/call`, write tools need `gluonify:mcp:write`) | ✅ SDK side | [§8 bis](#8-bis-mcp-tools-of-an-application); Prism does not relay yet (app-mcp.md phases 2-3) |
| `uses` inference (`[gluonify.uses]` entry points of `gluonify`/`gluonify-*`: `gluonify` -> `charm`; distributions `neo4j`/`neomodel` -> `gdown`) | ✅ SDK side | Bup does not read them yet (contract in [§8](#8-the-uses-markers-contract-read-by-bup)) |
| FastAPI as the extra `gluonify[fastapi]` of the one distribution (`gluonify.fastapi`; clear `ImportError` without the extra) | ✅ | the former `gluonify-fastapi` distribution is gone (never published); the name stays reserved |
| Python ≥ 3.13, typed (`py.typed`, mypy strict), ruff | ✅ | |
| Publication on PyPI by Trusted Publishing with PEP 740 attestations | 🟡 | workflow ready for `gluonify`; nothing published, the trusted publisher is to be added by the user ([§11](#11-publishing-on-pypi)) |
| Fermion node client (`gluonify.fermion`: the `FermionMsg` twin as frozen dataclasses, `to_json`/`from_json`; `FermionNode`: `auth` then `hello` with skills and capacity, concurrent tasks with a heartbeat, `TaskContext.progress`, `cancel` to `SkillHandler.on_cancel`, `done`/`error` callbacks, bounded `start` queue during an outage, reconnection; a task's `progress` and `result` go on the open connection; results kept in a queue bounded in count and bytes while there is none and replayed after the next `hello`, then the starts, then one heartbeat per running task; a resent command answered by a heartbeat or by the same result instead of running twice; every send bounded in time) | ✅ | [§8 ter](#8-ter-fermion-node-client); the frames are those of the Java SDK, checked byte for byte against `gluonify-plasma/sdk/src/test/resources/fermion/*.json` (copied in `tests/fixtures/fermion`); no `fermion` uses marker (see §8 ter); tested against a fake fermion, not yet against a real one |
| Clients for Crystallon, Photon | ❌ | Java only |
| End-to-end test on a real cluster | ✅ | phase V3-4 of python.md: `gluonify-chamber/scripts/e2e-source-python.sh` with gluonify-source-python, 29/29 on 2026-10-14 (arm64): Charm tokens, Top (`APP_GREETING`), gDown over Bolt+TLS, `uses` inferred by Bup, sleep and wake; the SDK wheel is built from this checkout until it is on PyPI |

## 2. Quick start

```bash
pip install "gluonify[fastapi]"         # gluonify with fastapi and uvicorn
```

```python
from fastapi import Depends
from gluonify import Principal
from gluonify.fastapi import create_app, require_roles, serve

app = create_app("shop", audience="gluonify-shop")


@app.get("/api/hello")
async def hello(p: Principal = Depends(require_roles("shop:read"))):
    return {"hello": p.subject}


if __name__ == "__main__":
    serve(app)  # 0.0.0.0:$PORT (8080), one process
```

## 3. Services: discovery and tokens

`gluonify.endpoint("crystallon")` (or `GluonifyServices().resolve(...)`) returns an `Endpoint` (`url`, `token()`, `headers()`, `resolve(path)`, `source`). Resolution order, exactly as the Java SDK:

1. **Override**: `GLUONIFY_SERVICE_<APP>_URL` in `overrides=` (tests, tools), or in the environment **off the platform**; token `GLUONIFY_<APP>_TOKEN` (fixed) or `GLUONIFY_<APP>_TOKEN_FILE` (re-read at every call), `overrides` first.
2. **Platform** (`GLUONIFY_ENVIRONMENT` present): the address injected for a service of `uses` and the application token `GLUONIFY_<APP>_TOKEN_FILE`, written and renewed by the node agent, **re-read at every call** (a missing or empty file means "no token yet"). Absent: `GluonifyServicesError` saying the platform did not grant the service.
3. **Otherwise**: `GluonifyServicesError` saying which variable to set.

`resolve_optional` returns `None` instead when the service is simply not there. `<APP>` is the upper-case name with `-` turned into `_` (`my-svc` -> `GLUONIFY_SERVICE_MY_SVC_URL`). No token ever appears in a message or a `repr`.

## 4. Charm: incoming tokens

`CharmVerifier.from_env(audience="gluonify-shop")` builds the verifier of the platform: JWKS at `GLUONIFY_SERVICE_CHARM_URL` + `/realms/<realm>/protocol/openid-connect/certs` (`charm.certs_path(realm)`), where the realm is `GLUONIFY_OIDC_REALM` (`org-<org>` for an application of an organization, injected by Higgs; `gluonify` when absent or empty; any other name than `gluonify` or `org-<org>`, the realms Charm serves, raises `GluonifyServicesError`), issuer `GLUONIFY_OIDC_ISSUER` (when absent, the one Charm announces, [below](#the-issuer)), audience `GLUONIFY_OIDC_AUDIENCE` (injected by Higgs with the sign-in client of the application; the `audience` argument is only the default). `verify(token)` returns a `Principal` (`subject`, `roles`, `claims`, `organization`) or raises `InvalidTokenError` (the token is refused) or its subclass `KeysUnavailableError` (the token cannot be judged now, [below](#keys-and-outages)). Only **ES256** is accepted (`none`, `HS256` refused), `exp` and `sub` are required, 30 s of leeway.

### The issuer

The `iss` of every token must equal the expected issuer, character for character. **The check is always on** (changed on 2026-12-31: without a configured issuer it was silently off). The refusal names both values, never the token.

- **Configured**: `GLUONIFY_OIDC_ISSUER`, which Higgs injects with the sign-in client of the application, else the `issuer` argument. Nothing else is read.
- **Not configured**: the issuer Charm announces in the discovery document of the realm, `GLUONIFY_SERVICE_CHARM_URL` + `/realms/<realm>/.well-known/openid-configuration`, as the Java services do. It is read before the first keys and kept. **When Charm's issuer (its public address) changes, every new token is refused (401) until the application restarts**; the tokens of the former issuer pass until they expire. A document without `issuer` or without `jwks_uri` counts as no answer: `KeysUnavailableError`, asked again after 1 s. An application that gives its own `fetch` receives this address too.
- `CharmVerifier(jwks_url, issuer=None)` follows the same rule; with a `jwks_url` that is not `<realm>/protocol/openid-connect/certs`, it raises `GluonifyServicesError`: give the issuer.

### Keys and outages

The keys (JWKS) are read again after 5 minutes, or for an unknown `kid`, by one thread at a time. What a token gets:

| Situation | Its key is known | Its key is not known |
|---|---|---|
| a read is in progress | verified at once. After an idle period (keys over 1 hour old, no attempt for 5 minutes) it first waits for the read, 1 s at most and 16 requests at most, then is verified with the known key | waits 1 s at most, 16 requests at most; then `KeysUnavailableError` |
| Charm cannot be read: network, HTTP error (`404` included), a body that is not a JWKS (not JSON, `{"keys": null}`) | verified, **without limit of time** | `KeysUnavailableError` |
| Charm answers a JWKS without any usable key (`{"keys": []}`, foreign key types) | verified until the last usable answer is **1 hour** old; the next such answer then erases the keys: `KeysUnavailableError` | `KeysUnavailableError` |
| Charm answers at least one usable key | the whole set is replaced: a key it no longer holds is refused | `InvalidTokenError` |

- **Attempts**: after a failed one, the next waits 30 s while keys are known, 1 s while none is known.
- **A read** takes 5 s and 1 MiB at most (connection, TLS, headers and body together); the first one reads the discovery document before, within the same limits again, when no issuer is configured. The resolution of Charm's name is not under that limit: a slow resolver holds the one thread that reads, the others wait as in the table.
- **A withdrawn key** keeps serving while a read is in progress, and up to 30 s after Charm is back from an outage: it is refused at the latest 30 s plus one read later, when requests arrive. With Charm healthy, that is 5 minutes plus one read.
- **Clock**: the ages use a monotonic clock, so setting the machine's time does not change them. On Linux the time a machine is suspended does not count: after it wakes up, the 5 minutes, 30 s and 1 hour above resume where they were. `exp` and `nbf` always use the system's time.
- `verify` may block for a read or a wait: call it from a worker thread, not from an event loop. `gluonify.fastapi` does.

**When a token cannot be judged** (changed on 2026-12-23): `verify` raises `KeysUnavailableError`, with `retry_after` in seconds, instead of a plain `InvalidTokenError`. The token may be good; its owner must keep it and try again.

- With `gluonify.fastapi` (`current_principal`, `optional_principal`, `require_roles`, `/mcp`) there is nothing to do: it answers `503` with `Retry-After`, where it answered `401`. A token refused on its own merits stays `401`. A client that signs in again on `401` should try again later on `503`.
- An application that calls `verify` itself must catch `KeysUnavailableError` **first**. It is a subclass of `InvalidTokenError`: with `except InvalidTokenError` alone, or placed before, the application still answers `401` for an outage of Charm.

```python
from gluonify import InvalidTokenError, KeysUnavailableError

try:
    principal = verifier.verify(token)
except KeysUnavailableError as e:  # before InvalidTokenError
    return 503, {"Retry-After": str(e.retry_after)}
except InvalidTokenError:
    return 401, {"WWW-Authenticate": "Bearer"}
```

**Proxies and redirects** (changed on 2026-12-23): the keys are read directly at Charm's address; `HTTP_PROXY` and `HTTPS_PROXY` are no longer used and a redirect is a failed read. On the platform nothing changes, the address is internal. An application that reaches Charm through a proxy (a developer's machine) sees `503` on every request; it gives its own read, which then sets its own limits:

```python
import json
import urllib.request

from gluonify import CharmVerifier
from gluonify.fastapi import GluonifyAuth, create_app
from gluonify.tls import client_context


def fetch(url: str) -> dict:
    handlers = [urllib.request.ProxyHandler(), urllib.request.HTTPSHandler(context=client_context())]
    with urllib.request.build_opener(*handlers).open(url, timeout=5) as answer:  # uses HTTPS_PROXY
        return json.load(answer)


auth = GluonifyAuth(lambda: CharmVerifier.from_env(audience="gluonify-shop", fetch=fetch))
app = create_app("shop", audience="gluonify-shop", auth=auth)
```

## 5. Top: configuration and secrets

Strange reads the Top namespace of the application before the start and writes its keys into the environment. `Top().get("webhook.key")` reads `APP_WEBHOOK_KEY` (`"top": true`, namespace `<uuid>.app`), then `WEBHOOK_KEY` (literal `topNamespace`): the same code works in both cases, as `${app.webhook.key}` in Quarkus. `require`, `secret` (a `Secret` that never prints) and `require_secret` complete it.

## 6. How to reach gDown

The SDK has **no gDown client**: use the official **`neo4j`** driver directly (or **`neomodel`**, an OGM on top of it, if you prefer mapped classes). Installing either is enough for Bup to infer `?gdown` ([§8](#8-the-uses-markers-contract-read-by-bup)). With `"gdownDatabase": true` the platform injects everything, and Bolt is **TLS only**:

| Variable | Content |
|---|---|
| `GLUONIFY_GDOWN_BOLT_URL` | `bolt+s://<node>:7687`: Bolt with TLS, internal network only |
| `GLUONIFY_GDOWN_CA_FILE` | path of the platform's internal CA (PEM) that signs gDown's certificate |
| `GLUONIFY_GDOWN_DATABASE` | the application's dedicated database |
| `GLUONIFY_GDOWN_USER`, `GLUONIFY_GDOWN_PASSWORD` | its account, limited to that database |

```python
import os

import neo4j  # pip install neo4j  (Bup then infers "?gdown")

BOUNDS = {"connection_timeout": 5.0, "connection_acquisition_timeout": 5.0, "max_transaction_retry_time": 2.0}  # seconds


def gdown_driver(dev: bool = False) -> neo4j.Driver:
    url = os.environ["GLUONIFY_GDOWN_BOLT_URL"]  # bolt+s://… or neo4j+s://…
    scheme, rest = url.split("://", 1)
    if not scheme.endswith("+s") and not dev:
        raise RuntimeError("gDown: TLS required (bolt+s:// or neo4j+s://)")
    auth = (os.environ["GLUONIFY_GDOWN_USER"], os.environ["GLUONIFY_GDOWN_PASSWORD"])
    ca = os.environ.get("GLUONIFY_GDOWN_CA_FILE")
    if ca and scheme.endswith("+s"):  # the driver refuses a custom CA with "+s": same TLS, explicit trust
        return neo4j.GraphDatabase.driver(
            f"{scheme[:-2]}://{rest}", auth=auth, encrypted=True, trusted_certificates=neo4j.TrustCustomCAs(ca), **BOUNDS
        )
    return neo4j.GraphDatabase.driver(url, auth=auth, **BOUNDS)


driver = gdown_driver()
records, _, _ = driver.execute_query("MATCH (n:Note) RETURN n.title AS title", database_=os.environ["GLUONIFY_GDOWN_DATABASE"])
```

The driver refuses a custom CA with a `+s` scheme, hence `encrypted=True` with `TrustCustomCAs` on the same host and port: the connection is still TLS, verified against the platform CA. Refuse a plain `bolt://` URL outside local development (the `dev` argument). This is the code of [`gluonify-source-python`](https://github.com/gluonify/gluonify-source-python) (`src/gluonify_source/notes/gdown.py`).

`connection_timeout` bounds the opening of the TCP connection to gDown. `connection_acquisition_timeout` bounds how long a query waits to get a connection, whether a free one of the pool or a new one (TCP, TLS, handshake and sign-in). `max_transaction_retry_time` bounds how long after a first failure the driver goes on retrying a transaction. None of the three bounds a query, whose answer the synchronous driver may wait for much longer: see `bounded.py` of the sample (`src/gluonify_source/notes/bounded.py`), which gives every call a deadline.

## 7. FastAPI

`pip install "gluonify[fastapi]"`, then `from gluonify.fastapi import ...`. Without the extra, `import gluonify.fastapi` raises an `ImportError` naming the missing module and the install command; the rest of `gluonify` never imports FastAPI.

`create_app(title, audience=..., version=..., services=..., dev_identity=...)` returns a FastAPI application with:

- `app.state.gluonify` (`GluonifyServices`), `app.state.top` (`Top`), `app.state.health` (`Health`), `app.state.gluonify_auth` (`GluonifyAuth`, the Charm verifier being built on the **first** authenticated request, so the app starts even if Charm is not ready);
- dependencies `require_roles("a", "b")` (403 `missing role: …`), `current_principal` (401 with `WWW-Authenticate: Bearer`), `optional_principal`; 503 when Charm is not granted, and 503 with `Retry-After` when its keys cannot be read;
- health `/health`, `/health/live`, `/health/ready`: `app.state.health.readiness("store", check)`, a check returning `bool` or `(bool, data)`;
- OpenAPI `/openapi.json`, Swagger UI `/docs` (FastAPI's conventional paths: `/q/` belongs to Quarkus; no ReDoc). On the platform (`GLUONIFY_ENVIRONMENT` set) Swagger UI is **read-only**, as for the Quarkus services in production: no Authorize, no Try it out, every request but the contract refused (`swagger_read_only=False` or `True` overrides; `docs_url`/`openapi_url` move them). In PRD the Higgs ingress blocks `/docs` and `/openapi.json` of a Python app on public routes, like `/q/openapi` (an operator can reopen them per route with `allowManagementPaths`); the console reads the contract through Higgs; errors `{"error": "…"}`; an invalid body is a 400 `{"error": "invalid body", "violations": [{"field", "message"}]}`.

`dev_identity` gives an identity to requests **without** a token, for local development only: `create_app` refuses it when `GLUONIFY_ENVIRONMENT` is set. `serve(app)` runs uvicorn on `0.0.0.0:$PORT` (8080 by default), one process.

## 8. The uses markers (contract read by Bup)

Bup infers `uses` for Java from the `META-INF/gluonify/services/<service>` resources of the SDK jars. For Python the marker is an **entry point of the distribution metadata**, group **`gluonify.uses`**:

```toml
# packages/gluonify/pyproject.toml
[project.entry-points."gluonify.uses"]
charm = "gluonify.charm"
```

which each wheel turns into `<name>-<version>.dist-info/entry_points.txt`:

```ini
[gluonify.uses]
charm = gluonify.charm
```

**What Bup does** (the reference reader is `gluonify.markers.infer`, tested here):

1. After `pip install --require-hashes --no-deps -r <lock export>` into the venv of the build (runtime dependencies only, never the development group), Bup lists `<venv>/lib/python3.13/site-packages/*.dist-info/`. **Nothing is imported or executed**: only two text files are read.
2. A distribution is **trusted** when the `Name` of its `METADATA`, normalised by PEP 503 (`[-_.]+` -> `-`, lower case), is `gluonify` or starts with `gluonify-` (setting `gluonify.bup.uses.trusted-python`, default `gluonify`; the counterpart of `gluonify.bup.uses.trusted-groups`). Names under that prefix are reserved on PyPI by the organisation, against typosquatting.
3. In `entry_points.txt`, section `[gluonify.uses]`, each **entry name** is a service (`[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?`); the value (the module that reaches it) is informative, for the journal. An invalid name, `higgs`, `fermion` (granted only by the application's own `uses`), or an entry of an untrusted distribution is ignored with a warning.
3 bis. **Known client distributions**: whatever their marker, a distribution whose normalised name is `neo4j` or `neomodel` infers **`gdown`** (`usesSources`: `{"gdown": ["neo4j"]}`). Only its `METADATA` is read; nothing is imported. The list lives in `gluonify.markers.CLIENTS`.
4. **Merge**, as for Java: the declared services (request, else `gluonify.json`) as they are, then the inferred ones not declared, as **`?name`** (optional). Result fields `usesInferred`, `usesSources` (`{"charm": ["gluonify"], "gdown": ["neo4j"]}`), `usesEffective`.

What infers what: `gluonify` -> `charm` (its `[gluonify.uses]` entry, JWKS); the distribution `neo4j` or `neomodel` -> `gdown`, so only the apps that really reach gDown get `?gdown`; the extra `fastapi` -> none (it adds dependencies, not markers: `gluonify.fastapi` reaches services only through `gluonify`, whose `charm` marker is there with or without the extra); Top has no marker (the agent injects its values, `"top": true` is not a `uses`). `gdownDatabase` is **not** inferred for Python yet: declare `"gdownDatabase": true` in `gluonify.json`.

## 8 ter. Fermion node client

`pip install "gluonify[fermion]"`. The protocol twin (`Auth`, `Hello`, `Start`, `Command`, `Result`, `Progress`, `Done`, `Cancel`, `Error`, `SkillDescriptor`, `NodeCapacity`, `Window`…) writes exactly the JSON of the Java SDK (`to_json`: field order, `t` first, absent values left out, sorted slot maps); `from_json` ignores unknown fields and raises `FermionProtocolError` for an unknown type. `Hello.matrix` (optional, stripped, blank read as absent, left out of the JSON when absent; the twin of the Java `FermionMsg.Hello.matrix`) is the gluonify-matrix bundle version (default BPMN2/DMN models) the node was built against: fermion loads that verified bundle when it is above its own (gluonify-fermion README, "Automatic schema updates"); a node without the field and a fermion that does not know it both keep working, and the shared fixtures do not carry it. A node:

```python
from gluonify.fermion import FermionNode, NodeCapacity, SkillFailure, SkillHandler, TaskContext, INTERRUPTED


class Run(SkillHandler):
    action = "AGENT_RUN_L0_EDGE"
    requires = {"heavy": 1}

    async def handle(self, context: TaskContext):
        await context.progress({"phase": "edit"})  # structured event, kept in fermion's timeline
        if context.cancelled.is_set():
            raise SkillFailure(INTERRUPTED, "stopped")
        return {"branch": "run/T-1/r-7"}


node = FermionNode(
    "https://fermion.lan",
    "superposition",
    "agent-mac",
    token=read_token,
    handlers=[Run()],
    capacity=NodeCapacity.of({"heavy": 1}, ["23:30-07:00"]),
)
node.on_done(lambda correlation_id, payload: ...)  # end of a workflow this node started
node.on_start_unknown(lambda correlation_ids, may_have_started: ...)  # starts left without an answer
await node.run()  # until await node.stop()
```

| Item | Behaviour |
|---|---|
| connection | `<url>/ws/fermion/<app>-<node>` (`http(s)` becomes `ws(s)`; plaintext `http`/`ws` only toward a loopback, private or link-local address, the platform's internal network: any other plaintext URL is a `ValueError`, so the token never travels in clear outside it), first frame `auth` with `token()` (called at each connection; no token: no connection, retried), then `hello`; reconnection every `reconnect_interval` (10 s); everything a running task sends (heartbeats, `context.progress` events, its `result`) goes on the connection open at that moment, never the one its command came by. After each `hello` the node sends, in this order: the results of the tasks that ended during the outage (those of one frame first, then oldest first, each with its `task_id`), the queued starts, one heartbeat per task still running, so that fermion keeps those tasks here instead of sending them again, then a long result on which a connection was already lost. Heartbeats and events are never queued (an event sent while disconnected is dropped); a replay that fails ends the session and leaves the rest queued for the next one |
| what the log never holds | the token, and the user name and password of an address that has them (`https://user:password@host`; they still go into the handshake): log lines, `repr(node)` and the errors about the address give it without that part. **The DEBUG lines of `websockets` are off for the node's connection, whatever level the application sets and whenever it does**: they hold every frame, the token in the first one, and the headers of the handshake. Its INFO lines and above still go to the logger `websockets.client`. In their place the kit writes one DEBUG line per message it sends or reads (`fermion-node=frame-out` or `frame-in`: type, `correlationId`, `taskId`, bytes; never the content; when its turn to be sent comes, not a proof that it left). An error quoted in the log loses the user part of any other address too (a proxy of `https_proxy` and the like, a redirection), and may then begin with `...`. Ids and texts written on a line of the kit have what does not print escaped, and are cut at 500 characters; the traceback of a handler's exception stays as it is. Not covered: a `connector` of your own (pass it a logger above DEBUG), `node.url`, which is the whole address, and what your callbacks and handlers log or raise |
| settings | `config=FermionClientConfig(...)` (frozen dataclass, after Java's `FermionClientConfig`; the published arguments `reconnect_interval`, `heartbeat_interval` and `queue_size` stay arguments): `result_queue_size` (100; Java `gluonify.fermion.client.result-queue-size`), `result_queue_bytes` (16 MiB, `DEFAULT_RESULT_QUEUE_BYTES`; `result-queue-bytes`), `send_timeout` (30 s; `send-timeout`), `matrix` (none; `matrix`, see the matrix row) |
| result queue | results wait for the next connection in a queue bounded by `result_queue_size` (100 results; `0`: none kept) and `result_queue_bytes` (16 MiB, UTF-8 size of the frames), both in `FermionClientConfig`; past a bound the oldest is dropped, a single result larger than `result_queue_bytes` at once, each with one WARNING that names its ids only (`fermion-node=result-dropped correlationId=… step=… taskId=… dropped=N`); `queued_result_count` (a long result sent and not confirmed yet is not in it) and `dropped_result_count` (`outbox_count` is the former name of the first). The long results not confirmed yet are kept beside, within the same bounds; past them the oldest is taken for delivered. A dropped result never reaches fermion: the task stops beating, fermion sends it again after its reconnection window or result deadline, and **the handler runs a second time**. |
| resend or retry | a **resend** follows no result (reconnection, missed deadline, redistribution) and keeps the `task_id`; a **retry** follows a failed result and, since gluonify-fermion round 83, carries a new `task_id` (an older fermion kept the failed one); the node goes by what it knows of the entry: running here: a resend, answered by one heartbeat and not started again; succeeded here (its result waiting, or sent and remembered: the last 100 successes, 4 MiB at most, oldest forgotten first, a larger one not remembered): a resend, answered by that same result frame (fermion drops a duplicate), the handler does not run; failed here, or unknown: it runs (a retry must run, under either fermion). A failed task leaves the running set before its result goes out, and failures are never remembered. A command without `task_id` (an older fermion) cannot be told from a new entry and runs. A `cancel` for a task that does not run here also drops its result, waiting or remembered, and is acknowledged as before |
| bounded sends and stop | every send waits at most `FermionClientConfig.send_timeout` (30 s), a heartbeat or event at most the smaller of that and 5 s: a connection whose peer stops reading fails the send instead of holding the node back: a start that had not left whole stays queued, another one is not sent again (see "a start sent" below); a result, once written, is not written again on that connection and leaves again only on the next one, unless the peer answers a ping behind it (a `busy` or an `interrupted` does not leave again, see `code` below); a stall before the `hello` leaves no connection. A heartbeat waits for the long message being sent to leave, and its bound counts from there; an event does not wait longer than its bound, and is dropped. `await node.stop()` closes the connection first (at most 5 s, of which a long message being sent has 4 to leave; past that it is cut, close code 1011), so a send stalled on it fails at once, then cancels the running tasks; a result produced during the stop is still sent while the connection is open, and dropped with a WARNING otherwise (never queued); the results and starts left are counted (`fermion-node=shutdown node=… results=N not delivered`, `pending=N not submitted`, `results=N sent, not confirmed` for the long ones) |
| tasks | each `command` runs in its own asyncio task; `SkillFailure(kind, message)` is a failure with that kind, any other exception a failure without kind; a heartbeat `progress` every `heartbeat_interval` (60 s; `0` disables the periodic one, the heartbeat after a `hello` and the answer to a resend stay) while the handler runs |
| cancel | `cancel` sets `context.cancelled`, fills `context.cancel` and calls `on_cancel` (no-op by default); for a task that does not run here the node answers `interrupted` at once (`Result.interrupted(cancel)`: the cancel's reason, step and `task_id`). A cancel that carries a `task_id` stops that entry only (a task started without one is found by its step, never a task of another entry); without one, the task of the instance and step (of the instance when the step is absent) |
| message sizes | sent: a message of at most 57,344 UTF-8 bytes is one WebSocket frame; a longer one (result, start, event) leaves in several frames of at most 57,344 bytes, cut between characters, because fermion cuts the connection on a frame over 65,536 bytes. That limit applies to the frame as it travels: with `permessage-deflate` (offered by default) each frame carries its compressed piece, and the margin covers a text that compression makes longer. A whole message is limited by the receiver: 50 MB by fermion, less where an ingress stands between (262,144 bytes by default on the platform's), which closes the connection past it: return a reference rather than a very large result. A long message given up by `send_timeout` still goes out to its last frame, and the connection keeps serving. A result given up is not written again on that connection: it counts as sent once the peer answers a ping behind it, and is sent again on the next connection otherwise (with a `connector` of your own that has no `ask`, always). Received: a command of up to 80 MiB, in one frame or several. A `connector` of your own receives each message whole and cuts it itself |
| long results | a result of several frames (over 57,344 bytes) counts as delivered once the peer answered the ping that follows it and the connection outlived that answer by 10 s (20 s while fermion has said nothing on the connection). A connection that ends before gives it back to the queue; it is then sent alone and after everything else, so the node serves in between (past 60 s of waiting behind other long results, those wait for it). When the peer **closed** the connection three times on it (a refusal by the size, for instance over the ingress' 262,144 bytes; a close within 10 s after a long event or start counts as a cut), or it was lost ten times in any way, a failure of kind `RESULT_NOT_DELIVERABLE`, "the result could not be delivered: N bytes", is sent in its place, with a WARNING. **For fermion that is a failed result: it retries the step, and the handler runs again**, with the same end when the size is refused: return a reference. The count starts again after a confirmation, or when two losses are more than an hour apart. A `connector` whose connection has no `send_asking` gets no ping: the 10 s count from the send |
| results of one frame, starts | a send succeeds once the system's network buffers have taken the message, which is not a receipt. A result sent before fermion said anything on the connection, or less than 10 s ago, may be sent again when fermion ends the connection (next row). Otherwise, when the connection is cut just after, a success is remembered and sent again when fermion resends the command, and a failed task runs again. A start is never confirmed: see "a start sent" |
| end by fermion | an `error` without `correlationId` ends the connection: `on_error` is called and the node closes it, then reconnects at the usual interval. Its optional `code` (fermion of 2026-12-30 or later; not shown by `Error`) decides for the results sent on it, see the next table, and for the starts, see "a start sent" |
| starts | `await start_workflow(workflow, correlation_id, payload, global_transaction_id, organization)`; during an outage the frame waits in a queue of `queue_size` (100), `FermionQueueFullError` when full, replayed after `hello`. A start that cannot be written is refused at once and never queued: `ValueError` when a text holds half of a surrogate pair, `TypeError` for a value that is not JSON; so is one with an empty `correlation_id`, `ValueError`. Before, none of these raised: the first two stayed first in the queue and nothing after them left; an empty id was sent, and fermion refused it. The text of the frame is written once, by `start_workflow`: changing the payload afterwards changes nothing. **Once `stop()` is called, `start_workflow` raises `FermionStoppedError`** (a `RuntimeError`) and the start is neither sent nor queued, also when it was waiting for its turn at that moment; before, it returned normally and logged a WARNING |
| starts left without an answer | `node.on_start_unknown(callback)`, called `callback(correlation_ids, may_have_started)`, a function or a coroutine function (`None` takes it away). Called when a connection has ended or the node stops, never while the connection lives; once per batch, with every `correlation_id` as submitted (no limit of 100, nothing escaped), each once. `may_have_started=True`: they were given to the network, and the connection ended (any ending but `SIGN_IN_REFUSED`) or the node stopped while nothing said that they had arrived: those sent since fermion's last `command`, `done` or `error` with a `correlationId`, those sent in the last 55 s although fermion spoke of another execution since (a network that no longer carries what the node sends is noticed only after that long: the connection's `ping_interval` 20 s, `ping_timeout` 20 s and `close_timeout` 10 s, plus 5 s; read from the connection, so a `connector` of your own that sets others, or has attributes of these names, changes it; 960 s when one of them is `None`), and those whose send failed, however long ago. Some did arrive: **look for their executions before submitting them again**. `False`: they did not start, submit them again: still waiting at `stop()` (on another node, this one raises), or sent on a refused connection beyond what is kept; in that second case those kept have just filled the queue when its count was the limit, so `start_workflow` raises `FermionQueueFullError` inside the callback: submit them once `pending_count` has gone down. Never called for a start fermion answered for (`on_done`, `on_error`, a `command`), one the node sends again itself, or one for which `start_workflow` raised. An id submitted again is a new start, and may be told again. What the callback raises is logged (`callback failed`) and goes no further; it may call `start_workflow`. The node waits for it before it reconnects: keep it short. `stop()` waits 5 s at most for all the batches, then cancels the callback and goes on, whatever it does of that, and a WARNING `start-unknown batches=N not told` counts the batches left, which another `stop()` tells; a plain function that blocks cannot be cancelled: `stop()` returns after it, without telling the next batch past the 5 s. A callback that never ends outside a stop keeps `run()` from ending, as `on_error` would. When `run()` is cancelled without `stop()`, nothing is told until `stop()` is called. Without a callback only the log lines below say it, and they do not name the starts of the last 55 s that fermion spoke after |
| a start sent | **Not sent again by the node once it was handed over whole** (its last byte given to the connection, even when the send then fails or times out; so for every start on the connection of a `connector` of your own, unless it can tell: **it must provide `is_open`**, a bool. Without one, a start whose `send` raises counts as handed over, since it may have been written first: it is given once, and the WARNING says "may have left, not queued"), **except after `SIGN_IN_REFUSED`**: fermion applied nothing, and the starts of that connection leave again on the next one, the same text, first and in their order. The first `queue_size` of them are kept, within 16 MiB in all (the first one always; not configurable), a WARNING `fermion-node=starts-lost` names the others. After any other ending (another `code`, none, a cut), one WARNING `fermion-node=start-unknown` names the `correlation_id`s (100 at most) of those sent since fermion's last `command`, `done` or `error` with a `correlationId`: fermion may have started them, **look for their executions before submitting them again**. At `stop()` an INFO line gives them as "sent, not confirmed". The application is told by `on_start_unknown`, see above. Fermion (since 2026-12-31) ignores an identical start only while its execution goes on; once it is over, a copy runs it again in full. A start sent just before such a frame and lost with the connection is not named. A start not handed over whole stays first in the queue and leaves on the same connection when the long message before it has left (when the connection does not take it, tried again after 1 s, then twice as long each time, 60 s at most), or on the next one. When a `command`, a `done` or an `error` with its `correlation_id` comes while it waits, it is taken out (WARNING `start-dropped`): it did start, or was refused. **Do not submit a `correlation_id` again while its execution goes on**: nothing tells the answer to the first start from one to the second, which is then dropped. These lines write what does not print in a `correlation_id` as an escape, and its first 200 characters. Before, a start whose send had failed or timed out was sent again even if it had left, and one of a refused connection was lost without a word |
| `busy` | a handler may raise `SkillFailure(BUSY, …)`: fermion gives the task to another node without counting an attempt |
| task identity | `Command.task_id` / `TaskContext.task_id` (`None` from an older fermion): an opaque id of one entry of the engine into a step, the same on every resend of that entry, which follows no result (result deadline, reconnection, redispatch), new for an automatic retry after a failed result (since gluonify-fermion round 83; an older fermion kept the failed entry's id), a loop iteration, a fork branch or an operator's `resumeFailed`; use it, not `(correlation_id, step_id)` (a loop repeats that pair), as the idempotency key of a side effect. Since round 79 every `Result` and `Progress` of a task (heartbeat, `context.progress`, `Result.ok`/`failure`, `TaskContext.ok`/`failure`) repeats its command's `task_id`, and running tasks are keyed by it (else by `(correlation_id, step_id)`), so two entries of one step run side by side and the end of one removes only its own registration; `Cancel.task_id` names the entry to stop. `Done.execution_id` and `Error.execution_id` (optional) identify the run of the execution the report belongs to; both are left out of the JSON when `None` |
| matrix version | `config=FermionClientConfig(matrix="0.9.5")` announces it in `hello`; absent or blank, the environment variable `GLUONIFY_FERMION_CLIENT_MATRIX` (read when the node is built; the Java property `gluonify.fermion.client.matrix`); neither: nothing announced; only a release version `x.y.z` (one to four digits each) is announced, in its canonical form (`01.2.3` as `1.2.3`, as fermion records it); an unfiltered placeholder (`@gluonify.matrix.version@`, `${gluonify.matrix.version}`) is announced as nothing with one INFO line, any other value (`1.2`, `1.2.3-rc1`, a range) with one WARNING, at construction, and the node starts anyway; a `Hello` built by hand keeps any text |

| `code` | Meaning | Results sent on the connection |
|---|---|---|
| `SIGN_IN_REFUSED` | never signed in: nothing was applied | no loss is counted for a long one; the short ones sent before fermion said anything, or in the last 10 s, are sent again. So is a long one that the silent connection had outlived by 20 s (a slow sign-in), within 100 results and 4 MiB; past that a WARNING names what may be lost, and a `busy` or an `interrupted` of that size |
| `CONNECTION_ENDED` | it had been signed in: what was sent may have been applied | a loss (a cut) for a long one, even when fermion had said nothing else. The short ones sent before fermion said anything, or in the last 10 s (the last 100, 4 MiB; one line of the log gives the least number of those beyond), are sent again when they carry a `task_id`, by which fermion drops a second one; without it they are not, and a WARNING names them. A `busy` or an `interrupted` is never sent again, see below. A long one is sent again even without a `task_id` (a task sent by a fermion older than round 68): that copy could count for a later entry of the step |
| absent or `null` (an older fermion) | most often a refused sign-in when fermion said nothing else | once fermion spoke: as after `CONNECTION_ENDED`; a fermion older than its round 83 keeps the `task_id` after a failed result, so the second copy of a short failure could count against the retry. Before: no loss is counted and all are sent again, as after `SIGN_IN_REFUSED`, so **one may reach fermion twice**; without a `task_id` only its check of the awaited step protects |
| another value, or not a string (a fermion this kit does not know) | not known, never read as a refused sign-in | once fermion spoke: as after `CONNECTION_ENDED`. Before: no loss is counted, and those with a `task_id` are sent again, short or long; a WARNING names the others |
| no `error` at all: the connection is cut or closed | nothing is known: fermion says nothing when it accepts a sign-in, nor when it applies a result | a loss for a long one, which is sent again; the short ones whose send succeeded are taken for delivered; a WARNING names a failure, or one without a `task_id`, sent in the last 10 s, or at any time when fermion had said nothing (one line gives the number of those beyond the last 100, 4 MiB). A short one whose send failed is sent again when it carries a `task_id`, and named otherwise |

**A `busy` or an `interrupted`**, of any size, is sent again only after `SIGN_IN_REFUSED`, or after an `error` without `code` when fermion had said nothing else. In every other case, a plain cut included, one that was written to the connection (in the last 10 s, for a short one once fermion spoke) is not sent again but named in a WARNING (`fermion-node=result-unknown`, ids only): fermion may keep the `task_id` after it, so a second one could answer a new command. If the first one was lost, fermion sends the task again after its result deadline. One that was not written whole (no connection, one already closed, or a long one whose send failed before the last frame) is sent as any other result. A short one whose send failed counts as written, and so does a long one on the connection of a `connector` of your own that has no `send_asking`, unless the connection's `is_open` was false. When a task runs again here under the same `task_id`, its former failure or `busy`, sent or not, is forgotten.

**No `fermion` uses marker: the grant is explicit** (decision of the user, 2026-10-21). Unlike the Java `fermion-client` (a separate artifact that carries its marker), `gluonify.fermion` is part of the base distribution, and an extra adds dependencies, never markers (§8): a marker here would grant Fermion to every Python application. An application that is a Fermion node declares `"uses": ["fermion"]` in its appspec or `gluonify.json` (Bup keeps the declared services); `markers.infer` and Bup ignore a `fermion` marker from any distribution (`explicit uses only`).

## 8 bis. MCP tools of an application

An application can declare **business tools** (diagnostics, internal state, statistics, settings) that a customer's AI assistant calls through **Prism**, the customers' MCP, as `app.<application>.<tool>`. The application manages no AI token, rate limit or audit: Prism does. Specification: `gluonify-codex/app-mcp.md`; the Java counterpart is the Quarkus helper of `gluonify-plasma`, with the same wire behaviour.

```python
from pydantic import BaseModel, Field

from gluonify import Principal
from gluonify.fastapi import create_app, mcp_tool

app = create_app("shop", audience="gluonify-shop", mcp=True)  # mounts POST /mcp


class StatsInput(BaseModel):
    days: int = Field(7, ge=1, le=90)


@mcp_tool(name="order_stats", description="Number of orders per day over the last N days.")
def order_stats(args: StatsInput, caller: Principal) -> dict:
    return {"days": args.days, "orders": count_orders(args.days)}


@mcp_tool(name="reset_cache", description="Empties the product cache.", write=True)
async def reset_cache() -> str:
    ...
    return "cache emptied"
```

**API** (`gluonify.fastapi`):

| Item | Role |
|---|---|
| `@mcp_tool(name=, description=, write=False, input_schema=None, registry=None)` | declares a function (sync or async). `name` defaults to the function name, `description` to the first paragraph of the docstring |
| arguments | at most one parameter for the arguments: annotated with a pydantic `BaseModel` (the input schema is the model's JSON Schema, the arguments are validated against it) or, with `input_schema=` (JSON Schema of type object), a `dict`; no parameter = no argument. A parameter annotated `gluonify.Principal` receives the caller's identity |
| result | a `str` (as is) or anything pydantic serialises to JSON (`BaseModel`, `dict`, `list`...). A `dict`/model result is also returned as `structuredContent`. An exception becomes an `isError` result saying only `the tool failed` (detail in the `gluonify.mcp` log, never to the AI) |
| `mcp_router(registry=None, path="/mcp")` | the `APIRouter` serving `POST /mcp`; the registry is read at each request. `create_app(..., mcp=True)` includes it for the tools of `@mcp_tool` (`mcp=<McpRegistry>` for your own registry) |
| `McpRegistry` | the declared tools (`.tool(...)` decorator, `.tools()`, `.clear()`); `mcp_tool` fills `gluonify.fastapi.mcp.default_registry` |

**Wire behaviour** (identical in Java): JSON-RPC 2.0 over `POST /mcp`, `application/json`, one message per request (no batch, no streaming).

| Message | Answer |
|---|---|
| `initialize` | `protocolVersion` (the client's when it is `2025-06-18`, `2025-03-26` or `2024-11-05`, else `2025-06-18`), `capabilities: {"tools": {"listChanged": false}}`, `serverInfo` |
| `tools/list` | `{"tools": [{"name", "description", "inputSchema", "annotations": {"readOnlyHint": !write}, "write": bool}]}` sorted by name |
| `tools/call` `{"name", "arguments"}` | `{"content": [{"type": "text", "text": ...}], "structuredContent"?: {...}, "isError": false}`; a tool failure, a value that is not JSON (`NaN`, half of a surrogate pair) or a response over the limit is `"isError": true` with a generic text |
| message without `id` (notification) | `202`, empty body |
| unknown method | JSON-RPC error `-32601` |
| invalid params: missing or non-string `name`, `arguments` not an object, **unknown tool**, arguments invalid for the model, arguments over 64 KiB | JSON-RPC error `-32602` |
| not JSON (also: nested too deeply, `NaN` or an infinite number, half of a surrogate pair) / not a JSON-RPC 2.0 request | `-32700` / `-32600` |
| body over 68 KiB (64 KiB + envelope) | HTTP `413` `{"error": "request too large"}`; without `Content-Length` the body is read up to the limit, no further |

Errors of JSON-RPC are HTTP 200 with an `error` object; authentication and rights are HTTP errors (below).

**Limits** (constants of `gluonify.fastapi.mcp`, same as Prism and the Java helper): tool name `[a-z][a-z0-9_]{0,40}`; at most **50** tools; input schema at most **16 KiB**; arguments at most **64 KiB**; response at most **256 KiB**. The first three are checked **at declaration** (`ValueError`, so the application does not start with an invalid tool); a name declared twice is refused too.

**Caller identity.** Prism calls with the existing **application-to-service Charm token** (ES256, JWKS, audience of the application), no new header (app-mcp.md decision 3). `POST /mcp` uses the application's `GluonifyAuth` (the dependency `current_principal`): `401` `{"error": ...}` with `WWW-Authenticate: Bearer` without a valid token (missing, bad signature, wrong audience, expired); `503` when Charm is not granted or its keys cannot be read (`Retry-After`). **Only the relay may call**: on top of that check, the token must carry the claims Higgs puts in application-to-service tokens, `gluonify_kind` = `service` and `gluonify_app` = `prism` (configurable: `mcp_router(relay_app="prism")`, `create_app(..., mcp_relay_app=...)`). Any other valid token (a customer's user token for the same audience, another application's service token, a node token) is `403` `{"error": "only the platform's relay (Prism) may call /mcp"}`; 401 stays for a missing or invalid token. Prism's token may list and call **read** tools. A tool declared `write=True` needs the role **`gluonify:mcp:write`** (`gluonify.fastapi.WRITE_ROLE`) in the `roles` claim of the token: `403` `{"error": "missing role: gluonify:mcp:write"}` otherwise, before the tool runs. That role is the choice of this SDK (app-mcp.md fixes none): Prism puts it in the token of a call it relays for an **approved** write proposal (decision 4), and in no other token. The Java helper must use the same role and the same `403`. Prism's token never reaches the application as the AI's token: the application only sees Prism's own identity, and the response is untrusted data for Prism (it never interprets it).

**Exposure.** `/mcp` is meant for the **internal listener** only; Higgs blocks it at the public ingress in PRD (`ManagementPaths`, like `/health/`), nothing to configure here. It is not in the OpenAPI contract.

**The marker Bup reads.** The distribution carries a second entry-point group, **`gluonify.mcp`** (it is a capability, not a service, so it is **not** in `gluonify.uses` and must never become a `?mcp` service):

```ini
[gluonify.mcp]
mcp = gluonify.fastapi.mcp
```

Same reading rules as the `uses` markers (nothing imported, only `entry_points.txt` of the trusted distributions `gluonify` / `gluonify-*`, PEP 503 names); the reference reader is `gluonify.markers.serves_mcp(site_packages)`. Bup sets `mcp: true` for the application when it finds it (app-mcp.md § 3, decision 2). Limitation: the marker says that the SDK able to serve MCP is installed, not that the application mounted the router (a single distribution; the `fastapi` extra adds no marker). Prism's discovery at deployment (`tools/list`) is the confirmation: an application without `/mcp` answers 404 and nothing is relayed. A stricter signal (a dedicated `gluonify-mcp` distribution behind an extra `gluonify[mcp]`) stays possible if false positives matter.

## 9. Configuration reference

There is nothing to configure on the platform. Variables read:

| Variable | Read by | Role |
|---|---|---|
| `GLUONIFY_ENVIRONMENT` | services | present = on the platform |
| `GLUONIFY_SERVICE_<APP>_URL` | services | address of a service of `uses` |
| `GLUONIFY_<APP>_TOKEN_FILE` / `GLUONIFY_<APP>_TOKEN` | services | application token (file re-read at every call) / fixed token |
| `GLUONIFY_REPLICA`, `GLUONIFY_SELF_URL`, `GLUONIFY_NODE_ADDRESS` | services | instance information |
| `GLUONIFY_OIDC_ISSUER`, `GLUONIFY_OIDC_AUDIENCE` | Charm | expected issuer (when absent, the one Charm announces) and audience |
| `GLUONIFY_OIDC_REALM` | Charm | realm whose keys verify the tokens: `org-<org>` (injected by Higgs for an application of an organization), `gluonify` when absent or empty; another value stops `CharmVerifier.from_env` |
| `GLUONIFY_CA_FILE` (alias `GLUONIFY_GDOWN_CA_FILE`) | `gluonify.tls.client_context()`: Charm JWKS, Fermion `wss://` | PEM root of the cluster's internal authority, trusted in addition to the system's; absent or unusable: the default context (logged once) |
| `GLUONIFY_FERMION_CLIENT_MATRIX` | `FermionNode` | gluonify-matrix bundle version announced in `Hello.matrix` when `FermionClientConfig.matrix` is absent or blank; blank: nothing announced; only a release version `x.y.z` is announced (canonical form), a placeholder or another value is announced as nothing with one log line |
| `APP_<KEY>`, `<KEY>` | Top | configuration and secrets |
| `PORT` | `serve` | listening port (default 8080), host always `0.0.0.0` |
| `GLUONIFY_TLS_CERTIFICATE_PEM` / `GLUONIFY_TLS_PRIVATE_KEY_PEM` | `serve` (`gluonify.tls.server_context()`) | the port's certificate and key, issued by the cluster's internal authority when the specification sets `tls: true` (internal TLS stage 2: the application opts in with `"tls": true` in `gluonify.json`; Bup checks the entry point `[gluonify.tls] tls` of this distribution); with them the port serves HTTPS only (TLS 1.2 at least); half a pair or a value that is neither PEM nor its base64 stops the start. The key reaches `ssl` through an anonymous memory file on Linux (`memfd`), never a disk; on macOS and Windows (development) through an owner-only temporary file removed at once |

## 10. Development

**Why uv** (and not hatch): uv gives a **workspace** (the distribution in `packages/`, one lock file, editable install) and a **universal lock file with hashes** (`uv.lock`), and `uv export --format requirements-txt` produces the `--require-hashes` file that Bup installs with plain pip (python.md § 3 bis.3). Hatch has no cross-project lock. The build backend stays **hatchling** (standard PEP 517, what PyPI and pip see), so uv is only a development tool.

```bash
uv sync                    # Python 3.13 (.python-version), gluonify[fastapi] in editable mode, dev group
uv run pytest --cov        # the whole suite (test_lint runs ruff check: a violation fails the tests), coverage >= 99 % required (ratchet, gluonify-plasma README "Quality gates")
uv run ruff check . && uv run ruff format --check .
uv run mypy                # strict
uv build --package gluonify  # dist/gluonify-*.whl and sdist
```

Layout: `packages/gluonify/src/gluonify/` (`services.py`, `charm.py`, `top.py`, `markers.py`), `packages/gluonify/src/gluonify/fastapi/` (`auth.py`, `health.py`, `mcp.py`, `app.py`), `tests/` (Charm faked by a P-256 key pair and its JWKS). CI: `.github/workflows/ci.yml` on every push.

## 11. Publishing on PyPI

`.github/workflows/publish.yml` publishes the distribution **`gluonify`** by **Trusted Publishing** (OIDC of GitHub Actions, no token stored) with **PEP 740 attestations**, only on a tag `vX.Y.Z` whose value equals its version, after the tests, in the GitHub environment **`pypi`**, which must require a manual approval. To do once, by the user:

1. **GitHub**, repository `gluonify/gluonify-plasma-python` -> Settings -> Environments -> New environment `pypi` -> *Required reviewers*: yourself; *Deployment branches and tags*: tags `v*` only.
2. **PyPI**, account of the `gluonify` organisation -> *Your projects* -> *Publishing* -> *Add a new pending publisher* (the project does not exist yet), **once**: PyPI project name `gluonify`, owner `gluonify`, repository `gluonify-plasma-python`, workflow `publish.yml`, environment `pypi`. FastAPI is the extra `gluonify[fastapi]`, not a project of its own.
3. Reserve the derived names against typosquatting (python.md question 5), for example `gluonify-fastapi`, `gluonify-gdown`, `gluonify-charm`, `gluonify-top`, `gluonify-sdk`, `gluonify-flask`, as pending publishers too, or as empty placeholder releases.
4. Release: set the version in `packages/gluonify/pyproject.toml` (and `__version__` in `gluonify/__init__.py`), commit, `git tag v0.1.0 && git push origin v0.1.0`, then approve the `pypi` deployment in the Actions tab.
5. Check: `pip download gluonify==0.1.0` and the "Provenance" of the files on PyPI.

## License

Copyright (c) 2026 Gluonify.

This repository is released under the [Apache License, Version 2.0](LICENSE). You may use, modify and
redistribute it, including commercially, under the terms of that license; it is provided "as is",
without warranty. Third-party components remain under their own licenses (see `NOTICE` where present).
