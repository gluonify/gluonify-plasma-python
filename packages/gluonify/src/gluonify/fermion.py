"""Fermion node client: the twin of the Java SDK's ``FermionMsg`` and of ``fermion-client``.

The messages are frozen dataclasses; :func:`to_json` writes them exactly as Jackson does on the Java side (field order, ``t``
discriminator, absent values left out, sorted slot maps), so the fixtures of ``gluonify-plasma/sdk/src/test/resources/fermion``
read and write back byte for byte in both languages. :class:`FermionNode` (extra ``gluonify[fermion]``, which adds ``websockets``)
connects a Python process to gluonify-fermion as a node: ``auth`` then ``hello``, the tasks run concurrently with a heartbeat,
``cancel`` reaches the running handler (a cancel for a task that does not run here is acknowledged at once with
:meth:`Result.interrupted`), ``done`` and ``error`` reach the callbacks, ``start`` frames wait in a bounded
queue during an outage, and the node reconnects by itself. A task's frames (``progress``, ``result``) go on the connection that is
open when they are sent, never on the one its command came by.

Reconnection (round 81, as Java's ``FermionClient`` and ``ResultOutbox``): a result produced during an outage waits in a queue
bounded in count and bytes (oldest dropped first, with a warning and a counter); heartbeats and events are never queued. After
each ``hello`` the node sends, in order, the queued results, the queued starts, then one heartbeat per task still running. A
command fermion sends again for an entry (``taskId``) that runs here is answered by one heartbeat, one whose success is known here
(waiting, or among the last successes sent) by that same result; a failed or unknown entry runs (a retry carries a new
``taskId`` since gluonify-fermion round 83; an older fermion kept the failed one, and a retry must run). Every send is
bounded in time, and :meth:`FermionNode.stop` closes the connection first.

Task entry (``taskId``, round 79, as Java's ``FermionClientEndpoint``): every ``result`` and ``progress`` repeats the
``taskId`` of its ``command``; a running task is known by its ``taskId`` when the command carries one (by ``correlationId`` and
``stepId`` otherwise), so a ``cancel`` that names an entry stops that entry only, even when another entry of the same step runs
beside it.
"""

from __future__ import annotations

import asyncio
import ipaddress
import json
import logging
import os
from abc import ABC, abstractmethod
from collections import deque
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import MISSING, dataclass, field, fields
from datetime import UTC, datetime, time, timedelta
from typing import Any, ClassVar, Protocol
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from .tls import client_context

log = logging.getLogger(__name__)

PROTOCOL = 1
"""Protocol version announced in :class:`Auth` (unchanged by the additive frames ``done`` and ``cancel``)."""

INTERRUPTED = "interrupted"
"""``error_kind`` of the :class:`Result` that acknowledges a cancelled task."""

BUSY = "busy"
"""``error_kind`` of a node that cannot take the task now: fermion gives it to another node without counting an attempt."""

ENV_MATRIX = "GLUONIFY_FERMION_CLIENT_MATRIX"
"""Variable of the gluonify-matrix bundle version announced in :class:`Hello` (Java ``gluonify.fermion.client.matrix``)."""

DEFAULT_ZONE = "Europe/Paris"
"""Zone of a :class:`Window` that names none."""

_DAYS = ("MON", "TUE", "WED", "THU", "FRI", "SAT", "SUN")
_JSON = "json"
_CORRELATION_ID = "correlationId"
_TASK_KEY = "task:"
_STEP_KEY = "step:"


class FermionProtocolError(ValueError):
    """A frame that is not a valid fermion message (unknown type, malformed field)."""


def _camel(name: str) -> str:
    head, *rest = name.rstrip("_").split("_")
    return head + "".join(part.capitalize() for part in rest)


def _key(f: Any) -> str:
    return str(f.metadata.get(_JSON) or _camel(f.name))


def _plain(value: Any) -> Any:
    if isinstance(value, _Record):
        return value.to_dict()
    if isinstance(value, list | tuple):
        return [_plain(v) for v in value]
    if isinstance(value, Mapping):
        return {k: _plain(v) for k, v in value.items()}
    return value


def _sorted(values: Mapping[str, int] | None) -> dict[str, int] | None:
    return None if not values else dict(sorted(values.items()))


class _Record:
    """Common JSON form: fields in declaration order, ``None`` left out (Jackson ``NON_NULL``) unless :attr:`_keep_null`."""

    _keep_null: ClassVar[bool] = False

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for f in fields(self):  # type: ignore[arg-type]
            value = getattr(self, f.name)
            if value is None and not self._keep_null:
                continue
            out[_key(f)] = _plain(value)
        return out

    @classmethod
    def _kwargs(cls, data: Mapping[str, Any]) -> dict[str, Any]:
        """The known fields of ``data`` (unknown ones ignored, as ``@JsonIgnoreProperties(ignoreUnknown = true)``)."""
        return {f.name: data[_key(f)] for f in fields(cls) if _key(f) in data}  # type: ignore[arg-type]


# ----- descriptors -----


@dataclass(frozen=True, slots=True)
class Translation(_Record):
    """A localized text: ``language`` is ``EN``, ``FR``, ``ES``, ``IT`` or ``DE`` (Java writes both fields, even null)."""

    _keep_null: ClassVar[bool] = True
    language: str | None
    text: str | None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Translation:
        return cls(data.get("language"), data.get("text"))


def translations(en: str, fr: str, es: str, it: str, de: str) -> list[Translation]:
    """The five translations of a text, in the order en, fr, es, it, de (as ``SkillHandler.translations`` in Java)."""
    return [Translation(lang, text) for lang, text in zip(("EN", "FR", "ES", "IT", "DE"), (en, fr, es, it, de), strict=True)]


@dataclass(frozen=True, slots=True)
class SkillParam(_Record):
    """An input or output of a skill."""

    name: str
    type: str
    required: bool = True
    store: bool = True
    doc_url: str | None = None
    enum_values: list[str] | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> SkillParam:
        kw = cls._kwargs(data)
        kw.setdefault("name", None)
        kw.setdefault("type", None)
        kw.setdefault("required", False)
        kw.setdefault("store", False)
        return cls(**kw)


def _translations(data: Any) -> list[Translation] | None:
    return None if data is None else [Translation.from_dict(t) for t in data]


def _params(data: Any) -> list[SkillParam] | None:
    return None if data is None else [SkillParam.from_dict(p) for p in data]


@dataclass(frozen=True, slots=True)
class SkillDescriptor(_Record):
    """What a node can do. ``requires``: slots of the node's capacity one task holds (empty is ``None``, sorted by name)."""

    id: str
    translations: list[Translation] | None = None
    inputs: list[SkillParam] | None = None
    outputs: list[SkillParam] | None = None
    expected_duration: str | None = None
    requires: dict[str, int] | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "requires", _sorted(self.requires))

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> SkillDescriptor:
        kw = cls._kwargs(data)
        kw.setdefault("id", None)
        kw["translations"] = _translations(kw.get("translations"))
        kw["inputs"] = _params(kw.get("inputs"))
        kw["outputs"] = _params(kw.get("outputs"))
        return cls(**kw)


@dataclass(frozen=True, slots=True)
class WorkflowDescriptor(_Record):
    """A workflow a node submits."""

    id: str
    translations: list[Translation] | None = None
    inputs: list[SkillParam] | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> WorkflowDescriptor:
        return cls(data.get("id"), _translations(data.get("translations")), _params(data.get("inputs")))  # type: ignore[arg-type]


def _time(value: str) -> time:
    try:
        parsed = time.fromisoformat(value)
    except (TypeError, ValueError) as e:
        raise ValueError(f"window time '{value}' is not HH:mm") from e
    if len(value) != 5:
        raise ValueError(f"window time '{value}' is not HH:mm")
    return parsed


def _day(value: str) -> str:
    code = (value or "").strip().upper()
    if code not in _DAYS:
        raise ValueError(f"window day '{value}' is not one of MON, TUE, WED, THU, FRI, SAT, SUN")
    return code


@dataclass(frozen=True, slots=True)
class Window(_Record):
    """A daily window in local time of ``zone``: ``from_`` included to ``to`` excluded, crossing midnight when ``to`` is not after
    ``from_``, the whole day when they are equal; ``days`` are the days on which it starts (empty: every day)."""

    from_: str = field(metadata={_JSON: "from"})
    to: str
    days: list[str] = field(default_factory=list)
    zone: str = DEFAULT_ZONE

    def __post_init__(self) -> None:
        _time(self.from_)
        _time(self.to)
        object.__setattr__(self, "days", [_day(d) for d in self.days or []])
        zone = self.zone if self.zone and self.zone.strip() else DEFAULT_ZONE
        try:
            ZoneInfo(zone)
        except (ZoneInfoNotFoundError, ValueError) as e:
            raise ValueError(f"window zone '{zone}' is unknown") from e
        object.__setattr__(self, "zone", zone)

    @classmethod
    def parse(cls, text: str | None, zone: str | None = None) -> Window:
        """The text form ``[MON,TUE ]HH:mm-HH:mm``."""
        spec = (text or "").strip()
        days, _, rng = spec.rpartition(" ") if " " in spec else ("", "", spec)
        start, dash, end = rng.strip().partition("-")
        if not dash:
            raise ValueError(f"window '{spec}' is not [DAYS ]HH:mm-HH:mm")
        return cls(start, end, days.split(",") if days else [], zone or DEFAULT_ZONE)

    def contains(self, instant: datetime) -> bool:
        """Whether the window covers ``instant`` (an aware datetime)."""
        local = instant.astimezone(ZoneInfo(self.zone))
        now, start, end = local.time(), _time(self.from_), _time(self.to)
        today = _DAYS[local.weekday()]
        yesterday = _DAYS[(local.weekday() - 1) % 7]
        if start < end:
            return self._starts(today) and start <= now < end
        return (self._starts(today) and now >= start) or (self._starts(yesterday) and now < end)

    def _starts(self, day: str) -> bool:
        return not self.days or day in self.days

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"from": self.from_, "to": self.to}
        if self.days:
            out["days"] = list(self.days)
        out["zone"] = self.zone
        return out

    def __str__(self) -> str:
        return (",".join(self.days) + " " if self.days else "") + f"{self.from_}-{self.to}"

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Window:
        return cls(data.get("from"), data.get("to"), list(data.get("days") or []), data.get("zone") or DEFAULT_ZONE)  # type: ignore[arg-type]


@dataclass(frozen=True, slots=True)
class NodeCapacity(_Record):
    """Concurrent tasks per resource name (sorted) and the windows during which the node takes no new task."""

    slots: dict[str, int] = field(default_factory=dict)
    closed: list[Window] = field(default_factory=list)

    def __post_init__(self) -> None:
        object.__setattr__(self, "slots", _sorted(self.slots) or {})
        object.__setattr__(self, "closed", list(self.closed or []))

    @property
    def empty(self) -> bool:
        """Neither slots nor windows: fermion ignores the capacity."""
        return not self.slots and not self.closed

    def closed_at(self, instant: datetime) -> bool:
        """Whether one of the windows covers ``instant``."""
        return any(w.contains(instant) for w in self.closed)

    @classmethod
    def of(cls, slots: Mapping[str, int], windows: Sequence[str] = (), zone: str | None = None) -> NodeCapacity:
        """The configuration form: slot counts (zero or more) and window texts."""
        negative = sorted(name for name, count in slots.items() if count is None or count < 0)
        if negative:
            raise ValueError(f"capacity slots {negative} must be zero or more")
        return cls(dict(slots), [Window.parse(w, zone) for w in windows])

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> NodeCapacity:
        return cls(dict(data.get("slots") or {}), [Window.from_dict(w) for w in data.get("closed") or []])


# ----- messages -----


@dataclass(frozen=True, slots=True)
class Auth(_Record):
    """First frame of the node: Charm token (audience ``gluonify-fermion``) and protocol version."""

    T: ClassVar[str] = "auth"
    token: str = field(repr=False)
    protocol: int = PROTOCOL


@dataclass(frozen=True, slots=True)
class Hello(_Record):
    """Announcement of the node: skills, workflows used, OpenAPI address, optional capacity (empty is ``None``).

    ``matrix``: the version of the gluonify-matrix bundle (default BPMN2/DMN models) the node was built against; fermion loads
    that verified bundle when it is above its own. Optional, stripped, blank read as absent, left out of the JSON when absent;
    a node without it and a fermion that does not know it both keep working.
    """

    T: ClassVar[str] = "hello"
    app_id: str
    node_id: str
    skills: list[SkillDescriptor] = field(default_factory=list)
    used_workflows: list[WorkflowDescriptor] = field(default_factory=list)
    open_api_url: str | None = None
    capacity: NodeCapacity | None = None
    matrix: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "skills", list(self.skills or []))
        object.__setattr__(self, "used_workflows", list(self.used_workflows or []))
        if self.capacity is not None and self.capacity.empty:
            object.__setattr__(self, "capacity", None)
        object.__setattr__(self, "matrix", _version(self.matrix))

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Hello:
        kw = cls._kwargs(data)
        kw.setdefault("app_id", None)
        kw.setdefault("node_id", None)
        kw["skills"] = [SkillDescriptor.from_dict(s) for s in kw.get("skills") or []]
        kw["used_workflows"] = [WorkflowDescriptor.from_dict(w) for w in kw.get("used_workflows") or []]
        if kw.get("capacity") is not None:
            kw["capacity"] = NodeCapacity.from_dict(kw["capacity"])
        return cls(**kw)


def _version(value: Any) -> str | None:
    """A matrix version: stripped, ``None`` when absent or blank; a non-string value is a malformed frame."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise TypeError(f"matrix must be a string, not {type(value).__name__}")
    return value.strip() or None


def _payload(self: Any) -> None:
    object.__setattr__(self, "payload", dict(self.payload) if self.payload is not None else {})


@dataclass(frozen=True, slots=True)
class Start(_Record):
    """Submits a workflow (node -> fermion)."""

    T: ClassVar[str] = "start"
    workflow: str
    correlation_id: str
    global_transaction_id: str | None = None
    payload: dict[str, Any] = field(default_factory=dict)
    organization: str | None = None

    def __post_init__(self) -> None:
        _payload(self)


@dataclass(frozen=True, slots=True)
class Command(_Record):
    """Order to run a task (fermion -> node): ``action`` is the skill, ``step_id`` the BPMN node.

    ``task_id`` is an opaque id of one entry of the engine into a step: it is the same on every resend of that entry, which
    follows no result (result deadline, reconnection, redispatch), and new when the engine enters the step again: an automatic
    retry after a failed result (since gluonify-fermion round 83; an older fermion kept the failed entry's id), a loop iteration,
    fork branch or ``resumeFailed``. ``None`` from a fermion that does not send it. The pair ``(correlation_id, step_id)`` is
    **not** an idempotency key: a loop repeats it."""

    T: ClassVar[str] = "command"
    correlation_id: str
    global_transaction_id: str | None
    action: str
    payload: dict[str, Any] = field(default_factory=dict)
    step_id: str | None = None
    task_id: str | None = None

    def __post_init__(self) -> None:
        _payload(self)


@dataclass(frozen=True, slots=True)
class Result(_Record):
    """End of a task: success with a payload, or failure with a message and a machine-readable kind.

    ``task_id`` repeats :attr:`Command.task_id` (since round 79): fermion drops a result whose ``task_id`` names another entry
    into the step than the one it waits for; ``None`` from a node that does not echo it (matched by instance and step as before).
    """

    T: ClassVar[str] = "result"
    correlation_id: str
    global_transaction_id: str | None
    action: str
    success: bool
    error: str | None = None
    error_kind: str | None = None
    payload: dict[str, Any] = field(default_factory=dict)
    step_id: str | None = None
    task_id: str | None = None

    def __post_init__(self) -> None:
        _payload(self)

    @classmethod
    def ok(cls, command: Command, payload: Mapping[str, Any] | None = None) -> Result:
        """Success in response to ``command``: repeats its transaction, action, step and ``task_id``."""
        return cls(
            command.correlation_id,
            command.global_transaction_id,
            command.action,
            True,
            None,
            None,
            dict(payload or {}),
            command.step_id,
            command.task_id,
        )

    @classmethod
    def failure(cls, command: Command, error: str | None, error_kind: str | None = None) -> Result:
        """Failure in response to ``command``: repeats its transaction, action, step and ``task_id``."""
        return cls(
            command.correlation_id,
            command.global_transaction_id,
            command.action,
            False,
            error,
            error_kind,
            {},
            command.step_id,
            command.task_id,
        )

    @classmethod
    def interrupted(cls, cancel: Cancel) -> Result:
        """Acknowledgement of ``cancel`` for a task that does not run (or no longer runs) on the node: a failure of kind
        :data:`INTERRUPTED` whose error is the cancel's reason, repeating its instance, action, step and ``task_id``."""
        return cls(
            cancel.correlation_id, None, cancel.action, False, cancel.reason, INTERRUPTED, {}, cancel.step_id, cancel.task_id
        )


@dataclass(frozen=True, slots=True)
class Progress(_Record):
    """Heartbeat of a running task, with an optional structured event ``data`` (empty is ``None``).

    ``task_id`` repeats :attr:`Command.task_id` (since round 79): fermion ignores the heartbeat of an entry it no longer waits
    for.
    """

    T: ClassVar[str] = "progress"
    correlation_id: str
    global_transaction_id: str | None
    action: str
    step_id: str | None = None
    message: str | None = None
    data: dict[str, Any] | None = None
    task_id: str | None = None

    def __post_init__(self) -> None:
        if not self.data:
            object.__setattr__(self, "data", None)

    @classmethod
    def of(cls, command: Command, message: str | None = None, data: Mapping[str, Any] | None = None) -> Progress:
        """Progress of ``command``: repeats its transaction, action, step and ``task_id``."""
        return cls(
            command.correlation_id,
            command.global_transaction_id,
            command.action,
            command.step_id,
            message,
            dict(data) if data else None,
            command.task_id,
        )


@dataclass(frozen=True, slots=True)
class Done(_Record):
    """Successful end of a workflow this node submitted (fermion -> node): its final variables."""

    T: ClassVar[str] = "done"
    correlation_id: str
    global_transaction_id: str | None
    workflow: str
    payload: dict[str, Any] = field(default_factory=dict)
    execution_id: str | None = None
    """Minted by fermion at each start or resume of the execution; ``None`` from an older fermion."""

    def __post_init__(self) -> None:
        _payload(self)


@dataclass(frozen=True, slots=True)
class Cancel(_Record):
    """Order to stop the running task (fermion -> node); ``resumable`` asks the node to keep its checkpoint.

    ``task_id`` (since round 79) names the entry into the step to stop: the node stops that entry only, never another entry of
    the same step, and its acknowledgement repeats it; ``None`` from a fermion that does not send it (found by instance and step).
    """

    T: ClassVar[str] = "cancel"
    correlation_id: str
    step_id: str | None
    action: str
    reason: str | None = None
    resumable: bool = False
    task_id: str | None = None


@dataclass(frozen=True, slots=True)
class Error(_Record):
    """Refusal: connection (no ``correlation_id``) or workflow (missing, inactive, abandoned)."""

    T: ClassVar[str] = "error"
    correlation_id: str | None = None
    message: str | None = None
    execution_id: str | None = None
    """Minted by fermion at each start or resume of the execution; ``None`` from an older fermion."""


FermionMsg = Auth | Hello | Start | Command | Result | Progress | Done | Cancel | Error
_TYPES: dict[str, type[Any]] = {c.T: c for c in (Auth, Hello, Start, Command, Result, Progress, Done, Cancel, Error)}


def to_json(msg: FermionMsg) -> str:
    """The frame as Jackson writes it: ``t`` first, compact, UTF-8 characters kept."""
    return json.dumps({"t": msg.T, **msg.to_dict()}, separators=(",", ":"), ensure_ascii=False)


def _writable(msg: FermionMsg) -> None:
    """Raises when ``msg`` cannot be written; the error does not repeat its content."""
    try:
        to_json(msg).encode()
    except UnicodeEncodeError as e:
        raise ValueError(f"the {msg.T} frame holds half of a surrogate pair at character {e.start}: not a UTF-8 text") from None


def from_json(text: str | bytes) -> FermionMsg:
    """Reads a frame; unknown fields are ignored, an unknown type raises :class:`FermionProtocolError`."""
    try:
        data = json.loads(text)
    except ValueError as e:
        raise FermionProtocolError(f"frame is not JSON: {e}") from e
    if not isinstance(data, dict):
        raise FermionProtocolError("frame is not a JSON object")
    cls = _TYPES.get(str(data.get("t")))
    if cls is None:
        raise FermionProtocolError(f"unknown frame type {data.get('t')!r}")
    try:
        if cls is Hello:
            return Hello.from_dict(data)
        kw = cls._kwargs(data)
        for f in fields(cls):
            # An absent field reads as Jackson does: false for a boolean, null otherwise.
            kw.setdefault(f.name, f.default if f.default is not MISSING else _absent(f.type))
        return cls(**kw)  # type: ignore[no-any-return]
    except (TypeError, ValueError, AttributeError) as e:
        raise FermionProtocolError(f"malformed {cls.T} frame: {e}") from e


# ----- node -----


class SkillFailure(Exception):
    """A failure with a machine-readable kind (``INTERRUPTED``, ``BUSY``, ``STORAGE_UNAVAILABLE``…)."""

    def __init__(self, error_kind: str, message: str) -> None:
        super().__init__(message)
        self.error_kind = error_kind


class _Sender(Protocol):
    async def send(self, message: str) -> None: ...


@dataclass
class TaskContext:
    """What a handler receives: the command, a way to report progress, and the cancellation when fermion sends one."""

    command: Command
    _send: Callable[[FermionMsg], Awaitable[object]] = field(repr=False)
    cancelled: asyncio.Event = field(default_factory=asyncio.Event, repr=False)
    cancel: Cancel | None = None

    @property
    def payload(self) -> dict[str, Any]:
        return self.command.payload

    @property
    def task_id(self) -> str | None:
        """Id of this entry into the step (kept by a resend, new for a loop or a retry); ``None`` from an older fermion."""
        return self.command.task_id

    async def progress(self, data: Mapping[str, Any]) -> None:
        """Sends a structured progress event (phase, tool call, cost so far; never a secret). An empty event is not sent."""
        if data:
            await self._send(Progress.of(self.command, None, data))

    def ok(self, payload: Mapping[str, Any] | None = None) -> Result:
        """A success of this task (for code that writes its own frames): repeats its instance, transaction, action, step and
        ``task_id``."""
        return Result.ok(self.command, payload)

    def failure(self, error: str | None, error_kind: str | None = None) -> Result:
        """A failure of this task (for code that writes its own frames), with the same ids as :meth:`ok`."""
        return Result.failure(self.command, error, error_kind)


class SkillHandler(ABC):
    """A skill the node runs. Subclass it, set :attr:`action` and implement :meth:`handle`."""

    action: ClassVar[str]
    inputs: ClassVar[Sequence[SkillParam]] = ()
    outputs: ClassVar[Sequence[SkillParam]] = ()
    descriptions: ClassVar[Sequence[Translation]] = ()
    expected_duration: ClassVar[timedelta | None] = None
    requires: ClassVar[Mapping[str, int]] = {}

    @abstractmethod
    async def handle(self, context: TaskContext) -> Mapping[str, Any] | None:
        """Runs the task; raise :class:`SkillFailure` for a failure with a kind."""

    # A no-op default, as in Java: a handler overrides it when it can stop its work.
    async def on_cancel(self, context: TaskContext, cancel: Cancel) -> None:  # noqa: B027
        """Called when fermion cancels the running task; ``context.cancelled`` is already set. The default does nothing."""

    def descriptor(self) -> SkillDescriptor:
        """The ``hello`` form of the skill."""
        duration = None if self.expected_duration is None else _iso(self.expected_duration)
        return SkillDescriptor(
            self.action, list(self.descriptions), list(self.inputs), list(self.outputs), duration, dict(self.requires)
        )


def _iso(delta: timedelta) -> str:
    """ISO-8601 duration as Java's ``Duration.toString`` (``PT2H``, ``PT90S``)."""
    total = int(delta.total_seconds())
    hours, rest = divmod(total, 3600)
    minutes, seconds = divmod(rest, 60)
    out = "PT" + (f"{hours}H" if hours else "") + (f"{minutes}M" if minutes else "") + (f"{seconds}S" if seconds else "")
    return out if out != "PT" else "PT0S"


class FermionQueueFullError(RuntimeError):
    """The outage lasts and the queue of ``start`` frames is full."""


def _absent(kind: object) -> bool | None:
    """The value of an absent field, as Jackson reads it: false for a boolean, null otherwise."""
    return False if kind == "bool" else None


_SECURE = {"https": "wss", "wss": "wss"}
_PLAIN = {"http": "ws", "ws": "ws"}


def _internal(host: str) -> bool:
    """Loopback, private or link-local address (the platform's internal network), or ``localhost``."""
    if host == "localhost" or host.endswith(".localhost"):
        return True
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return False
    return address.is_loopback or address.is_private or address.is_link_local


def ws_url(base: str, app_id: str, node_id: str) -> str:
    """The node URL: ``http(s)``/``ws(s)`` base without a path, then ``/ws/fermion/<app>-<node>``.

    The token of the first frame must never travel in clear outside the platform's network: ``https``/``wss`` are always
    accepted, ``http``/``ws`` only toward a loopback, private or link-local address (the internal service URLs the
    platform injects, a laboratory, the tests); any other plaintext URL raises :class:`ValueError`.
    """
    parts = urlsplit(base.rstrip("/"))
    scheme = parts.scheme.lower()
    host = parts.hostname or ""
    if scheme in _SECURE:
        ws = _SECURE[scheme]
    elif scheme in _PLAIN:
        if not _internal(host):
            raise ValueError(
                f"fermion URL '{base}': plaintext is accepted only toward a loopback or private address, use https://"
            )
        ws = _PLAIN[scheme]
    else:
        raise ValueError(f"fermion URL '{base}' is not http(s):// nor ws(s)://")
    return f"{ws}://{parts.netloc}{parts.path}/ws/fermion/{app_id}-{node_id}"


Connector = Callable[[str], Any]
"""Opens a WebSocket: returns an async context manager yielding an object with ``send``, ``close`` and async iteration.

``send`` receives each message whole, as text: the connection cuts a long one into frames of at most 65,536 bytes, fermion's limit
(the default connector does)."""


_MATRIX_PARTS = 3
_MATRIX_MAX_DIGITS = 4


def _matrix_release(text: str) -> str | None:
    """The canonical form of a release version, ``None`` for any other text.

    A release version is three dotted numbers of one to four ASCII digits, surrounding blanks ignored; the canonical form drops
    leading zeros (``01.2.3`` is ``1.2.3``, the form gluonify-fermion records). Kept in step with gluonify-fermion's
    ``io.gluonify.fermion.defaults.BundleVersion`` (the bundle manifest's release form) and with gluonify-plasma's
    ``io.gluonify.plasma.fermion.client.MatrixVersion``: a change to one is made to the three.
    """
    parts = text.strip().split(".")
    if len(parts) != _MATRIX_PARTS or not all(_matrix_number(part) for part in parts):
        return None
    return ".".join(str(int(part)) for part in parts)


def _matrix_number(part: str) -> bool:
    return 0 < len(part) <= _MATRIX_MAX_DIGITS and all("0" <= c <= "9" for c in part)


def _matrix_placeholder(text: str) -> bool:
    """A template placeholder left unfiltered: ``@gluonify.matrix.version@`` (Maven) or ``${gluonify.matrix.version}``."""
    maven = len(text) > 1 and text.startswith("@") and text.endswith("@")
    return maven or (text.startswith("${") and text.endswith("}"))


def _announced_matrix(argument: str | None) -> str | None:
    """The gluonify-matrix version :class:`FermionNode` announces, read once at construction, with one line that says why.

    :attr:`FermionClientConfig.matrix`, else :data:`ENV_MATRIX` when it is absent or blank. Only a release version is announced,
    in its canonical form (:func:`_matrix_release`); nothing configured logs at DEBUG, an unfiltered placeholder (expected in
    dev mode) at INFO, any other value (a pre-release suffix, a range, two numbers) at WARNING, and none of them is announced.
    The :class:`Hello` record itself keeps any text it is given: the contract does not change.
    """
    configured = _version(argument) or _version(os.environ.get(ENV_MATRIX))
    if configured is None:
        log.debug("fermion-node=matrix none configured, nothing announced")
        return None
    release = _matrix_release(configured)
    if release is not None:
        log.info("fermion-node=matrix version=%s announced (configured %s)", release, configured)
    elif _matrix_placeholder(configured):
        log.info(
            "fermion-node=matrix value=%s is an unfiltered placeholder (expected in dev mode), nothing announced", configured
        )
    else:
        log.warning(
            "fermion-node=matrix value=%s is not a release version x.y.z (one to four digits each), nothing announced", configured
        )
    return release


_MAX_MESSAGE_BYTES = 80 * 1024 * 1024
"""Longest message accepted from fermion, in one frame or several (fermion's own limit is 50 MB)."""


def _websockets_connect(url: str) -> Any:
    try:
        from websockets.asyncio.client import connect

        from gluonify._frames import FramedConnection
    except ImportError as e:  # pragma: no cover - depends on the installed extra
        raise ImportError('FermionNode needs the extra: pip install "gluonify[fermion]"') from e
    if url.startswith("wss://"):
        return connect(
            url, max_size=_MAX_MESSAGE_BYTES, ping_interval=20, ssl=client_context(), create_connection=FramedConnection
        )
    return connect(url, max_size=_MAX_MESSAGE_BYTES, ping_interval=20, create_connection=FramedConnection)


DEFAULT_RESULT_QUEUE_BYTES = 16 * 1024 * 1024
"""Default bound on the total UTF-8 size of the results waiting for a connection (Java
``gluonify.fermion.client.result-queue-bytes``, ``16M``)."""

_REMEMBERED_COUNT = 100
"""Bound on the number of successful results remembered after they were sent (Java ``ResultOutbox.REMEMBERED_COUNT``)."""

_REMEMBERED_BYTES = 4 << 20
"""Bound on the total UTF-8 size of the successful results remembered after they were sent, 4 MiB (Java
``ResultOutbox.REMEMBERED_BYTES``)."""

_PROGRESS_TIMEOUT = 5.0
"""Upper bound, in seconds, of the send of a heartbeat or an event (the smaller of this and ``send_timeout``)."""

_CLOSE_TIMEOUT = 5.0
"""Bound, in seconds, on the close of the connection by :meth:`FermionNode.stop`, the wait for a long message included."""

_FINISH_SHARE = 0.8
"""Share of :data:`_CLOSE_TIMEOUT` left to a long message being sent, before the close cuts it."""


async def _finish(ws: Any) -> None:
    """Waits until ``ws`` is not sending a long message (at once for the connection of a connector that does not tell)."""
    finish = getattr(ws, "finish", None)
    if finish is not None:
        await finish()


async def _close(ws: Any) -> None:
    """Closes ``ws`` within :data:`_CLOSE_TIMEOUT`, after the long message being sent if it leaves in time."""
    async with asyncio.timeout(_CLOSE_TIMEOUT):
        try:
            async with asyncio.timeout(_CLOSE_TIMEOUT * _FINISH_SHARE):
                await _finish(ws)
        except TimeoutError:
            log.warning("fermion-node=close a long message is cut, the peer does not read it")
        await ws.close()


@dataclass(frozen=True, slots=True)
class FermionClientConfig:
    """Settings of a :class:`FermionNode` beyond its published arguments, after Java's ``FermionClientConfig`` (properties
    ``gluonify.fermion.client.*``, named here as this SDK names its arguments).

    ``result_queue_size`` (``result-queue-size``, 100; ``0``: none kept) and ``result_queue_bytes`` (``result-queue-bytes``, 16
    MiB of UTF-8 frames) bound the task results kept while disconnected, the oldest dropped first. ``send_timeout``
    (``send-timeout``, 30 s) bounds every send, a heartbeat or an event waiting at most the smaller of it and 5 s: a send cut by
    the bound fails as on a closed connection. No half message is left: a short one is one frame, written whole before ``send``
    waits for the write buffer to drain, and the remaining frames of a long one still go out (fermion drops a duplicate result).
    ``matrix`` (``matrix``): the
    gluonify-matrix bundle version announced in :class:`Hello`, else :data:`ENV_MATRIX` when absent or blank."""

    result_queue_size: int = 100
    result_queue_bytes: int = DEFAULT_RESULT_QUEUE_BYTES
    send_timeout: float = 30.0
    matrix: str | None = None


@dataclass(frozen=True, slots=True)
class _Queued:
    """A result: the ids that identify its task, whether it succeeded, the frame to send and its UTF-8 size."""

    task_id: str | None
    correlation_id: str
    step_id: str | None
    success: bool
    frame: str
    size: int

    @classmethod
    def of(cls, result: Result) -> _Queued:
        frame = to_json(result)
        return cls(result.task_id, result.correlation_id, result.step_id, result.success, frame, len(frame.encode()))

    def cancelled_by(self, cancel: Cancel) -> bool:
        """Whether ``cancel`` names this result's task, as a running task is found: by entry when both carry a ``task_id``, else
        by instance and step (by instance when the cancel names no step)."""
        if cancel.task_id is not None and cancel.task_id == self.task_id:
            return True
        if cancel.task_id is not None and self.task_id is not None:
            return False
        return (
            cancel.correlation_id is not None
            and cancel.correlation_id == self.correlation_id
            and (cancel.step_id is None or cancel.step_id == self.step_id)
        )


class _ResultQueue:
    """Results, oldest first, bounded in count and in bytes (UTF-8 size of the frames): past a bound the oldest is evicted and
    handed to ``evicted``; an entry larger than the byte bound on its own is evicted at once. The twin of Java's ``ResultQueue``.
    """

    def __init__(self, evicted: Callable[[_Queued], None]) -> None:
        self._entries: deque[_Queued] = deque()
        self._evicted = evicted
        self.bytes = 0
        self.dropped = 0
        """Number of entries evicted by a bound since the node was built."""

    def __len__(self) -> int:
        return len(self._entries)

    def add(self, entry: _Queued, max_count: int, max_bytes: int) -> None:
        """Adds ``entry``, then evicts the oldest entries until both bounds hold."""
        if entry.size > max_bytes:
            self._evict(entry)
            return
        self._entries.append(entry)
        self.bytes += entry.size
        while len(self._entries) > max_count or self.bytes > max_bytes:
            oldest = self._entries.popleft()
            self.bytes -= oldest.size
            self._evict(oldest)

    def _evict(self, entry: _Queued) -> None:
        self.dropped += 1
        self._evicted(entry)

    def peek(self) -> _Queued | None:
        return self._entries[0] if self._entries else None

    def remove(self, entry: _Queued) -> bool:
        """Removes ``entry`` once sent; false when a cancel removed it meanwhile."""
        try:
            self._entries.remove(entry)
        except ValueError:
            return False
        self.bytes -= entry.size
        return True

    def cancel(self, cancel: Cancel) -> list[_Queued]:
        """Removes and returns the entries of the task ``cancel`` names."""
        removed = [e for e in self._entries if e.cancelled_by(cancel)]
        for e in removed:
            self._entries.remove(e)
            self.bytes -= e.size
        return removed


def _forget(index: dict[str, str], entry: _Queued) -> None:
    if entry.task_id is not None and index.get(entry.task_id) == entry.frame:
        del index[entry.task_id]


def _index(index: dict[str, str], entry: _Queued) -> None:
    if entry.task_id is not None and entry.success:
        index[entry.task_id] = entry.frame


class _ResultOutbox:
    """Where the task results go out: on the connection held now, after any result still waiting; without a connection (or when
    the send fails) into a queue bounded by ``max_count`` and ``max_bytes``, replayed after the next ``hello``. The successful
    results sent are remembered (:data:`_REMEMBERED_COUNT` results, :data:`_REMEMBERED_BYTES` bytes, oldest forgotten first), so
    that a command fermion sends again for an entry whose success it has not received is answered with that result instead of
    running the task again. A failed result is never used as an answer: a retry must run (since gluonify-fermion round 83 it
    carries a new ``task_id``; an older fermion retried a failure under the same one). The twin of Java's ``ResultOutbox``: sends
    and replays hold the outbox's lock; lookups and cancels, which do not wait, do not need it."""

    def __init__(
        self, current: Callable[[], Any], closing: Callable[[], bool], max_count: int, max_bytes: int, send_timeout: float
    ) -> None:
        self._current = current
        self._closing = closing
        self._max_count = max_count
        self._max_bytes = max_bytes
        self._timeout = send_timeout
        self._lock = asyncio.Lock()
        self._waiting_successes: dict[str, str] = {}
        self._sent_successes: dict[str, str] = {}
        self._waiting = _ResultQueue(self._on_dropped)
        self._sent = _ResultQueue(lambda e: _forget(self._sent_successes, e))

    @property
    def waiting(self) -> int:
        return len(self._waiting)

    @property
    def dropped(self) -> int:
        return self._waiting.dropped

    def _on_dropped(self, entry: _Queued) -> None:
        _forget(self._waiting_successes, entry)
        log.warning(
            "fermion-node=result-dropped correlationId=%s step=%s taskId=%s dropped=%d:"
            " fermion sends the task again, which runs again",
            entry.correlation_id,
            entry.step_id,
            entry.task_id,
            self._waiting.dropped,
        )

    async def send(self, result: Result) -> None:
        """Sends ``result`` on the connection held now, after the results still waiting; when that is not possible it waits for
        the next connection, or is dropped with a warning once the node stops."""
        entry = _Queued.of(result)
        async with self._lock:
            ws = self._current()
            if ws is not None:
                try:
                    await self._replay(ws)
                    async with asyncio.timeout(self._timeout):
                        await ws.send(entry.frame)
                    self._remember(entry)
                    return
                except Exception as e:
                    log.warning(
                        "fermion-node=result correlationId=%s taskId=%s error=%s", result.correlation_id, result.task_id, e
                    )
            if self._closing():
                log.warning(
                    "fermion-node=shutdown correlationId=%s taskId=%s result not delivered", result.correlation_id, result.task_id
                )
                return
            _index(self._waiting_successes, entry)
            self._waiting.add(entry, self._max_count, self._max_bytes)
            log.info(
                "fermion-node=result-queued correlationId=%s taskId=%s queued=%d",
                result.correlation_id,
                result.task_id,
                self.waiting,
            )

    def _remember(self, entry: _Queued) -> None:
        if entry.success and entry.task_id is not None:
            _index(self._sent_successes, entry)
            self._sent.add(entry, _REMEMBERED_COUNT, _REMEMBERED_BYTES)

    async def replay(self, ws: Any) -> None:
        """Sends the results waiting, oldest first, each leaving the queue once sent; a failure raises, the rest still waits."""
        async with self._lock:
            await self._replay(ws)

    async def _replay(self, ws: Any) -> None:
        count = self.waiting
        while (head := self._waiting.peek()) is not None:
            async with asyncio.timeout(self._timeout):
                await ws.send(head.frame)
            if self._waiting.remove(head):
                _forget(self._waiting_successes, head)
                self._remember(head)
        if count:
            log.info("fermion-node=results-replayed count=%d", count)

    def success_of(self, task_id: str | None) -> str | None:
        """The successful result of an entry known here, waiting or sent: the answer to a command fermion sends again for it."""
        if task_id is None:
            return None
        return self._waiting_successes.get(task_id) or self._sent_successes.get(task_id)

    async def answer(self, task_id: str) -> None:
        """Answers a command sent again for an entry whose success is known here: the waiting results go out (that one among
        them), or the remembered result is sent again. A failure is only logged: fermion sends the command again."""
        async with self._lock:
            ws = self._current()
            if ws is None:
                return
            try:
                if task_id in self._waiting_successes:
                    await self._replay(ws)
                    return
                frame = self._sent_successes.get(task_id)
                if frame is not None:
                    async with asyncio.timeout(self._timeout):
                        await ws.send(frame)
            except Exception as e:
                log.debug("fermion-node=result taskId=%s answer not sent error=%s", task_id, e)

    def cancel(self, cancel: Cancel) -> int:
        """Drops the results, waiting or remembered, of the task ``cancel`` names; returns the number of waiting ones dropped."""
        for e in self._sent.cancel(cancel):
            _forget(self._sent_successes, e)
        removed = self._waiting.cancel(cancel)
        for e in removed:
            _forget(self._waiting_successes, e)
        return len(removed)


@dataclass(frozen=True, slots=True, eq=False)
class _Running:
    """A task running here: its handler and its context. Compared by identity (``eq=False``): two deliveries of one step without
    ``task_id`` hold equal fields, and only its own registration may be removed at its end."""

    handler: SkillHandler
    context: TaskContext


class FermionNode:
    """A Python process as a fermion node. Call :meth:`run` in a task; :meth:`stop` ends it.

    ``queue_size`` (100): ``start`` frames kept during an outage. ``config`` (:class:`FermionClientConfig`): the result queue's
    bounds, the send timeout and the gluonify-matrix bundle version announced in :class:`Hello` (when absent or blank, the
    environment variable ``GLUONIFY_FERMION_CLIENT_MATRIX``, :data:`ENV_MATRIX`, read at construction; neither: nothing
    announced). Only a release version ``x.y.z`` is announced, in its canonical form; an unfiltered placeholder or another value
    is announced as nothing, with one log line that says why."""

    def __init__(
        self,
        url: str,
        app_id: str,
        node_id: str,
        token: Callable[[], str | None],
        handlers: Sequence[SkillHandler] = (),
        *,
        used_workflows: Sequence[WorkflowDescriptor] = (),
        capacity: NodeCapacity | None = None,
        open_api_url: str | None = None,
        reconnect_interval: float = 10.0,
        heartbeat_interval: float = 60.0,
        queue_size: int = 100,
        connector: Connector = _websockets_connect,
        config: FermionClientConfig | None = None,
    ) -> None:
        settings = config or FermionClientConfig()
        self.url = ws_url(url, app_id, node_id)
        self.app_id = app_id
        self.node_id = node_id
        self._token = token
        self._handlers = {h.action: h for h in handlers}
        self._used = list(used_workflows)
        self._capacity = capacity
        self._matrix = _announced_matrix(settings.matrix)
        self._open_api_url = open_api_url
        self._reconnect = reconnect_interval
        self._heartbeat = heartbeat_interval
        self._queue_size = queue_size
        self._send_timeout = settings.send_timeout
        self._progress_timeout = min(settings.send_timeout, _PROGRESS_TIMEOUT)
        self._connect = connector
        self._pending: list[Start] = []
        self._ws: Any = None
        self._lock = asyncio.Lock()
        self._running: dict[str, _Running] = {}
        self._tasks: set[asyncio.Task[None]] = set()
        self._stop = asyncio.Event()
        self._results = _ResultOutbox(
            lambda: self._ws, self._stop.is_set, settings.result_queue_size, settings.result_queue_bytes, settings.send_timeout
        )
        self._on_done: Callable[[str, dict[str, Any]], Any] | None = None
        self._on_error: Callable[[str | None, str | None], Any] | None = None
        self.sessions = 0

    def __repr__(self) -> str:
        return f"FermionNode(url={self.url!r}, skills={sorted(self._handlers)})"

    @property
    def connected(self) -> bool:
        return self._ws is not None

    @property
    def pending_count(self) -> int:
        return len(self._pending)

    @property
    def queued_result_count(self) -> int:
        """The task results waiting for a connection (tasks that ended while the node was disconnected)."""
        return self._results.waiting

    @property
    def outbox_count(self) -> int:
        """The former name of :attr:`queued_result_count` (heartbeats and events are no longer kept)."""
        return self._results.waiting

    @property
    def dropped_result_count(self) -> int:
        """The task results dropped since the node was built because the result queue was full (``result_queue_size``,
        ``result_queue_bytes``): fermion sends those tasks again once its result deadline passes, and they run again."""
        return self._results.dropped

    def on_done(self, callback: Callable[[str, dict[str, Any]], Any] | None) -> None:
        """Callback (correlation id, final variables) of a submitted workflow's successful end; may be a coroutine function."""
        self._on_done = callback

    def on_error(self, callback: Callable[[str | None, str | None], Any] | None) -> None:
        """Callback (correlation id, message) of a refusal or an abandon; may be a coroutine function."""
        self._on_error = callback

    def hello(self) -> Hello:
        """The announcement sent after ``auth``."""
        skills = [h.descriptor() for h in sorted(self._handlers.values(), key=lambda h: h.action)]
        return Hello(self.app_id, self.node_id, skills, self._used, self._open_api_url, self._capacity, self._matrix)

    async def start_workflow(
        self,
        workflow: str,
        correlation_id: str,
        payload: Mapping[str, Any] | None = None,
        global_transaction_id: str | None = None,
        organization: str | None = None,
    ) -> None:
        """Submits a workflow; during an outage the frame waits in the bounded queue (full: :class:`FermionQueueFullError`).

        A start that cannot be written is refused at once and never queued: ``ValueError`` for a text that holds half of a
        surrogate pair (it has no UTF-8 form), ``TypeError`` for a value that is not JSON."""
        start = Start(workflow, correlation_id, global_transaction_id, dict(payload or {}), organization)
        _writable(start)
        async with self._lock:
            ws = self._ws
            if ws is not None and not self._pending:
                try:
                    async with asyncio.timeout(self._send_timeout):
                        await ws.send(to_json(start))
                    return
                except Exception as e:
                    log.warning("fermion-node=send correlationId=%s error=%s, queued", correlation_id, e)
            if len(self._pending) >= self._queue_size:
                raise FermionQueueFullError(f"fermion is unreachable and {self._queue_size} start frames already wait")
            self._pending.append(start)

    async def stop(self) -> None:
        """Ends :meth:`run`: closes the connection first (a long message being sent has 4 s to leave; a send stalled on the
        connection then fails at once), then cancels the running tasks. A result produced meanwhile is still sent while the
        connection is open, and dropped with a warning otherwise."""
        self._stop.set()
        ws = self._ws
        if ws is not None:
            try:
                await _close(ws)
            except Exception as e:
                log.debug("fermion-node=close error=%s", e)
        for task in self._tasks:
            task.cancel()
        node = f"{self.app_id}-{self.node_id}"
        if self._pending:
            log.warning("fermion-node=shutdown node=%s pending=%d not submitted", node, len(self._pending))
        if self._results.waiting:
            log.warning("fermion-node=shutdown node=%s results=%d not delivered", node, self._results.waiting)

    async def run(self) -> None:
        """Connects, serves, reconnects every ``reconnect_interval`` seconds, until :meth:`stop`."""
        while not self._stop.is_set():
            try:
                async with self._connect(self.url) as ws:
                    await self._session(ws)
            except Exception as e:
                log.warning("fermion-node=connect url=%s error=%s", self.url, e)
            finally:
                self._ws = None
            if self._stop.is_set():
                break
            try:
                await asyncio.wait_for(self._stop.wait(), self._reconnect)
            except TimeoutError:
                continue

    async def _session(self, ws: Any) -> None:
        """``auth`` and ``hello``, then, in this order, the results that waited, the queued starts and one heartbeat per task
        still running (so that fermion keeps those tasks here); every send bounded, a failure ends the session and leaves the rest
        queued."""
        token = self._token()
        if not token:
            raise RuntimeError("no fermion token")
        async with self._lock:
            async with asyncio.timeout(self._send_timeout):
                await ws.send(to_json(Auth(token)))
            async with asyncio.timeout(self._send_timeout):
                await ws.send(to_json(self.hello()))
            self._ws = ws
            self.sessions += 1
            log.info("fermion-node=connected url=%s", self.url)
            await self._results.replay(ws)
            while self._pending:
                async with asyncio.timeout(self._send_timeout):
                    await ws.send(to_json(self._pending[0]))
                self._pending.pop(0)
            # the frames are written before the first send: a task that ends during one leaves the running set meanwhile
            beats = [to_json(Progress.of(running.context.command)) for running in self._running.values()]
            for beat in beats:
                async with asyncio.timeout(self._send_timeout):
                    await ws.send(beat)
        async for raw in ws:
            await self._receive(raw, ws)

    async def _receive(self, raw: str | bytes, ws: Any) -> None:
        try:
            msg = from_json(raw)
        except FermionProtocolError as e:
            log.warning("fermion-node=frame error=%s", e)
            return
        match msg:
            case Command():
                task = asyncio.create_task(self._execute(msg))
                self._tasks.add(task)
                task.add_done_callback(self._tasks.discard)
            case Cancel():
                await self._cancel(msg, ws)
            case Done():
                await _call(self._on_done, msg.correlation_id, msg.payload)
            case Error():
                await _call(self._on_error, msg.correlation_id, msg.message)
            case _:
                log.warning("fermion-node=unexpected frame type=%s", msg.T)

    async def _deliver(self, result: Result) -> None:
        """Sends a task's result on the connection held now, never on the one the command came by (closed when fermion restarted
        while the task ran), after any result still waiting; without a connection, or when the send fails, it waits in the bounded
        result queue, sent after the next ``auth`` and ``hello``."""
        await self._results.send(result)

    async def _send_progress(self, msg: FermionMsg) -> bool:
        """Sends a heartbeat or an event on the connection held now, bounded; never queued (after a reconnection each running task
        beats once right after the ``hello``): false when the node is disconnected or the send failed."""
        ws = self._ws
        if ws is None:
            return False
        try:
            async with asyncio.timeout(self._progress_timeout):
                await ws.send(to_json(msg))
            return True
        except Exception as e:
            log.debug("fermion-node=progress error=%s", e)
            return False

    async def _send_beat(self, command: Command) -> None:
        """Sends a heartbeat once the long message being sent has left: its own bound counts from there, else it would be lost
        behind every message that takes longer than that."""
        await _finish(self._ws)
        await self._send_progress(Progress.of(command))

    async def _send_on(self, ws: Any, msg: FermionMsg) -> None:
        """Sends ``msg`` on ``ws`` (the connection a frame came by), bounded by ``send_timeout``."""
        async with asyncio.timeout(self._send_timeout):
            await ws.send(to_json(msg))

    async def _execute(self, command: Command) -> None:
        handler = self._handlers.get(command.action)
        if handler is None:
            log.warning("fermion-node=command action=%s no handler", command.action)
            await self._deliver(Result.failure(command, f"No handler for action {command.action}", "NO_HANDLER"))
            return
        context = TaskContext(command, self._send_progress)
        key = _running_key(command)
        entry = _Running(handler, context)
        if not await self._register(key, entry, command):
            return
        beat = asyncio.create_task(self._beat(command)) if self._heartbeat > 0 else None
        try:
            result = await _outcome(handler, context)
            _cancel_beat(beat)
            if not result.success:
                # a failure invites a retry (under the same task_id from a fermion before round 83): it must find the entry free
                self._release(key, entry)
            await self._deliver(result)
        finally:
            _cancel_beat(beat)
            self._release(key, entry)

    async def _register(self, key: str, entry: _Running, command: Command) -> bool:
        """Registers a task about to run. A task known by its entry is refused when that entry already runs here (fermion sent the
        command again, typically after a reconnection: answered by one heartbeat) or when its success is known here, waiting or
        sent (answered by that result again). The last result of an entry being a failure, or none known, the command runs."""
        if command.task_id is None:
            self._running[key] = entry
            return True
        if key in self._running:
            log.info(
                "fermion-node=command correlationId=%s taskId=%s already running here, not started again",
                command.correlation_id,
                command.task_id,
            )
            await self._send_beat(command)
            return False
        if self._results.success_of(command.task_id) is not None:
            log.info(
                "fermion-node=command correlationId=%s taskId=%s already succeeded here, answered with its result",
                command.correlation_id,
                command.task_id,
            )
            await self._results.answer(command.task_id)
            return False
        self._running[key] = entry
        return True

    def _release(self, key: str, entry: _Running) -> None:
        if (
            self._running.get(key) == entry
        ):  # only its own registration (identity): a command without task_id may have replaced it
            del self._running[key]

    async def _beat(self, command: Command) -> None:
        while True:
            await asyncio.sleep(self._heartbeat)
            await self._send_beat(command)

    def _find(self, cancel: Cancel) -> _Running | None:
        """The running task ``cancel`` names: by its entry when the cancel carries a ``task_id`` (a task started without one is
        then found by its step, never a task of another entry), else the first task of the instance and step (of the instance
        when the step is absent)."""
        if cancel.task_id is not None:
            entry = self._running.get(_TASK_KEY + cancel.task_id)
            if entry is not None:
                return entry
        return next((entry for entry in self._running.values() if _answers(entry.context.command, cancel)), None)

    async def _cancel(self, cancel: Cancel, ws: Any) -> None:
        found = self._find(cancel)
        if found is None:
            dropped = self._results.cancel(cancel)
            if dropped:
                log.info(
                    "fermion-node=cancel correlationId=%s taskId=%s queued results dropped=%d",
                    cancel.correlation_id,
                    cancel.task_id,
                    dropped,
                )
            log.info(
                "fermion-node=cancel correlationId=%s step=%s taskId=%s not running, acknowledged",
                cancel.correlation_id,
                cancel.step_id,
                cancel.task_id,
            )
            await _safe(lambda m: self._send_on(ws, m), Result.interrupted(cancel))
            return
        handler, context = found.handler, found.context
        context.cancel = cancel
        context.cancelled.set()
        try:
            await handler.on_cancel(context, cancel)
        except Exception:
            log.exception("fermion-node=cancel correlationId=%s", cancel.correlation_id)


async def _outcome(handler: SkillHandler, context: TaskContext) -> Result:
    """The result of the handler: its payload, a :class:`SkillFailure` with its kind, any other exception without a kind."""
    command = context.command
    try:
        return Result.ok(command, await handler.handle(context))
    except SkillFailure as e:
        log.warning(
            "fermion-node=task correlationId=%s action=%s errorKind=%s error=%s",
            command.correlation_id,
            command.action,
            e.error_kind,
            e,
        )
        return Result.failure(command, str(e), e.error_kind)
    except Exception as e:
        log.exception("fermion-node=task correlationId=%s action=%s", command.correlation_id, command.action)
        return Result.failure(command, str(e) or type(e).__name__)


def _cancel_beat(beat: asyncio.Task[None] | None) -> None:
    if beat is not None:
        beat.cancel()


def _running_key(command: Command) -> str:
    """Key of a running task: its entry when the command names one, else its instance and step."""
    if command.task_id is not None:
        return _TASK_KEY + command.task_id
    return f"{_STEP_KEY}{command.correlation_id}/{command.step_id or ''}"


def _answers(command: Command, cancel: Cancel) -> bool:
    """Whether ``cancel``, which found no task by its entry, may stop the task of ``command``: of its instance (and step when
    given), and, when the cancel names an entry, started without one (a command sent before fermion named its entries)."""
    return (
        (cancel.task_id is None or command.task_id is None)
        and command.correlation_id == cancel.correlation_id
        and (cancel.step_id is None or cancel.step_id == command.step_id)
    )


async def _safe(send: Callable[[FermionMsg], Awaitable[object]], msg: FermionMsg) -> None:
    try:
        await send(msg)
    except Exception as e:
        log.warning("fermion-node=send type=%s error=%s", msg.T, e)


async def _call(callback: Callable[..., Any] | None, *args: Any) -> None:
    if callback is None:
        return
    try:
        out = callback(*args)
        if asyncio.iscoroutine(out):
            await out
    except Exception:
        log.exception("fermion-node=callback failed")


def now_utc() -> datetime:
    """The current instant (for :meth:`NodeCapacity.closed_at`)."""
    return datetime.now(UTC)


__all__ = [
    "BUSY",
    "DEFAULT_RESULT_QUEUE_BYTES",
    "DEFAULT_ZONE",
    "ENV_MATRIX",
    "INTERRUPTED",
    "PROTOCOL",
    "Auth",
    "Cancel",
    "Command",
    "Done",
    "Error",
    "FermionClientConfig",
    "FermionMsg",
    "FermionNode",
    "FermionProtocolError",
    "FermionQueueFullError",
    "Hello",
    "NodeCapacity",
    "Progress",
    "Result",
    "SkillDescriptor",
    "SkillFailure",
    "SkillHandler",
    "SkillParam",
    "Start",
    "TaskContext",
    "Translation",
    "Window",
    "WorkflowDescriptor",
    "from_json",
    "now_utc",
    "to_json",
    "translations",
    "ws_url",
]
