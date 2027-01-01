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
bounded in time, and :meth:`FermionNode.stop` closes the connection first. A result of several WebSocket frames counts as
delivered once the peer answered the ping that follows it and the connection outlived that by 10 s; refused three times, it is
replaced by a failure of kind ``RESULT_NOT_DELIVERABLE`` (as the Rust SDK).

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
import re
from abc import ABC, abstractmethod
from collections import OrderedDict, deque
from collections.abc import Awaitable, Callable, Iterable, Iterator, Mapping, MutableMapping, Sequence
from dataclasses import MISSING, dataclass, field, fields
from datetime import UTC, datetime, time, timedelta
from enum import Enum
from typing import Any, ClassVar, Protocol
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from .tls import client_context

log = logging.getLogger(__name__)

_TEXT_LENGTH = 500
"""How much of a text a log line of this module holds, in characters before the escapes."""


def _logged(text: str, length: int = _TEXT_LENGTH) -> str:
    """``text`` for a log line: ids come from requests and texts from fermion, so what does not print (a line break, a terminal's
    escape) is written as Python writes it in a text, and a long one is cut."""
    cut = text[:length] + ("..." if len(text) > length else "")
    return "".join(c if c.isprintable() else repr(c)[1:-1] for c in cut)


def _one_line(record: logging.LogRecord) -> bool:
    """A filter that lets every line of this module through, its texts and errors made safe by :func:`_logged`: no line written
    here can forget it. A traceback stays as it is."""
    if isinstance(record.args, tuple):
        record.args = tuple(_logged(str(arg)) if isinstance(arg, str | BaseException) else arg for arg in record.args)
    return True


log.addFilter(_one_line)


def _trace(way: str, frame: str | bytes, about: Any) -> None:
    """The DEBUG line of a frame, ``out`` when its turn to be sent comes, ``in`` when it was read: its type, ids and size,
    never what it holds. ``about``: the message, or what waits to be sent with the same names."""
    if log.isEnabledFor(logging.DEBUG):
        log.debug(
            "fermion-node=frame-%s type=%s correlationId=%s taskId=%s bytes=%d",
            way,
            about.T,
            getattr(about, "correlation_id", None),
            getattr(about, "task_id", None),
            len(frame if isinstance(frame, bytes) else frame.encode()),
        )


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


def _written(msg: FermionMsg) -> str:
    """The text of ``msg``. Raises when it cannot be written; the error does not repeat its content."""
    frame = to_json(msg)
    try:
        frame.encode()
    except UnicodeEncodeError as e:
        raise ValueError(f"the {msg.T} frame holds half of a surrogate pair at character {e.start}: not a UTF-8 text") from None
    return frame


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


class FermionStoppedError(RuntimeError):
    """The node is stopped, or stops: the ``start`` was not sent and will not be. Submit it on another node."""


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


def _without_user(address: str) -> str:
    """``address`` without its user name and password, for a log line or an error. Everything up to the last ``@`` goes,
    since a password may hold a ``/``: an address with an ``@`` in its path loses its host here, never in use."""
    scheme, separator, rest = address.partition("://")
    return scheme + separator + rest.rpartition("@")[2] if separator else address.rpartition("@")[2]


def _told(error: BaseException, url: str, shown: str) -> str:
    """The text of ``error``, which may quote ``url``, or the address of a proxy or of a redirection, without a user name or
    password; its type when it has no text. A user part has no sure beginning (a password may hold anything), so everything goes
    up to the last ``@``, but for what comes before the first address when that cannot be a piece of one."""
    kind = type(error).__name__
    if isinstance(error, ValueError) and not isinstance(error, OSError) and url != shown:
        return kind  # the port of a badly cut address is a piece of the password; a TLS error is an OSError too, and is told
    text = _PORT.sub("the port is not a number", str(error).replace(url, _HERE))
    if "@" in text:
        text = _SCHEME.sub("this scheme isn't supported", text)  # the user name, when the address has no scheme
        before, separator, rest = text.partition("://")
        first = "@" in rest and not set(":@") & set(before) and _SCHEME_NAME.fullmatch(before.rpartition(" ")[2])
        text = (before + separator if first else f"{kind}: ...") + text.rpartition("@")[2]
    return text.replace(_HERE, shown) or kind


_HERE = "\0"
"""Stands for the node's address, already told without its user part, whose own ``@`` (a node's name) is not one."""

_SCHEME_NAME = re.compile(r"[A-Za-z][A-Za-z0-9+.-]*")
_PORT = re.compile(r"Port could not be cast to integer value as .*", re.DOTALL)
_SCHEME = re.compile(r"scheme \S* isn't supported")


def ws_url(base: str, app_id: str, node_id: str) -> str:
    """The node URL: ``http(s)``/``ws(s)`` base without a path, then ``/ws/fermion/<app>-<node>``.

    The token of the first frame must never travel in clear outside the platform's network: ``https``/``wss`` are always
    accepted, ``http``/``ws`` only toward a loopback, private or link-local address (the internal service URLs the
    platform injects, a laboratory, the tests); any other plaintext URL raises :class:`ValueError`.
    """
    shown = _without_user(base)
    try:
        parts = urlsplit(base.rstrip("/"))
    except ValueError:  # its message may quote the address
        raise ValueError(f"fermion URL '{shown}' is not a valid address") from None
    scheme = parts.scheme.lower()
    host = parts.hostname or ""
    if scheme in _SECURE:
        ws = _SECURE[scheme]
    elif scheme in _PLAIN:
        if not _internal(host):
            raise ValueError(
                f"fermion URL '{shown}': plaintext is accepted only toward a loopback or private address, use https://"
            )
        ws = _PLAIN[scheme]
    else:
        raise ValueError(f"fermion URL '{shown}' is not http(s):// nor ws(s)://")
    return f"{ws}://{parts.netloc}{parts.path}{_node_path(app_id, node_id)}"


def _node_path(app_id: str, node_id: str) -> str:
    return f"/ws/fermion/{app_id}-{node_id}"


Connector = Callable[[str], Any]
"""Opens a WebSocket: returns an async context manager yielding an object with ``send``, ``close`` and async iteration.

``send`` receives each message whole, as text: the connection cuts a long one into frames of at most 65,536 bytes, fermion's limit
(the default connector does). The object must also have ``is_open``, a bool: whether a message can still leave. Without it a start
whose ``send`` raises is taken to have left, and is not sent again."""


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


class _AboveDebug(logging.LoggerAdapter[logging.Logger]):
    """The logger given to ``websockets``: the library's own one, without its DEBUG lines. They hold every frame (the token in the
    first one, then what the tasks carry) and the headers of the handshake (the password of the address, in base 64). It belongs
    to the connection: no level or handler the application sets, before or after, brings them back."""

    def isEnabledFor(self, level: int) -> bool:
        return level > logging.DEBUG and super().isEnabledFor(level)

    def process(self, msg: Any, kwargs: MutableMapping[str, Any]) -> tuple[Any, MutableMapping[str, Any]]:
        return msg, kwargs  # keeps the connection the library names in ``extra``


def _websockets_connect(url: str) -> Any:
    try:
        from websockets.asyncio.client import connect

        from gluonify._frames import FramedConnection
    except ImportError as e:  # pragma: no cover - depends on the installed extra
        raise ImportError('FermionNode needs the extra: pip install "gluonify[fermion]"') from e
    options: dict[str, Any] = {"ssl": client_context()} if url.startswith("wss://") else {}
    return connect(
        url,
        max_size=_MAX_MESSAGE_BYTES,
        ping_interval=_PING_INTERVAL,
        ping_timeout=_PING_TIMEOUT,
        close_timeout=_CLOSE_WAIT,
        create_connection=FramedConnection,
        logger=_AboveDebug(logging.getLogger("websockets.client"), {}),
        **options,
    )


DEFAULT_RESULT_QUEUE_BYTES = 16 * 1024 * 1024
"""Default bound on the total UTF-8 size of the results waiting for a connection (Java
``gluonify.fermion.client.result-queue-bytes``, ``16M``)."""

_ID_LENGTH = 200
"""How much of a ``correlationId`` a log line about the starts holds, in characters before the escapes."""

_KEPT_START_BYTES = 16 * 1024 * 1024
"""Bound on the total UTF-8 size of the starts kept in case fermion refuses their connection: the value of
:data:`DEFAULT_RESULT_QUEUE_BYTES`. The first one is always kept."""

_START_RETRY = 1.0
"""How long, in seconds, before a start that a live connection did not take is tried again on it; twice as long each time."""

_START_RETRY_MOST = 60.0
"""The longest of these pauses."""


def _longer(pause: float) -> float:
    return min(2 * pause, _START_RETRY_MOST)


_NAMED = 100
"""How many starts one log line names; the others are counted (Java ``SentStarts.NAMED``)."""

_REMEMBERED_COUNT = 100
"""Bound on the number of successful results remembered after they were sent (Java ``ResultOutbox.REMEMBERED_COUNT``)."""

_REMEMBERED_BYTES = 4 << 20
"""Bound on the total UTF-8 size of the successful results remembered after they were sent, 4 MiB (Java
``ResultOutbox.REMEMBERED_BYTES``)."""

_FRAGMENT_BYTES = 56 * 1024
"""Longest payload of a WebSocket frame before compression, in UTF-8 bytes: a longer message leaves in several.

Fermion's limit of 65,536 bytes applies to the frame as it travels. With ``permessage-deflate`` a payload that does not compress
grows: by one eighth and a few bytes at most (zlib's ``deflateBound`` for the window and memory level ``websockets`` uses), which
makes 64,852 bytes of these 57,344."""

_NOT_DELIVERABLE = "RESULT_NOT_DELIVERABLE"
"""``error_kind`` of the failure sent in the place of a result that could not be delivered (the Rust SDK's)."""

_CLOSES = 3
"""Closes by the peer on the same long result, after which it is taken for refused."""

_LOSSES = 10
"""Losses of any kind on the same long result with the same effect: a server that refuses by a reset is recognised too."""

_LOSSES_APART = 3600.0
"""Losses further apart than this, in seconds, do not add up."""

_PROBATION = 10.0
"""How long, in seconds, the connection must live after the answer to its ping for a long result to count as delivered."""

_PING_INTERVAL = 20.0
"""How often, in seconds, the default connection pings its peer."""

_PING_TIMEOUT = 20.0
"""How long, in seconds, it waits for the answer before it gives the connection up."""

_CLOSE_WAIT = 10.0
"""How long, in seconds, it then waits for the peer to close too."""

_NOTICE_MARGIN = 5.0
"""Added to these three: how much later than that the node may see the end."""

_UNWATCHED = 960.0
"""How long, in seconds, a connection without one of these bounds may take to be given up: what Linux's TCP takes, about 15
minutes."""

_TELL_AT_STOP = 5.0
"""How long, in seconds, a stop waits for the callback told of the starts left, as the Java client does."""

_PROBATION_UNHEARD = 20.0
"""The same while fermion has said nothing on the connection: it may take 10 s to judge a token."""

_PATIENCE = 60.0
"""How long, in seconds, a suspect gives way to the other long results; past it they wait until it was sent."""

_UNREAD_TIMEOUT = 1.0
"""Bound, in seconds, on reading what came before a connection ended (it is there already)."""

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


async def _write(ws: Any, frame: str, msg: FermionMsg) -> None:
    """Sends a frame of ``msg`` when its turn comes."""
    await _finish(ws)
    _trace("out", frame, msg)
    await ws.send(frame)


def _noticed_after(ws: Any) -> float:
    """How long, in seconds, a network that carries nothing any more may go unseen on ``ws``: what was sent meanwhile is lost,
    even when a frame of the peer came after it. Read from the connection, so that it follows its settings; one that does not
    tell them is taken for the default one."""
    bounds = (
        getattr(ws, "ping_interval", _PING_INTERVAL),
        getattr(ws, "ping_timeout", _PING_TIMEOUT),
        getattr(ws, "close_timeout", _CLOSE_WAIT),
    )
    return _UNWATCHED if None in bounds else float(sum(bounds)) + _NOTICE_MARGIN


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


@dataclass(slots=True)
class _Receipt:
    """What is known of one send of a result."""

    started: bool = False
    """Whether a frame of it left: only then can it arrive, or be why the connection ends."""
    sent: bool = False
    """Whether its last frame left, as its send said."""
    written: bool = False
    """Whether its only frame may have been handed to the network, even when its send then fails or is given up: always, unless
    the connection said that it was closed."""
    asked: bool = False
    """Whether a ping asks for it although its send was given up."""
    answered_at: float | None = None
    """When the peer answered the ping that follows its last frame (loop time)."""


@dataclass(slots=True, eq=False)
class _Queued:
    """A result: the ids that identify its task, whether it succeeded, the frame to send and its UTF-8 size, and what happened to
    its sends so far. Compared by identity."""

    T: ClassVar[str] = Result.T
    task_id: str | None
    correlation_id: str
    global_transaction_id: str | None
    action: str
    step_id: str | None
    success: bool
    frame: str
    size: int
    instead: bool = False
    """Whether it is the small failure sent in the place of a result that could not be delivered."""
    unguarded: bool = False
    """Whether it is a ``busy`` or an ``interrupted``: fermion may keep the ``taskId`` after it, which then does not tell a second
    one."""
    closes: int = 0
    cuts: int = 0
    last_loss: float | None = None
    suspect: bool = False
    """A connection ended on it once: it is sent alone."""
    receipt: _Receipt | None = None
    sent_at: float | None = None
    """When it was sent, or fermion first spoke after it, while it is among the early ones."""

    @classmethod
    def of(cls, result: Result, instead: bool = False) -> _Queued:
        frame = to_json(result)
        return cls(
            result.task_id,
            result.correlation_id,
            result.global_transaction_id,
            result.action,
            result.step_id,
            result.success,
            frame,
            len(frame.encode()),
            instead,
            result.error_kind in (BUSY, INTERRUPTED),
        )

    @property
    def long(self) -> bool:
        """Whether it takes several frames: only such a message is taken for one a server may refuse by its size."""
        return self.size > _FRAGMENT_BYTES

    @property
    def answers(self) -> bool:
        """Whether it answers a command sent again for its entry. A task's own failure does not: a retry must run."""
        return (self.success or self.instead) and self.task_id is not None

    @property
    def arrived(self) -> bool:
        """Whether it may have arrived whole: fermion can then have applied it, and says nothing when it does."""
        return self.receipt is None or self.receipt.sent or self.receipt.written

    @property
    def holds_back(self) -> bool:
        """Whether, unconfirmed, it holds back a suspect: a long one, or one a ping asks for. Nothing ever confirms another."""
        return self.long or (self.receipt is not None and self.receipt.asked)

    def confirmed_at(self, probation: float) -> float | None:
        """When it counts as delivered; ``None`` while its ping is not answered."""
        answered = self.receipt.answered_at if self.receipt is not None else None
        return None if answered is None else answered + probation

    def lost(self, closed: bool, now: float) -> bool:
        """Counts a connection that ended on it; true when it has had its last one."""
        if self.last_loss is not None and now - self.last_loss > _LOSSES_APART:
            self.closes = self.cuts = 0
        self.last_loss = now
        if closed:
            self.closes += 1
        else:
            self.cuts += 1
        return self.closes >= _CLOSES or self.closes + self.cuts >= _LOSSES

    def undeliverable(self) -> _Queued:
        """The small failure sent in the place of this result."""
        error = f"the result could not be delivered: {self.size} bytes"
        failure = Result(
            self.correlation_id,
            self.global_transaction_id,
            self.action,
            False,
            error,
            _NOT_DELIVERABLE,
            {},
            self.step_id,
            self.task_id,
        )
        return _Queued.of(failure, instead=True)

    def warn_unknown(self, why: str) -> None:
        """Names a result that may be lost, never what it holds."""
        log.warning(
            "fermion-node=result-unknown correlationId=%s step=%s taskId=%s: %s; if fermion sends the task again, it runs again",
            self.correlation_id,
            self.step_id,
            self.task_id,
            why,
        )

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
    """Results, oldest first, bounded in count and in bytes (UTF-8 size of the frames) when :meth:`trim` is called."""

    def __init__(self, max_count: int, max_bytes: int) -> None:
        self._entries: deque[_Queued] = deque()
        self._max_count = max_count
        self._max_bytes = max_bytes
        self.bytes = 0

    def __len__(self) -> int:
        return len(self._entries)

    def __iter__(self) -> Iterator[_Queued]:
        return iter(tuple(self._entries))

    def __contains__(self, entry: _Queued) -> bool:
        return entry in self._entries

    def push(self, entry: _Queued) -> None:
        """Adds ``entry`` last, whatever the bounds."""
        self._entries.append(entry)
        self.bytes += entry.size

    def push_first(self, entries: Sequence[_Queued]) -> None:
        """Adds ``entries``, in their order, before the others."""
        self._entries.extendleft(reversed(entries))
        self.bytes += sum(e.size for e in entries)

    def trim(self) -> list[_Queued]:
        """Takes out what the bounds do not allow: the entries larger than the byte bound on their own, then the oldest ones."""
        evicted = [e for e in self if e.size > self._max_bytes]
        for entry in evicted:
            self.remove(entry)
        while len(self._entries) > self._max_count or self.bytes > self._max_bytes:
            oldest = self._entries[0]
            self.remove(oldest)
            evicted.append(oldest)
        return evicted

    def remove(self, entry: _Queued) -> bool:
        """Removes ``entry``; false when a cancel removed it meanwhile."""
        try:
            self._entries.remove(entry)
        except ValueError:
            return False
        self.bytes -= entry.size
        return True

    def take_all(self) -> list[_Queued]:
        entries = list(self._entries)
        self._entries.clear()
        self.bytes = 0
        return entries

    def cancel(self, cancel: Cancel) -> int:
        """Removes the entries of the task ``cancel`` names; returns their number."""
        return sum(self.remove(e) for e in self if e.cancelled_by(cancel))

    def answer(self, task_id: str) -> _Queued | None:
        """The latest entry that answers a command sent again for ``task_id``."""
        return next((e for e in reversed(self._entries) if e.answers and e.task_id == task_id), None)


class _Ending(Enum):
    """What fermion's last frame on a connection, an ``error`` without ``correlationId``, says of that connection by its ``code``
    (fermion of 2026-12-30 or later). :class:`Error` does not show the code."""

    NEVER_SIGNED_IN = "SIGN_IN_REFUSED"
    """Nothing sent on the connection was applied."""
    SIGNED_IN = "CONNECTION_ENDED"
    """What was sent on it may have been applied."""
    NO_CODE = ""
    """No code: an older fermion, most often for a refused sign-in when it said nothing before."""
    UNKNOWN = "?"
    """Another code, or not a string: never read as a refused sign-in."""

    @classmethod
    def of(cls, raw: str | bytes) -> _Ending:
        code = json.loads(raw).get("code")
        if code is None:
            return cls.NO_CODE
        known = {e.value: e for e in (cls.NEVER_SIGNED_IN, cls.SIGNED_IN)}
        return known.get(code, cls.UNKNOWN) if isinstance(code, str) else cls.UNKNOWN


async def _send_result(ws: Any, entry: _Queued, receipt: _Receipt) -> None:
    """Sends a result; a long one is followed by a ping, whose answer is noted in ``receipt``, also after the caller gave up.
    On the connection of a connector that cannot ask, a long result sent is taken for answered."""
    await _finish(ws)  # its turn: a frame is written as soon as its send begins
    _trace("out", entry.frame, entry)
    ask = getattr(ws, "send_asking", None) if entry.long else None
    if ask is not None:
        await ask(entry.frame, receipt)
        return
    receipt.started = receipt.written = bool(getattr(ws, "is_open", True))
    try:
        await ws.send(entry.frame)
    except asyncio.CancelledError:  # given up: written all the same, and perhaps on its way
        ask_behind = getattr(ws, "ask", None)
        if ask_behind is not None:
            receipt.asked = True
            ask_behind(receipt)
        raise
    receipt.sent = True
    receipt.answered_at = _now()


def _now() -> float:
    return asyncio.get_running_loop().time()


class _ResultOutbox:
    """The task results on their way to fermion, as the Rust SDK's ``Outbox``: a result leaves on the connection held now; without
    one, or when its send fails, it waits in a queue bounded by ``max_count`` and ``max_bytes``, sent after the next ``hello``:
    those of one frame first, then oldest first. The successes sent are remembered (:data:`_REMEMBERED_COUNT` results,
    :data:`_REMEMBERED_BYTES` bytes, oldest forgotten first) to answer a command fermion sends again for an entry whose success it
    has not received. A task's failure is never an answer: a retry must run (since gluonify-fermion round 83 it carries a new
    ``task_id``; an older fermion retried a failure under the same one).

    A server may refuse a message by its size, which it says only by closing the connection, even after it answered the ping that
    follows the message. A long result (several frames) is therefore *unconfirmed* until that answer and for
    :data:`_PROBATION` after it: a connection that ends meanwhile gives it back to the queue, with one more loss. It is then a
    *suspect*, sent after everything else and alone, so that the next loss is its own and the node serves in between; past
    :data:`_CLOSES` closes by the peer or :data:`_LOSSES` losses, a small failure :data:`_NOT_DELIVERABLE` takes its
    place. A result of one frame is never given up.

    Nothing answers ``auth`` when it is accepted, and fermion signs a connection out before it says that it ends it. The results
    of one frame sent before it says anything, or less than :data:`_PROBATION` ago, are kept (*early*), as are the long ones that
    outlived their probation while it says nothing: when it ends the connection by an ``error``, they are sent again or named, see
    :meth:`ended`.

    Sends hold the outbox's lock; what does not wait (lookups, cancels, :meth:`accept`) does not need it."""

    def __init__(
        self, current: Callable[[], Any], closing: Callable[[], bool], max_count: int, max_bytes: int, send_timeout: float
    ) -> None:
        self._current = current
        self._closing = closing
        self._timeout = send_timeout
        self._lock = asyncio.Lock()
        self._changed = asyncio.Event()
        self._waiting = _ResultQueue(max_count, max_bytes)
        self._unconfirmed = _ResultQueue(max_count, max_bytes)
        self._early = _ResultQueue(_REMEMBERED_COUNT, _REMEMBERED_BYTES)
        self._sent = _ResultQueue(_REMEMBERED_COUNT, _REMEMBERED_BYTES)
        self._beyond: deque[float] = deque()
        self._accepted = False
        self._other_long_at: float | None = None
        self._held_since: float | None = None
        self.dropped = 0
        """Number of results evicted by a bound since the node was built."""

    @property
    def waiting(self) -> int:
        """Number of results to send, those whose last send did not end included."""
        return len(self._waiting) + sum(self._unfinished(e) for e in self._unconfirmed)

    @property
    def unconfirmed(self) -> int:
        """Number of long results sent that do not count as delivered yet."""
        self._settle()
        return sum(not self._unfinished(e) for e in self._unconfirmed)

    @property
    def unsettled(self) -> int:
        """Number of results sent that may be lost with the node: the unconfirmed ones, and those fermion said nothing after."""
        return self.unconfirmed + (0 if self._accepted else len(self._early))

    @staticmethod
    def _unfinished(entry: _Queued) -> bool:
        """Whether its last send did not end, as far as one knows."""
        receipt = entry.receipt
        return receipt is None or not (receipt.sent or receipt.answered_at is not None)

    async def send(self, result: Result) -> None:
        """Sends ``result`` on the connection held now, after the results still waiting; when that is not possible it waits, or is
        dropped with a warning once the node stops."""
        entry = _Queued.of(result)
        async with self._lock:
            self._waiting.push(entry)
            ws = self._current()
            if ws is not None:
                try:
                    await self._send_waiting(ws)
                except Exception as e:
                    log.warning(
                        "fermion-node=result correlationId=%s taskId=%s error=%s", result.correlation_id, result.task_id, e
                    )
            if self._closing() and self._withdraw(entry):
                log.warning(
                    "fermion-node=shutdown correlationId=%s taskId=%s result not delivered", result.correlation_id, result.task_id
                )
            if entry in self._waiting:
                self._trim()
                log.info(
                    "fermion-node=result-queued correlationId=%s taskId=%s queued=%d",
                    result.correlation_id,
                    result.task_id,
                    self.waiting,
                )
        self._changed.set()

    def _withdraw(self, entry: _Queued) -> bool:
        """Takes ``entry`` out when its send did not end."""
        return self._waiting.remove(entry) or (self._unfinished(entry) and self._unconfirmed.remove(entry))

    def _trim(self) -> None:
        for lost in self._waiting.trim():
            self.dropped += 1
            log.warning(
                "fermion-node=result-dropped correlationId=%s step=%s taskId=%s dropped=%d:"
                " fermion sends the task again, which runs again",
                lost.correlation_id,
                lost.step_id,
                lost.task_id,
                self.dropped,
            )

    async def replay(self, ws: Any) -> None:
        """Sends the results waiting but the suspects, each leaving the queue once sent; a failure raises, the rest waits."""
        async with self._lock:
            count = len(self._waiting)
            await self._replay(ws)
            if count > len(self._waiting):
                log.info("fermion-node=results-replayed count=%d", count - len(self._waiting))

    async def replay_suspects(self, ws: Any) -> None:
        """Sends the oldest suspect when no other long result is unconfirmed; the next ones follow, see :meth:`follow`."""
        async with self._lock:
            await self._replay_suspects(ws)

    async def _send_waiting(self, ws: Any) -> None:
        await self._replay(ws)
        await self._replay_suspects(ws)

    async def _replay(self, ws: Any) -> None:
        while (entry := self._next()) is not None:
            await self._send(ws, entry)

    def _next(self) -> _Queued | None:
        """The next result that may leave. A short one always does; a long one not beside a suspect, which would make the next
        loss doubtful, nor for ever before one."""
        self._settle()
        short = next((e for e in self._waiting if not e.long), None)
        if short is not None:
            return short
        overdue = self._held_since is not None and self._held_since + _PATIENCE <= _now() and self._suspect() is not None
        if overdue or any(e.suspect for e in self._unconfirmed):
            return None
        return next((e for e in self._waiting if not e.suspect), None)

    async def _replay_suspects(self, ws: Any) -> None:
        self._settle()
        suspect = self._suspect()
        if suspect is not None and any(e.holds_back for e in self._unconfirmed):
            self._held_since = self._held_since or _now()
            return
        self._held_since = None
        if suspect is not None:
            await self._send(ws, suspect)

    def _suspect(self) -> _Queued | None:
        return next((e for e in self._waiting if e.suspect), None)

    async def _send(self, ws: Any, entry: _Queued) -> None:
        """Sends one result, which stays in the queue meanwhile. One whose send began and failed is unconfirmed: it may still
        arrive (after a timeout what is left of it leaves, and a ping asks for it), or :meth:`ended` judges it. It is not sent
        twice on a connection."""
        receipt = entry.receipt = _Receipt()
        ended = False
        try:
            async with asyncio.timeout(self._timeout):
                await _send_result(ws, entry, receipt)
            ended = True
        finally:  # a cancellation too: the end of the connection cancels the send of a result held back
            if not ended and receipt.started and self._waiting.remove(entry):
                self._unconfirmed.push(entry)
        if not self._waiting.remove(entry):
            return  # cancelled meanwhile
        if entry.long:
            self._unconfirmed.push(entry)
            if len(self._unconfirmed) > 1:
                for pushed_out in self._unconfirmed.trim():
                    self._push_out(pushed_out)
        else:
            entry.sent_at = _now()
            self._keep_early(entry)

    def _push_out(self, entry: _Queued) -> None:
        """Too many long results to keep them all until they are confirmed: the oldest is taken for delivered."""
        if self._accepted and not self._memorable(entry):
            entry.warn_unknown("too many were sent before it was confirmed")
        self._outlived(entry)

    def _outlived(self, entry: _Queued) -> None:
        """A long result whose probation is over is delivered, as far as one knows while fermion is silent: it may still refuse a
        slow sign-in. A ``busy`` or an ``interrupted`` is not kept for that, see :meth:`_name_unguarded`."""
        if self._accepted:
            self._remember(entry)
        elif entry.unguarded:
            entry.warn_unknown("fermion said nothing long after it, and a busy or an interrupted is not kept to be sent twice")
        else:
            entry.sent_at = _now()
            self._keep_early(entry)

    @staticmethod
    def _memorable(entry: _Queued) -> bool:
        """Whether it is remembered once delivered: fermion can still get it."""
        return entry.answers and entry.size <= _REMEMBERED_BYTES

    def _keep_early(self, entry: _Queued) -> None:
        """Past the bounds the oldest are taken for delivered; what fermion could no longer get is counted, or named."""
        self._early.push(entry)
        for delivered in self._early.trim():
            if not self._memorable(delivered):
                if self._accepted and delivered.sent_at is not None:
                    self._beyond.append(delivered.sent_at)
                else:
                    delivered.warn_unknown("too much was sent before fermion said anything")
            self._remember(delivered)

    def _probation(self) -> float:
        return _PROBATION if self._accepted else _PROBATION_UNHEARD

    def _settle(self) -> None:
        """Takes the long results whose probation is over for delivered, and the early ones a while after fermion spoke."""
        now, probation = _now(), self._probation()
        for entry in self._unconfirmed:
            confirmed = entry.confirmed_at(probation)
            if confirmed is not None and confirmed <= now:
                self._unconfirmed.remove(entry)
                self._outlived(entry)
        while self._beyond and self._beyond[0] + _PROBATION <= now:
            self._beyond.popleft()
        if self._accepted:
            for entry in self._early:
                if entry.sent_at is None or entry.sent_at + _PROBATION <= now:
                    self._early.remove(entry)
                    self._remember(entry)

    def _remember(self, entry: _Queued) -> None:
        """Remembers a result that answers a command sent again; its losses are forgotten, the connection outlived it."""
        if entry.answers:
            entry.closes = entry.cuts = 0
            entry.suspect, entry.last_loss, entry.receipt, entry.sent_at = False, None, None, None
            self._sent.push(entry)
            self._sent.trim()

    async def follow(self, ws: Any) -> None:
        """Sends, for as long as the connection lives, the results held back and those whose send failed on it."""
        while True:
            self._changed.clear()
            delay = self._delay()
            if delay is None or delay > 0:
                await _wait(self._changed, delay)
                continue
            try:
                async with self._lock:
                    await self._send_waiting(ws)
            except Exception as e:
                log.debug("fermion-node=result follow error=%s", e)
                await asyncio.sleep(_PROBATION)

    def _delay(self) -> float | None:
        """In how long results held back may be sent, or are to be looked at again; ``None`` when there is none."""
        self._settle()
        if not len(self._waiting):
            return None
        now, probation = _now(), self._probation()
        return max((e.confirmed_at(probation) or now + _PROBATION for e in self._unconfirmed if e.holds_back), default=now) - now

    def accept(self) -> None:
        """Fermion spoke on this connection: it did not refuse it. What was sent on it is delivered, unless it says soon that it
        ends the connection."""
        if not self._accepted:
            self._accepted = True
            for entry in self._early:
                entry.sent_at = _now()

    def other_long_sent(self) -> None:
        """A long event or start was sent, or its send failed: a close soon after may be its own."""
        self._other_long_at = _now()

    async def ended(self, ending: _Ending | None, closed: bool) -> None:
        """The connection has ended, by an ``error`` of fermion (``ending``), closed by the peer (``closed``) or cut."""
        async with self._lock:  # a send that was under way has failed
            if self._closing():
                return
            self._settle()
            if self._beyond:
                log.warning(
                    "fermion-node=result-unknown at least %d results sent just before the connection ended, beyond the %d"
                    " (or %d bytes) kept: if fermion sends their tasks again, they run again",
                    len(self._beyond),
                    _REMEMBERED_COUNT,
                    _REMEMBERED_BYTES,
                )
            silent = not self._accepted
            if ending is None:
                self._name_unguarded()
                self._name_without_task_id(long=False)
                self._judge(closed)
            elif ending is _Ending.SIGNED_IN or (ending is not _Ending.NEVER_SIGNED_IN and not silent):
                self._signed_in_ended()
            else:  # nothing is known against the results: they wait again as they were
                if ending is _Ending.UNKNOWN:  # nor that it was a refusal
                    self._name_unguarded()
                    self._name_without_task_id(long=True)
                self._again([*self._early.take_all(), *self._unconfirmed.take_all()])
            self._beyond.clear()
            self._accepted, self._other_long_at, self._held_since = False, None, None
            self._trim()

    def _signed_in_ended(self) -> None:
        """Fermion ended a connection it had signed in, by its ``code`` or because it had spoken: one more loss for a long result.
        What it read after it signed the connection out is dropped: the early results may have been applied or not. Those with a
        ``taskId`` wait again, by which it drops a second one; the others could count for a later entry of the step."""
        self._name_unguarded()
        for entry in self._early:
            if entry.long:
                self._early.remove(entry)
                self._remember(entry)  # it was signed in, and outlived it
        self._name_without_task_id(long=False)
        again = self._early.take_all()
        self._judge(False)
        self._again(again)

    def _name_without_task_id(self, *, long: bool) -> None:
        """A result without a ``taskId`` is not sent again to a fermion that may have taken it, and would not recognise it. The
        long ones are named only if ``long``: a fermion older than round 68 gives no ``taskId``."""
        for queue in (self._unconfirmed, self._early):
            for entry in queue:
                if entry.task_id is None and entry.arrived and (long or not entry.long):
                    queue.remove(entry)
                    entry.warn_unknown("the connection ended after it, and a result without a taskId is not sent twice")

    def _name_unguarded(self) -> None:
        """A ``busy`` or an ``interrupted`` is not sent again to a fermion that may have taken it, about which it says nothing: if
        the task came back here, the second one would answer the new command. Fermion sends the task again without it."""
        for queue in (self._unconfirmed, self._early):
            for entry in queue:
                if entry.unguarded and entry.arrived:
                    queue.remove(entry)
                    entry.warn_unknown("the connection ended after it, and a busy or an interrupted is not sent twice")

    def _again(self, entries: Sequence[_Queued]) -> None:
        for entry in entries:
            entry.receipt = entry.sent_at = None
        self._waiting.push_first(entries)

    def _judge(self, closed: bool) -> None:
        """The unconfirmed results wait again. One alone has one more loss, and is given up at the last one allowed; of several
        none is accused, and each is then sent alone. A close soon after another long message counts as a cut: it may be that
        one's."""
        for entry in self._early.take_all():  # no refusal came
            if not entry.answers and not (self._accepted and entry.long):  # a long one outlived it, signed in
                entry.warn_unknown(
                    f"the connection ended {'just after it' if self._accepted else 'before fermion said anything'}"
                )
            self._remember(entry)
        now = _now()
        refused = closed and (self._other_long_at is None or self._other_long_at + _PROBATION <= now)
        entries = self._unconfirmed.take_all()
        long = [e for e in entries if e.long]
        for entry in long:
            entry.suspect = True
        if len(long) == 1 and long[0].lost(refused, now):
            entries[entries.index(long[0])] = self._give_up(long[0])
        self._again(entries)

    @staticmethod
    def _give_up(entry: _Queued) -> _Queued:
        log.warning(
            "fermion-node=result-not-deliverable correlationId=%s step=%s taskId=%s bytes=%d closed=%d cut=%d:"
            " a failure replaces it",
            entry.correlation_id,
            entry.step_id,
            entry.task_id,
            entry.size,
            entry.closes,
            entry.cuts,
        )
        return entry.undeliverable()

    def success_of(self, task_id: str | None) -> str | None:
        """The answer known here to a command fermion sends again for an entry: its successful result, or the failure sent in the
        place of one that could not be delivered."""
        entry = self._answer(task_id) if task_id is not None else None
        return None if entry is None else entry.frame

    def _answer(self, task_id: str) -> _Queued | None:
        queues = (self._waiting, self._unconfirmed, self._early, self._sent)
        return next((e for e in (queue.answer(task_id) for queue in queues) if e is not None), None)

    def runs_again(self, task_id: str) -> None:
        """The task of an entry runs again: its former failure, sent now or once more, would end the new run, and a ``busy`` would
        give the task to another node. No success is known here, see :meth:`success_of`."""
        for queue in (self._waiting, self._unconfirmed, self._early):
            for entry in queue:
                if entry.task_id == task_id:
                    queue.remove(entry)
        self._changed.set()  # it may have held others back

    async def answer(self, task_id: str) -> None:
        """Answers a command sent again for an entry whose success is known here: a waiting result goes out with the others, a
        remembered one is sent again, one just sent is on its way. A failure is only logged: the result waits."""
        async with self._lock:
            ws = self._current()
            self._settle()  # one whose probation is over is sent again, not taken for on its way
            entry = self._answer(task_id)
            if ws is None or entry is None:
                return
            if self._sent.remove(entry) or self._early.remove(entry):
                self._waiting.push(entry)
            try:
                await self._send_waiting(ws)
            except Exception as e:
                log.debug("fermion-node=result taskId=%s answer not sent error=%s", task_id, e)
            self._trim()
        self._changed.set()

    def cancel(self, cancel: Cancel) -> int:
        """Drops the results, sent or not, of the task ``cancel`` names; returns the number of those not sent."""
        before = self.waiting
        for queue in (self._waiting, self._unconfirmed, self._early, self._sent):
            queue.cancel(cancel)
        self._changed.set()
        return before - self.waiting


async def _wait(event: asyncio.Event, delay: float | None) -> None:
    """Waits for ``event``, at most ``delay`` seconds."""
    try:
        async with asyncio.timeout(delay):
            await event.wait()
    except TimeoutError:
        return


@dataclass(slots=True, eq=False)
class _WrittenStart:
    """A start: its ``correlationId`` and its text, written once: fermion ignores a copy only when nothing in it changed.
    Compared by identity."""

    T: ClassVar[str] = Start.T
    correlation_id: str
    frame: str
    handed: bool = False
    """Whether the connection held now may have been given its last byte: fermion can then have received it."""
    size: int = field(init=False)
    """The UTF-8 size of the frame."""

    def __post_init__(self) -> None:
        self.size = len(self.frame.encode())

    @property
    def long(self) -> bool:
        """Whether it takes several frames."""
        return self.size > _FRAGMENT_BYTES


@dataclass(slots=True, eq=False)
class _Sent:
    """A start handed to the connection, without its text: what is still to say of it."""

    correlation_id: str
    at: float
    """When it was handed, then when its send ended."""
    failed: bool = False
    """Its send failed, so it may not have arrived."""
    forgotten: bool = False
    """Fermion said something during its send: it is no longer followed."""
    over: bool = False
    """Fermion answered for it, or the application was told of it, during its send."""


class _Names:
    """How many starts, and the ``correlationId`` of the first :data:`_NAMED`: for one log line, never what they hold."""

    def __init__(self) -> None:
        self.count = 0
        self._first: list[str] = []

    def add(self, start: _WrittenStart) -> None:
        self.count += 1
        if len(self._first) < _NAMED:
            self._first.append(_logged(start.correlation_id, _ID_LENGTH))

    def __str__(self) -> str:
        more = self.count - len(self._first)
        return ", ".join(self._first) + (f" and {more} more" if more else "")


class _StartOutbox:
    """The starts on their way to fermion, as Java's ``SentStarts``. One waits in ``waiting`` until its last byte is given to a
    connection. It is then *followed* until fermion says something about an execution, which it does only on a connection it
    accepted. It is sent again only when fermion says that it refused that connection: a copy of a start whose execution is over
    would run it again in full. Nothing waits here."""

    def __init__(self, bound: int) -> None:
        self._bound = bound
        self.waiting: list[_WrittenStart] = []
        self._followed: list[_WrittenStart] = []
        self._names = _Names()
        self._beyond = _Names()
        self._sent: list[_Sent] = []
        """Every start handed since fermion's last word, those beyond what is kept included."""
        self._last: _Sent | None = None
        """The one handed whose send is under way."""
        self._sending: _WrittenStart | None = None
        """The one whose send is under way, handed or not."""
        self._failed: dict[str, None] = {}
        """Of those handed before fermion's last word, the ids of those whose send failed."""
        self._recent: OrderedDict[str, float] = OrderedDict()
        """The ids of the others, and when they left, oldest first; those the connection outlived go."""
        self._given_up: set[_WrittenStart] = set()
        """Those still waiting of which the application was told at the stop."""
        self._untold: deque[tuple[list[str], bool]] = deque()
        self.window = _noticed_after(None)
        """How long, in seconds, the connection held now must live after a start for it to count as arrived."""
        self.queued = asyncio.Event()
        """Set when a start waits that the connection held now may take."""

    def queue(self, start: _WrittenStart) -> None:
        self.waiting.append(start)
        self.queued.set()

    @property
    def full(self) -> bool:
        return len(self.waiting) >= self._bound

    def handed(self, start: _WrittenStart) -> None:
        """The connection is about to be given the last byte of ``start``: it no longer waits, whatever its send then says."""
        if start.handed:
            return
        start.handed = True
        if start in self.waiting:
            self.waiting.remove(start)
        self._names.add(start)
        sent = _Sent(start.correlation_id, _now())
        self._sent.append(sent)
        if start is self._sending:  # a long one given up leaves whole later, when its send is over
            self._last = sent
        if self._keeps(start):
            self._followed.append(start)
        else:
            self._beyond.add(start)

    def sending(self, start: _WrittenStart) -> None:
        """The send of ``start`` begins; :meth:`left` or :meth:`failed` ends it."""
        self._sending = start

    def left(self) -> None:
        """The send under way ended well."""
        sent = self._end_of_send()
        if sent is not None:
            sent.at = _now()
            if sent.forgotten and not sent.over:
                self._set_aside(sent)

    def failed(self) -> None:
        """The send under way failed. If the start was handed it may be in the buffers still, or lost: no later frame of fermion
        tells which, so the application is told at the end of the connection."""
        sent = self._end_of_send()
        if sent is not None:
            sent.failed = True
            if sent.forgotten and not sent.over:
                self._set_aside(sent)

    def _end_of_send(self) -> _Sent | None:
        sent, self._last, self._sending = self._last, None, None
        return sent

    def _set_aside(self, sent: _Sent) -> None:
        """Fermion spoke of another execution since ``sent`` was handed, which does not say that it arrived."""
        if sent.failed:
            self._failed[sent.correlation_id] = None
        else:
            self._recent.pop(sent.correlation_id, None)  # the order is that of the instants
            self._recent[sent.correlation_id] = sent.at

    def _drop_outlived(self) -> None:
        """The connection lived long enough after these starts to count them as arrived: a dead network would have ended it."""
        limit = _now() - self.window
        while self._recent and next(iter(self._recent.values())) <= limit:
            self._recent.popitem(last=False)

    def next_untold(self) -> tuple[list[str], bool] | None:
        """Takes the next batch (correlation ids, may have started) the application was not told of."""
        return self._untold.popleft() if self._untold else None

    @property
    def untold(self) -> int:
        """How many batches the application was not told of."""
        return len(self._untold)

    def _tell(self, correlation_ids: Iterable[str], *, may_have_started: bool) -> None:
        ids = list(dict.fromkeys(correlation_ids))
        if ids:
            self._untold.append((ids, may_have_started))

    def _unknown(self) -> list[str]:
        """The starts handed to the connection that ends now, of which nothing says that they arrived."""
        self._drop_outlived()
        return [*self._failed, *self._recent, *(sent.correlation_id for sent in self._sent)]

    def _keeps(self, start: _WrittenStart) -> bool:
        """Whether ``start`` is kept: the first ones are, so that they are sent again in their order without a gap."""
        if self._beyond.count or len(self._followed) >= self._bound:
            return False
        return not self._followed or sum(s.size for s in self._followed) + start.size <= _KEPT_START_BYTES

    def heard(self, correlation_id: str) -> None:
        """Fermion said something about an execution: it accepted the connection, and that execution must not start again.
        Of the other starts it says nothing: the last ones, and those whose send failed, may still be lost with the connection."""
        for sent in self._sent:
            self._set_aside(sent)
        if self._last is not None:
            self._last.forgotten = True
            self._last.over = self._last.over or self._last.correlation_id == correlation_id
        self._failed.pop(correlation_id, None)
        self._recent.pop(correlation_id, None)
        self._drop_outlived()
        self._follow_no_more()
        for start in [s for s in self.waiting if s.correlation_id == correlation_id]:
            self.waiting.remove(start)
            log.warning(
                "fermion-node=start-dropped correlationId=%s: it waited to be sent, and fermion answered for this correlationId:"
                " not sent; if the answer was for another start, submit this one again under another correlationId",
                _logged(correlation_id, _ID_LENGTH),
            )

    def refused(self) -> None:
        """Fermion never signed the connection in, so it applied nothing: the starts followed wait again, before the others."""
        for start in self._followed:
            start.handed = False
        self.waiting[:0] = self._followed
        if self._beyond.count:
            log.warning(
                "fermion-node=starts-lost count=%d correlationIds=%s: fermion refused their connection, so it did not start them,"
                " and more had been sent than are kept: submit them again",
                self._beyond.count,
                self._beyond,
            )
        beyond = self._sent[len(self._followed) :]  # the first ones are those followed
        self._tell((sent.correlation_id for sent in beyond), may_have_started=False)
        self._forget()

    def lost(self) -> None:
        """The connection ended in any other way: names the starts followed, once. The application is also told of those that
        left just before fermion's last word, or whose send failed."""
        if self._names.count:
            log.warning(
                "fermion-node=start-unknown count=%d correlationIds=%s: their connection ended, fermion may have started them;"
                " not sent again, look for their executions first",
                self._names.count,
                self._names,
            )
        self._tell(self._unknown(), may_have_started=True)
        self._forget()

    def stopped(self, node: str) -> None:
        """The node stops, which closes the connection: nothing says that the starts followed did not arrive. Those that wait
        will not leave."""
        if self._names.count:
            log.info(
                "fermion-node=shutdown node=%s starts=%d sent, not confirmed correlationIds=%s",
                node,
                self._names.count,
                self._names,
            )
        unknown = self._unknown()
        if self._last is not None and not self._last.over:
            unknown.append(self._last.correlation_id)  # fermion may have spoken during its send, which the stop makes fail
            self._last.over = True
        self._tell(unknown, may_have_started=True)
        left = [s for s in self.waiting if s not in self._given_up]
        self._given_up.update(left)
        told = set(unknown)
        self._tell((s.correlation_id for s in left if s.correlation_id not in told), may_have_started=False)
        self._forget()

    def _forget(self) -> None:
        """The connection ended."""
        self._failed = {}
        self._recent = OrderedDict()
        self._follow_no_more()

    def _follow_no_more(self) -> None:
        self._followed = []
        self._sent = []
        self._names = _Names()
        self._beyond = _Names()


@dataclass(frozen=True, slots=True, eq=False)
class _Running:
    """A task running here: its handler and its context. Compared by identity (``eq=False``): two deliveries of one step without
    ``task_id`` hold equal fields, and only its own registration may be removed at its end."""

    handler: SkillHandler
    context: TaskContext


class FermionNode:
    """A Python process as a fermion node. Call :meth:`run` in a task; :meth:`stop` ends it.

    ``queue_size`` (100): ``start`` frames kept during an outage, and those kept in case fermion refuses the connection they
    were sent on. ``config`` (:class:`FermionClientConfig`): the result queue's bounds, the send timeout and the gluonify-matrix
    bundle version announced in :class:`Hello` (when absent or blank, the environment variable
    ``GLUONIFY_FERMION_CLIENT_MATRIX``, :data:`ENV_MATRIX`, read at construction; neither: nothing announced). Only a release
    version ``x.y.z`` is announced, in its canonical form; an unfiltered placeholder or another value is announced as nothing,
    with one log line that says why."""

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
        # from ``url``: one cut at a ? or # inside its password keeps a piece of it, and no @
        told = re.split("[?#]", _without_user(url).rpartition("://")[2])[0].rstrip("/")
        self._shown_url = f"{self.url.partition('://')[0]}://{told}{_node_path(app_id, node_id)}"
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
        self._send_timeout = settings.send_timeout
        self._progress_timeout = min(settings.send_timeout, _PROGRESS_TIMEOUT)
        self._connect = connector
        self._starts = _StartOutbox(queue_size)
        self._ws: Any = None
        self._lock = asyncio.Lock()
        self._running: dict[str, _Running] = {}
        self._tasks: set[asyncio.Task[None]] = set()
        self._telling: set[asyncio.Task[None]] = set()
        self._stop = asyncio.Event()
        self._results = _ResultOutbox(
            lambda: self._ws, self._stop.is_set, settings.result_queue_size, settings.result_queue_bytes, settings.send_timeout
        )
        self._ending: _Ending | None = None
        self._on_done: Callable[[str, dict[str, Any]], Any] | None = None
        self._on_error: Callable[[str | None, str | None], Any] | None = None
        self._on_start_unknown: Callable[[Sequence[str], bool], Any] | None = None
        self.sessions = 0

    def __repr__(self) -> str:
        return f"FermionNode(url={self._shown_url!r}, skills={sorted(self._handlers)})"

    @property
    def connected(self) -> bool:
        return self._ws is not None

    @property
    def pending_count(self) -> int:
        """The starts that wait to be sent. One given to the network is not counted, although it waits again if fermion then says
        that it refused the connection."""
        return len(self._starts.waiting)

    @property
    def queued_result_count(self) -> int:
        """The task results to send: those of the tasks that ended while the node was disconnected, those whose send failed or was
        given up, and those held back behind a long result. A long result sent and not confirmed yet is not counted."""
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

    def on_start_unknown(self, callback: Callable[[Sequence[str], bool], Any] | None) -> None:
        """Callback (correlation ids, may have started) of the submitted workflows of which fermion will say nothing more that
        this node can rely on; a function or a coroutine function, ``None`` takes it away.

        Called once per batch, each id once in it, when a connection has ended or the node stops, never while the connection
        lives. With ``True``, the starts were given to the network and nothing says that they arrived (look for their executions
        before submitting them again): those sent since fermion's last word or in the last 55 s (see the README), and those
        whose send failed.
        With ``False``, they did not start (the node stopped while they waited, or fermion refused their connection and more had
        been sent than are kept). Never for a start that fermion answered for, that the node sends again itself, or that
        :meth:`start_workflow` refused.

        What it raises is logged and goes no further. The node waits for it before it reconnects, and :meth:`stop`
        for 5 s at most, then cancels it (a plain function cannot be) and tells no other batch: keep it short."""
        self._on_start_unknown = callback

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
        Once :meth:`stop` is called it raises :class:`FermionStoppedError`, and the start is neither sent nor queued.

        A start that cannot be written is refused at once and never queued: ``ValueError`` for a text that holds half of a
        surrogate pair (it has no UTF-8 form), ``TypeError`` for a value that is not JSON. So is one without a ``correlation_id``
        (``ValueError``): fermion could only answer it by an error that names no execution, which ends the connection.

        The frame is written here, once: a payload changed afterwards changes nothing. Once given to the network it is sent again
        only if fermion says that it refused the connection; lost otherwise, it is named by a warning (``start-unknown``) and
        given to :meth:`on_start_unknown`, also when this method raised nothing."""
        if not correlation_id:
            raise ValueError("a start needs a correlation_id")
        text = _written(Start(workflow, correlation_id, global_transaction_id, dict(payload or {}), organization))
        start = _WrittenStart(correlation_id, text)
        self._refuse_once_stopped(start)
        async with self._lock:
            ws = self._ws
            if ws is not None and not self._starts.waiting and await self._submit_now(ws, start):
                return
            self._refuse_once_stopped(start)
            if self._starts.full:
                raise FermionQueueFullError(f"fermion is unreachable and {len(self._starts.waiting)} start frames already wait")
            self._starts.queue(start)

    def _refuse_once_stopped(self, start: _WrittenStart) -> None:
        if self._stop.is_set():
            name = _logged(start.correlation_id, _ID_LENGTH)
            raise FermionStoppedError(f"the start of {name} was not sent: the node is stopped")

    async def _submit_now(self, ws: Any, start: _WrittenStart) -> bool:
        """Sends a start on the connection held now; false when it is certain that it did not leave whole."""
        try:
            await self._send_start(ws, start)
        except Exception as e:
            if start.handed or not self._stop.is_set():
                told, name = _told(e, self.url, self._shown_url), _logged(start.correlation_id, _ID_LENGTH)
                fate = "may have left, not queued" if start.handed else "queued"
                log.warning("fermion-node=send correlationId=%s error=%s, %s", name, told, fate)
            return start.handed
        return True

    async def _replay_starts(self, ws: Any) -> None:
        """Sends the queued starts, oldest first, each one once; a failure leaves the rest queued. Under the node's lock."""
        for start in tuple(self._starts.waiting):
            if self._stop.is_set():
                return  # the application is told that they did not start
            if start in self._starts.waiting:  # fermion may have answered for it meanwhile
                await self._send_start(ws, start)  # which takes it out

    async def _follow_starts(self, ws: Any) -> None:
        """Sends, for as long as the connection lives, the starts it did not take at once: their turn did not come behind a long
        message, or a long one had not left whole."""
        pause = _START_RETRY
        while True:
            await self._starts.queued.wait()
            self._starts.queued.clear()
            try:
                await _finish(ws)  # outside the lock; a long start given up has then left whole, or the connection is lost
                async with self._lock:
                    await self._replay_starts(ws)
            except Exception as e:
                log.debug("fermion-node=start follow error=%s", _told(e, self.url, self._shown_url))
                await asyncio.sleep(pause)
                pause = _longer(pause)
                self._starts.queued.set()
            else:
                pause = _START_RETRY

    async def _send_start(self, ws: Any, start: _WrittenStart) -> None:
        """Sends a start, bounded, and notes when its last byte is given to the connection: from there on it may have arrived,
        even when this fails. No ping confirms it: fermion answers nothing for a start it took."""
        whole = False
        self._starts.sending(start)
        try:
            async with asyncio.timeout(self._send_timeout):
                await _finish(ws)  # its turn: a frame is written as soon as its send begins
                self._refuse_once_stopped(start)
                _trace("out", start.frame, start)
                send_whole = getattr(ws, "send_whole", None) if start.long and hasattr(ws, "finish") else None
                if send_whole is not None:
                    await send_whole(start.frame, lambda: self._starts.handed(start))
                else:
                    if getattr(ws, "is_open", True):  # one that does not say it may have written the start before it raised
                        self._starts.handed(start)
                    await ws.send(start.frame)
                    self._starts.handed(start)
            whole = True
        finally:
            if whole:
                self._starts.left()
            else:  # cancelled included
                self._starts.failed()
            if start.long:
                self._results.other_long_sent()

    async def _send_noting(self, ws: Any, msg: FermionMsg, bound: float) -> None:
        """Sends a heartbeat or an event; a long one is noted: a close that follows may be its own."""
        frame = to_json(msg)
        try:
            async with asyncio.timeout(bound):
                await _write(ws, frame, msg)
        finally:
            if len(frame.encode()) > _FRAGMENT_BYTES:
                self._results.other_long_sent()

    async def stop(self) -> None:
        """Ends :meth:`run`: closes the connection first (a long message being sent has 4 s to leave; a send stalled on the
        connection then fails at once), then cancels the running tasks. A result produced meanwhile is still sent while the
        connection is open, and dropped with a warning otherwise. :meth:`on_start_unknown` is told of the starts left."""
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
        if self._ending is _Ending.NEVER_SIGNED_IN:
            self._starts.refused()  # the connection ended just before: none of its starts was applied
        if self._starts.waiting:
            log.warning("fermion-node=shutdown node=%s pending=%d not submitted", node, len(self._starts.waiting))
        self._starts.stopped(node)
        await self._tell_starts_at_stop(node)
        if self._results.waiting:
            log.warning("fermion-node=shutdown node=%s results=%d not delivered", node, self._results.waiting)
        if self._results.unsettled:
            log.warning("fermion-node=shutdown node=%s results=%d sent, not confirmed", node, self._results.unsettled)

    async def run(self) -> None:
        """Connects, serves, reconnects every ``reconnect_interval`` seconds, until :meth:`stop`."""
        while not self._stop.is_set():
            ws = None
            self._ending = None
            try:
                async with self._connect(self.url) as ws:
                    await self._session(ws)
            except Exception as e:
                log.warning("fermion-node=connect url=%s error=%s", self._shown_url, _told(e, self.url, self._shown_url))
            finally:
                self._ws = None
            if self._stop.is_set():
                break
            if ws is not None:
                await self._read_last_word(ws)
                await self._settle_starts()
                await self._tell_starts()
                await self._results.ended(self._ending, bool(getattr(ws, "closed_by_peer", False)))
            try:
                await asyncio.wait_for(self._stop.wait(), self._reconnect)
            except TimeoutError:
                continue

    async def _settle_starts(self) -> None:
        """What becomes of the starts sent on the connection that ended, as fermion's README § 5 asks."""
        async with self._lock:  # a send that was under way has failed
            if self._ending is _Ending.NEVER_SIGNED_IN:
                self._starts.refused()
            else:
                self._starts.lost()

    async def _tell_starts(self) -> None:
        """Tells the application of the starts whose outcome is not known. Never under the lock: it may submit others."""
        while (batch := self._starts.next_untold()) is not None:  # one at a time: a stop that is cut leaves the others
            await _call(self._on_start_unknown, *batch)

    async def _tell_starts_at_stop(self, node: str) -> None:
        """The same, for :data:`_TELL_AT_STOP` at most whatever the callback does of its cancellation: it runs in a task of its
        own, which is not waited for any longer."""
        deadline, cut = _now() + _TELL_AT_STOP, False
        while (left := deadline - _now()) > 0 and (batch := self._starts.next_untold()) is not None:
            telling = asyncio.create_task(_call(self._on_start_unknown, *batch))
            self._telling.add(telling)
            telling.add_done_callback(self._telling.discard)
            try:
                _, late = await asyncio.wait({telling}, timeout=left)
            finally:
                telling.cancel()  # also when the stop itself is cut; nothing for one that ended
            cut = bool(late)
        if cut or self._starts.untold:
            log.warning(
                "fermion-node=shutdown node=%s start-unknown batches=%d not told: the callback took more than %s s",
                node,
                self._starts.untold,
                _TELL_AT_STOP,
            )

    async def _session(self, ws: Any) -> None:
        """``auth`` and ``hello``, then, in this order, the results that waited, the queued starts, one heartbeat per task still
        running (so that fermion keeps those tasks here) and a result on which a connection was already lost; every send bounded,
        a failure ends the session and leaves the rest queued. Then fermion's frames, until the connection ends."""
        token = self._token()
        if not token:
            raise RuntimeError("no fermion token")
        async with self._lock:
            self._starts.window = _noticed_after(ws)
            await self._send_on(ws, Auth(token))
            await self._send_on(ws, self.hello())
            if self._stop.is_set():
                return  # the stop did not see this connection, and has said what was left
            self._ws = ws
            self.sessions += 1
            log.info("fermion-node=connected url=%s", self._shown_url)
            await self._results.replay(ws)
            await self._replay_starts(ws)
            # the heartbeats are built before the first send: a task that ends during one leaves the running set meanwhile
            beats = [Progress.of(running.context.command) for running in self._running.values()]
            for beat in beats:
                await self._send_on(ws, beat)
            await self._results.replay_suspects(ws)
        followers = [asyncio.create_task(self._results.follow(ws)), asyncio.create_task(self._follow_starts(ws))]
        try:
            async for raw in ws:
                await self._receive(raw, ws)
                if self._ending is not None:
                    return  # an older fermion, or a refused start, may leave the connection open: the node closes it
        finally:
            for follower in followers:
                follower.cancel()

    async def _read_last_word(self, ws: Any) -> None:
        """Looks, in the frames that came before the connection ended and were not read (a send failed first), for whether fermion
        spoke and why it ended the connection. The commands among them are left: fermion sends them again."""
        if self._ending is not None:
            return
        try:
            async with asyncio.timeout(_UNREAD_TIMEOUT):
                async for raw in ws:
                    await self._heed(raw)
                    if self._ending is not None:
                        return
        except Exception as e:
            log.debug("fermion-node=unread error=%s", e)

    async def _heed(self, raw: str | bytes) -> FermionMsg | None:
        """Reads a frame, and what it says of the connection; ``None`` for one not understood and for the ``error`` without
        ``correlationId`` that ends the connection."""
        try:
            msg = from_json(raw)
        except FermionProtocolError as e:
            log.warning("fermion-node=frame error=%s", e)
            return None
        _trace("in", raw, msg)
        if isinstance(msg, Error) and not msg.correlation_id:
            self._ending = _Ending.of(raw)
            log.warning("fermion-node=ended by=fermion signedIn=%s message=%s", self._ending.name, msg.message)
            await _call(self._on_error, msg.correlation_id, msg.message)
            return None
        self._results.accept()
        if isinstance(msg, Command | Done | Error) and msg.correlation_id:
            self._starts.heard(msg.correlation_id)
        return msg

    async def _receive(self, raw: str | bytes, ws: Any) -> None:
        msg = await self._heed(raw)
        match msg:
            case None:
                return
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
        result queue, see :class:`_ResultOutbox`."""
        await self._results.send(result)

    async def _send_progress(self, msg: FermionMsg) -> bool:
        """Sends a heartbeat or an event on the connection held now, bounded; never queued (after a reconnection each running task
        beats once right after the ``hello``): false when the node is disconnected or the send failed."""
        ws = self._ws
        if ws is None:
            return False
        try:
            await self._send_noting(ws, msg, self._progress_timeout)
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
        """Sends ``msg`` on ``ws``, not always the connection held now, bounded by ``send_timeout``."""
        async with asyncio.timeout(self._send_timeout):
            await _write(ws, to_json(msg), msg)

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
        self._results.runs_again(command.task_id)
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
    "FermionStoppedError",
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
