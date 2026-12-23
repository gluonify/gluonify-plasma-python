"""The HTTP read of Charm's JWKS against a local server, over HTTP and TLS: deadline, size, status, redirects."""

from __future__ import annotations

import datetime
import ipaddress
import json
import socket
import ssl
import threading
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

from gluonify import charm, tls

BODY = b'{"keys": []}'
HEAD = b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n" % len(BODY)

Reply = Callable[["Server", socket.socket], None]


class Server:
    """Answers each connection with ``reply`` on 127.0.0.1; ``stop`` ends the replies that drip."""

    def __init__(self, reply: Reply, context: ssl.SSLContext | None) -> None:
        self.reply = reply
        self.context = context
        self.stop = threading.Event()
        self.requests: list[bytes] = []
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.url = f"{'https' if context else 'http'}://127.0.0.1:{self.listener.getsockname()[1]}"
        self.thread = threading.Thread(target=self._serve)
        self.thread.start()

    def _serve(self) -> None:
        while not self.stop.is_set():
            try:
                raw, _ = self.listener.accept()
            except OSError:
                return
            with raw:
                raw.settimeout(10)
                try:
                    self._answer(raw)
                except OSError:
                    continue  # the client gave up: what these tests expect

    def _answer(self, raw: socket.socket) -> None:
        if self.context is None:
            self.requests.append(raw.recv(65536))
            self.reply(self, raw)
            return
        with self.context.wrap_socket(raw, server_side=True) as connection:
            self.requests.append(connection.recv(65536))
            self.reply(self, connection)

    def drip(self, connection: socket.socket, data: bytes) -> None:
        """One byte every 50 ms: never a pause long enough for a timeout per operation."""
        for i in range(len(data)):
            connection.sendall(data[i : i + 1])
            if self.stop.wait(0.05):
                return

    def close(self) -> None:
        self.stop.set()
        with socket.socket() as wake:  # accept() returns, whatever the platform
            wake.settimeout(1)
            wake.connect_ex(self.listener.getsockname())
        self.thread.join(30)
        self.listener.close()


@pytest.fixture(scope="module")
def certificate(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """A throw-away self-signed certificate for 127.0.0.1 and its key, in one PEM of the test's temporary folder."""
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "charm.test")])
    now = datetime.datetime.now(datetime.UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(hours=1))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(x509.SubjectAlternativeName([x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]), critical=False)
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(key, hashes.SHA256())
    )
    pem = tmp_path_factory.mktemp("tls") / "charm.pem"
    pem.touch(0o600)
    pem.write_bytes(
        cert.public_bytes(serialization.Encoding.PEM)
        + key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
    )
    return pem


@pytest.fixture(params=["http", "https"])
def serve(
    request: pytest.FixtureRequest, certificate: Path, monkeypatch: pytest.MonkeyPatch
) -> Iterator[Callable[[Reply], Server]]:
    context: ssl.SSLContext | None = None
    if request.param == "https":
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(certificate)
        monkeypatch.setenv(tls.CA_FILE_ENV, str(certificate))
    servers: list[Server] = []

    def start(reply: Reply) -> Server:
        servers.append(Server(reply, context))
        return servers[-1]

    yield start
    for s in servers:
        s.close()


def test_the_document_is_read(serve: Callable[[Reply], Server]) -> None:
    server = serve(lambda _, c: c.sendall(HEAD + BODY))
    assert charm._http_fetch(server.url + "/realms/gluonify/certs?a=b") == {"keys": []}
    request = server.requests[0]
    assert request.startswith(b"GET /realms/gluonify/certs?a=b HTTP/1.1\r\n")
    assert b"\r\nHost: 127.0.0.1:" in request
    assert b"\r\nAccept: application/json\r\n" in request


def test_a_chunked_document_is_read(serve: Callable[[Reply], Server]) -> None:
    server = serve(
        lambda _, c: c.sendall(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nc\r\n" + BODY + b"\r\n0\r\n\r\n")
    )
    assert charm._http_fetch(server.url) == {"keys": []}


@pytest.mark.parametrize("part", ["headers", "body"])
def test_a_dripping_answer_is_cut_at_the_deadline(
    serve: Callable[[Reply], Server], part: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(charm, "_FETCH_SECONDS", 0.3, raising=False)

    def reply(server: Server, connection: socket.socket) -> None:
        if part == "body":
            connection.sendall(HEAD)
            server.drip(connection, BODY)
        else:
            server.drip(connection, HEAD)
            connection.sendall(BODY)

    server = serve(reply)
    with pytest.raises(TimeoutError):
        charm._http_fetch(server.url)


def test_a_silent_server_is_cut_at_the_deadline(certificate: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The TLS handshake is under the deadline too: this server accepts the connection and never answers."""
    monkeypatch.setenv(tls.CA_FILE_ENV, str(certificate))
    monkeypatch.setattr(charm, "_FETCH_SECONDS", 0.2, raising=False)
    with socket.create_server(("127.0.0.1", 0)) as listener:
        url = f"https://127.0.0.1:{listener.getsockname()[1]}/certs"
        with pytest.raises(TimeoutError):
            charm._http_fetch(url)


def test_no_operation_starts_after_the_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(charm, "_FETCH_SECONDS", 0.0, raising=False)
    with socket.create_server(("127.0.0.1", 0)) as listener:
        url = f"http://127.0.0.1:{listener.getsockname()[1]}/certs"
        with pytest.raises(TimeoutError, match="the deadline of the read is over"):
            charm._http_fetch(url)


def test_an_answer_over_the_size_limit_is_refused(serve: Callable[[Reply], Server], monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(charm, "_FETCH_MAX_BYTES", 1000, raising=False)
    big = json.dumps({"keys": [], "pad": "x" * 1000}).encode()
    server = serve(lambda _, c: c.sendall(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n" + big))
    with pytest.raises(ValueError, match="larger than 1000 bytes"):
        charm._http_fetch(server.url)


def test_a_redirect_is_not_followed(serve: Callable[[Reply], Server]) -> None:
    def reply(server: Server, connection: socket.socket) -> None:
        if len(server.requests) == 1:
            connection.sendall(b"HTTP/1.1 302 Found\r\nLocation: " + server.url.encode() + b"/other\r\nContent-Length: 0\r\n\r\n")
        else:
            connection.sendall(HEAD + BODY)

    server = serve(reply)
    with pytest.raises(OSError, match="302"):
        charm._http_fetch(server.url)
    assert len(server.requests) == 1


def test_an_error_status_is_a_failure(serve: Callable[[Reply], Server]) -> None:
    server = serve(lambda _, c: c.sendall(b"HTTP/1.1 404 Not Found\r\nContent-Length: 2\r\n\r\n{}"))
    with pytest.raises(OSError, match="404"):
        charm._http_fetch(server.url)


def test_an_untrusted_certificate_is_refused(certificate: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(tls.CA_FILE_ENV, raising=False)
    monkeypatch.delenv(tls.CA_FILE_ALIAS_ENV, raising=False)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(certificate)
    server = Server(lambda _, c: c.sendall(HEAD + BODY), context)
    try:
        with pytest.raises(ssl.SSLCertVerificationError):
            charm._http_fetch(server.url)
        assert server.requests == []
    finally:
        server.close()


def test_a_refused_connection_is_a_failure() -> None:
    with socket.create_server(("127.0.0.1", 0)) as listener:
        port: Any = listener.getsockname()[1]
    with pytest.raises(ConnectionRefusedError):
        charm._http_fetch(f"http://127.0.0.1:{port}/certs")
