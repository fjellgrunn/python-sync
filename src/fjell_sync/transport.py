"""Opt-in direct pulls for read-1 replicas, one bounded frame per TLS connection.

The host configures endpoints, mutual TLS, permitted readers and trusted
publishers. Neither network messages nor model inputs can assign authority.
"""

import hashlib
import ipaddress
import re
import socket
import ssl
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from fjell_schema import Record

from . import SyncError
from .build import VIEW, _dump, _load, _revision
from .peer import PROFILE, Replica, _allowed, _authorized, _digest, _project, _valid

_FORMAT = "fjell.peer/read-1"
_MAX_FRAME = 128 * 1024
_MAX_OWNERS = 8
_DEADLINE = 5
_HASH = re.compile(r"[0-9a-f]{64}")
_CURSOR = re.compile(r"[A-Za-z0-9_-]{32}")


def fingerprint(certificate: str | Path) -> str:
    """Pin one host-provisioned PEM leaf certificate. Never accept a caller's pin."""
    der = ssl.PEM_cert_to_DER_cert(Path(certificate).read_text("ascii"))
    return hashlib.sha256(der).hexdigest()


@dataclass(frozen=True)
class Source:
    """Host-selected remote peer and the exact partitions it may attest."""

    address: tuple[str, int]
    hostname: str
    pin: str
    issuers: tuple[str, ...]
    authorize: Callable[[], bool]
    ids: bool = False

    def _check(self, replica: Replica, detail: str) -> None:
        _allowed(
            _authorized(self.authorize)
            and (detail != "ids" or self.ids is True)
            and isinstance(self.issuers, tuple)
            and self.issuers
            and all(owner in replica._owners for owner in self.issuers)
            and len(self.issuers) == len(set(self.issuers))
        )
        _valid(self.hostname and _HASH.fullmatch(self.pin))
        ipaddress.ip_address(self.address[0])


@dataclass(frozen=True)
class Offer:
    """Publish a scoped replica to one authenticated peer, count-only by default."""

    replica: Replica
    ids: bool = False


@dataclass(frozen=True)
class Transfer:
    """Committed rows and framed bytes, excluding TLS overhead."""

    received: int
    sent_bytes: int
    received_bytes: int
    next: str | None


def _bounded(sock: ssl.SSLSocket | socket.socket, deadline: float) -> None:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError
    sock.settimeout(remaining)


def _take(sock: ssl.SSLSocket, size: int, deadline: float) -> bytes:
    data = bytearray()
    while len(data) < size:
        _bounded(sock, deadline)
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise ConnectionError("interrupted frame")
        data.extend(chunk)
    return bytes(data)


def _receive(sock: ssl.SSLSocket, deadline: float) -> tuple[Record, int]:
    size = int.from_bytes(_take(sock, 4, deadline), "big")
    _valid(0 < size <= _MAX_FRAME)
    return _load(_take(sock, size, deadline)), size + 4


def _send(sock: ssl.SSLSocket, frame: Record, deadline: float) -> int:
    data = _dump(frame).encode()
    _valid(len(data) <= _MAX_FRAME)
    _bounded(sock, deadline)
    sock.sendall(len(data).to_bytes(4, "big") + data)
    return len(data) + 4


def _pin(sock: ssl.SSLSocket) -> str:
    certificate = sock.getpeercert(binary_form=True)
    if not certificate:
        raise SyncError("DENIED")
    return hashlib.sha256(certificate).hexdigest()


def _known(heads: Record, binding: Record) -> Record:
    """A detail also supplies its summary. Never advertise hidden partitions."""
    have: Record = {}
    for owner, target in binding["required"].items():
        row = heads.get(owner)
        if row is None:
            continue
        hashes = [_digest(_project(row, False))]
        if binding["detail"] == "ids" and row["rev"] == target and "ids" in row:
            hashes.append(_digest(row))
        have[owner] = {"rev": row["rev"], "hashes": hashes, "disputed": "disputed" in row}
    return have


def _missing(known: Record, row: Record) -> bool:
    prior = known.get(row["shard"])
    if prior is None or prior["rev"] < row["rev"]:
        return True
    return (
        prior["rev"] == row["rev"]
        and not prior["disputed"]
        and _digest(row) not in prior["hashes"]
    )


def _validate_request(request: Record, offer: Offer) -> Record:
    _valid(
        request.keys() == {"format", "binding", "known", "limit", "cursor"}
        and request["format"] == _FORMAT
        and type(request["limit"]) is int
        and 1 <= request["limit"] <= _MAX_OWNERS
    )
    asked = request["binding"]
    _valid(
        isinstance(asked, dict)
        and asked.keys() == {"profile", "view", "scope", "required", "detail"}
        and asked["profile"] == PROFILE
    )
    _allowed(asked["detail"] != "ids" or offer.ids is True)
    binding = offer.replica._binding(
        asked["view"], asked["scope"], asked["required"], asked["detail"]
    )
    known = request["known"]
    _valid(isinstance(known, dict) and known.keys() <= binding["required"].keys())
    for item in known.values():
        _valid(
            isinstance(item, dict)
            and item.keys() == {"rev", "hashes", "disputed"}
            and _revision(item["rev"])
            and type(item["disputed"]) is bool
            and isinstance(item["hashes"], list)
            and 1 <= len(item["hashes"]) <= 2
            and all(isinstance(h, str) and _HASH.fullmatch(h) for h in item["hashes"])
        )
    return binding


def _response(offer: Offer, reader: str, request: Record) -> Record:
    binding = _validate_request(request, offer)
    replica = offer.replica
    required = binding["required"]
    with replica._transaction() as state:
        replica._check_floor(state, required)
        # The client advances its known vector, not an offset. A changed cut,
        # grant, identity or source generation requires a fresh comparison.
        # Only the visible projection can invalidate an exchange cursor.
        # Adding detail at the same revision is invisible to a count reader.
        visible = [
            _project(row, binding["detail"] == "ids" and required[owner] == row["rev"])
            for owner, row in sorted(state["heads"].items())
        ]
        generation = _digest([_FORMAT, reader, binding, request["limit"], visible])
        if request["cursor"] is not None:
            replica._resume(request["cursor"], generation)
        batch: list[Record] = []
        response = {"format": _FORMAT, "binding": binding, "batch": batch, "next": None}
        size = len(_dump(response)) + 64
        for projected in visible:
            if not _missing(request["known"], projected):
                continue
            size += len(_dump(projected)) + 1
            if len(batch) == request["limit"] or size > _MAX_FRAME:
                _valid(batch)
                response["next"] = replica._cursor(generation, 0)
                break
            batch.append(projected)
        replica._check_live()
        return response


def _apply(replica: Replica, source: Source, request: Record, reply: Record) -> None:
    binding = request["binding"]
    source._check(replica, binding["detail"])
    if reply == {"error": "stale-cursor"}:
        raise SyncError("STALE_CURSOR")
    _allowed(
        reply.keys() == {"format", "binding", "batch", "next"}
        and reply["format"] == _FORMAT
        and reply["binding"] == binding
        and _dump(reply["binding"]) == _dump(binding)
    )
    batch = reply["batch"]
    cursor = reply["next"]
    _valid(
        isinstance(batch, list)
        and len(batch) <= request["limit"]
        and (
            cursor is None or (batch and isinstance(cursor, str) and _CURSOR.fullmatch(cursor))
        )
    )
    owners = []
    for row in batch:
        _valid(isinstance(row, dict) and isinstance(row.get("shard"), str))
        owner = row["shard"]
        _allowed(owner in source.issuers)
        _valid("ids" not in row or row.get("rev") == binding["required"][owner])
        owners.append(owner)
    _valid(owners == sorted(set(owners)))
    replica._ingest(source.issuers, batch, forwarded=True, ids=binding["detail"] == "ids")


def _resolve(lookup: Callable[[str], Offer | None], reader: str) -> Offer:
    try:
        offer = lookup(reader)
    except Exception:
        raise SyncError("DENIED") from None
    if not isinstance(offer, Offer):
        raise SyncError("DENIED")
    return offer


class Channel:
    """TLS 1.3 mutual authentication with a private trust root and peer pins."""

    def __init__(self, ca: str | Path, certificate: str | Path, key: str | Path):
        self._server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        self._client = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        for context in (self._server, self._client):
            context.minimum_version = ssl.TLSVersion.TLSv1_3
            context.verify_mode = ssl.CERT_REQUIRED
            context.load_verify_locations(cafile=str(ca))
            context.load_cert_chain(certificate, key, password=b"")
        self._server.num_tickets = 0

    def serve_once(
        self, listener: socket.socket, lookup: Callable[[str], Offer | None]
    ) -> bool:
        """Accept one connection. Resolve the certificate fingerprint on every pull.

        The host owns listener policy, shutdown, rate limits and scheduling.
        A disconnect, malformed request or denial receives no application data.
        """
        connection, _ = listener.accept()
        deadline = time.monotonic() + _DEADLINE
        with connection:
            try:
                connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                _bounded(connection, deadline)
                with self._server.wrap_socket(connection, server_side=True) as sock:
                    try:
                        reader = _pin(sock)
                        request, _ = _receive(sock, deadline)
                        offer = _resolve(lookup, reader)
                        try:
                            reply = _response(offer, reader, request)
                        except SyncError as error:
                            if error.code != "STALE_CURSOR":
                                raise
                            reply = {"error": "stale-cursor"}
                        # Revocation or changing the grant during preparation
                        # suppresses even the presence of a stale cursor.
                        offer.replica._check_live()
                        current = _resolve(lookup, reader)
                        _allowed(current.replica is offer.replica and current.ids is offer.ids)
                    except SyncError:
                        reply = {"error": "denied"}
                    _send(sock, reply, deadline)
                    return "error" not in reply
            except OSError:
                return False

    def pull(
        self,
        replica: Replica,
        source: Source,
        required: Record,
        detail: str,
        *,
        limit: int = _MAX_OWNERS,
        cursor: str | None = None,
    ) -> Transfer:
        """Fetch and atomically merge at most one bounded batch. No automatic retries."""
        source._check(replica, detail)
        _valid(type(limit) is int and 1 <= limit <= _MAX_OWNERS)
        binding = replica._binding(VIEW, replica._scope, required, detail)
        with replica._transaction() as state:
            replica._check_floor(state, binding["required"])
            binding["required"] = {k: binding["required"][k] for k in source.issuers}
            known = _known(state["heads"], binding)
        request = {
            "format": _FORMAT,
            "binding": binding,
            "known": known,
            "limit": limit,
            "cursor": cursor,
        }
        deadline = time.monotonic() + _DEADLINE
        with socket.create_connection(source.address, timeout=_DEADLINE) as connection:
            connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            _bounded(connection, deadline)
            with self._client.wrap_socket(connection, server_hostname=source.hostname) as sock:
                _allowed(_pin(sock) == source.pin)
                source._check(replica, detail)
                replica._check_live()
                sent = _send(sock, request, deadline)
                reply, received = _receive(sock, deadline)
        _apply(replica, source, request, reply)
        return Transfer(len(reply["batch"]), sent, received, reply["next"])
