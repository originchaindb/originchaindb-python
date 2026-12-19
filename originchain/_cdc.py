"""Multi-Model Change Data Capture (CDC) & Real-Time Streaming namespaces.

Hangs off :class:`OriginChain` as ``client.cdc`` and :class:`AsyncOriginChain`
as ``async_client.cdc`` with 1:1 synchronous and asynchronous method parity.

Supports:
- Durable server-tracked replication slots (``create_slot``, ``list_slots``,
  ``get_slot``, ``ack_slot``, ``delete_slot``)
- Consistent paginated multi-model initial snapshots (``snapshot``,
  ``iter_snapshot``)
- Batch cursor polling & ``wait_ms`` long-polling (``changes``)
- Real-time Server-Sent Events streaming with ``Last-Event-ID`` resume and
  unbounded read lifetime (``stream``)
"""

# mypy: disable-error-code="no-any-return"

from __future__ import annotations

import asyncio
import inspect
import json as _json
import time as _time
from dataclasses import dataclass
from typing import (
    TYPE_CHECKING,
    Any,
    AsyncIterator,
    Callable,
    Iterator,
    Literal,
    Mapping,
    Optional,
    Sequence,
)
from urllib.parse import urlsplit

import httpx

from . import _connect
from . import _diagnostics as _diag
from ._paths import segment
from .errors import OCError, OCProtocolError, OCValidationError
from .integration import OCCredentialError, observe

if TYPE_CHECKING:
    from .async_client import AsyncOriginChain
    from .client import OriginChain

CdcModel = Literal["sql", "vector", "graph", "fulltext", "ddl"]
CdcOp = Literal["insert", "upsert", "delete", "create", "drop", "snapshot"]

VALID_CDC_MODELS: frozenset[str] = frozenset({"sql", "vector", "graph", "fulltext", "ddl"})


class CdcCursorExpiredError(OCError):
    """410 Gone (``cdc_cursor_expired``): requested WAL segment has been trimmed.

    ``earliest_cursor``, when present, carries the engine's ``@<hex_lsn>``
    recovery watermark or callers can run a fresh ``cdc.snapshot()`` before
    resuming live tailing.
    """

    def __init__(
        self,
        message: str,
        *,
        status: Optional[int] = 410,
        body: Any = None,
        earliest_cursor: Optional[str] = None,
    ) -> None:
        super().__init__(message, status=status, body=body)
        self.earliest_cursor = earliest_cursor


@dataclass(frozen=True)
class CdcEvent:
    """One atomic, tenant-scoped multi-model Change Data Capture event."""

    cursor: str
    lsn: int
    op_index: int
    ts_micros: int
    model: str
    op: str
    collection: str
    record_id: Any
    payload: Optional[dict[str, Any]] = None
    tx_id: Optional[str] = None


@dataclass(frozen=True)
class CdcFilterConfig:
    """Filter and payload projection rules persisted on a replication slot."""

    models: list[str]
    collections: list[str]
    include_embeddings: bool
    include_system_fields: bool


@dataclass(frozen=True)
class CdcSlotStatus:
    """Durable replication slot state enriched with live WAL lag metrics."""

    name: str
    confirmed_cursor: str
    confirmed_lsn: int
    restart_lsn: int
    snapshot_pending: bool
    filter: CdcFilterConfig
    created_unix_ms: int
    updated_unix_ms: int
    head_lsn: int
    lag_segments: int
    lag_bytes_approx: int


@dataclass(frozen=True)
class CdcPollBatch:
    """Batch cursor poll response from ``GET /cdc/changes``."""

    events: list[CdcEvent]
    next_cursor: str
    head_lsn: int
    head_cursor: str
    has_more: bool


@dataclass(frozen=True)
class CdcSnapshotPage:
    """One consistent page of ``POST /cdc/snapshot`` plus WAL handoff watermark."""

    events: list[CdcEvent]
    watermark_lsn: int
    watermark_cursor: str
    done: bool
    next_page_token: Optional[str] = None


def _validate_models(models: Optional[Sequence[str]]) -> Optional[list[str]]:
    if models is None:
        return None
    if isinstance(models, (str, bytes)):
        raise OCValidationError(
            "models must be a sequence of model names (e.g. ['sql', 'vector']), not a bare string"
        )
    out: list[str] = []
    for item in models:
        if not isinstance(item, str) or item not in VALID_CDC_MODELS:
            raise OCValidationError(
                f"invalid CDC model {item!r}; expected one of: sql, vector, graph, fulltext, ddl"
            )
        out.append(item)
    return out


def _validate_collections(collections: Optional[Sequence[str]]) -> Optional[list[str]]:
    if collections is None:
        return None
    if isinstance(collections, (str, bytes)):
        raise OCValidationError(
            "collections must be a sequence of collection/schema names, not a bare string"
        )
    out: list[str] = []
    for item in collections:
        if not isinstance(item, str) or not item.strip():
            raise OCValidationError("each collection name must be a non-empty string")
        out.append(item.strip())
    return out


def _validate_positive_int(value: Optional[int], name: str) -> None:
    if value is None:
        return
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise OCValidationError(f"{name} must be a positive integer")


def _validate_non_negative_int(value: Optional[int], name: str) -> None:
    if value is None:
        return
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise OCValidationError(f"{name} must be a non-negative integer")


def _decode_event(raw: Any) -> CdcEvent:
    if not isinstance(raw, Mapping):
        raise OCProtocolError("CDC event must be a JSON object")
    cursor = raw.get("cursor")
    model = raw.get("model")
    op = raw.get("op")
    collection = raw.get("collection")
    if (
        not isinstance(cursor, str)
        or not isinstance(model, str)
        or not isinstance(op, str)
        or not isinstance(collection, str)
    ):
        raise OCProtocolError("CDC event missing required cursor/model/op/collection string fields")
    payload_raw = raw.get("payload")
    payload = dict(payload_raw) if isinstance(payload_raw, Mapping) else None
    tx_id = raw.get("tx_id")
    return CdcEvent(
        cursor=cursor,
        lsn=int(raw.get("lsn", 0)),
        op_index=int(raw.get("op_index", 0)),
        ts_micros=int(raw.get("ts_micros", 0)),
        model=model,
        op=op,
        collection=collection,
        record_id=raw.get("record_id"),
        payload=payload,
        tx_id=tx_id if isinstance(tx_id, str) else None,
    )


def _decode_slot_status(raw: Any) -> CdcSlotStatus:
    if not isinstance(raw, Mapping) or not isinstance(raw.get("name"), str):
        raise OCProtocolError("CDC slot status response must be a JSON object with 'name'")
    filt_raw = raw.get("filter")
    filt_map = filt_raw if isinstance(filt_raw, Mapping) else {}
    filt = CdcFilterConfig(
        models=[str(m) for m in (filt_map.get("models") or [])],
        collections=[str(c) for c in (filt_map.get("collections") or [])],
        include_embeddings=bool(filt_map.get("include_embeddings", False)),
        include_system_fields=bool(filt_map.get("include_system_fields", False)),
    )
    return CdcSlotStatus(
        name=str(raw["name"]),
        confirmed_cursor=str(raw.get("confirmed_cursor", "")),
        confirmed_lsn=int(raw.get("confirmed_lsn", 0)),
        restart_lsn=int(raw.get("restart_lsn", 0)),
        snapshot_pending=bool(raw.get("snapshot_pending", False)),
        filter=filt,
        created_unix_ms=int(raw.get("created_unix_ms", 0)),
        updated_unix_ms=int(raw.get("updated_unix_ms", 0)),
        head_lsn=int(raw.get("head_lsn", 0)),
        lag_segments=int(raw.get("lag_segments", 0)),
        lag_bytes_approx=int(raw.get("lag_bytes_approx", 0)),
    )


def _decode_poll_batch(raw: Any) -> CdcPollBatch:
    if not isinstance(raw, Mapping) or not isinstance(raw.get("events"), list):
        raise OCProtocolError("CDC poll batch response must contain an 'events' list")
    return CdcPollBatch(
        events=[_decode_event(item) for item in raw["events"]],
        next_cursor=str(raw.get("next_cursor", "")),
        head_lsn=int(raw.get("head_lsn", 0)),
        head_cursor=str(raw.get("head_cursor", "")),
        has_more=bool(raw.get("has_more", False)),
    )


def _decode_snapshot_page(raw: Any) -> CdcSnapshotPage:
    if not isinstance(raw, Mapping) or not isinstance(raw.get("events"), list):
        raise OCProtocolError("CDC snapshot page response must contain an 'events' list")
    next_tok = raw.get("next_page_token")
    return CdcSnapshotPage(
        events=[_decode_event(item) for item in raw["events"]],
        watermark_lsn=int(raw.get("watermark_lsn", 0)),
        watermark_cursor=str(raw.get("watermark_cursor", "")),
        done=bool(raw.get("done", False)),
        next_page_token=next_tok if isinstance(next_tok, str) else None,
    )


def _build_create_slot_body(
    name: str,
    *,
    from_cursor: Optional[str],
    snapshot: bool,
    models: Optional[Sequence[str]],
    collections: Optional[Sequence[str]],
    include_embeddings: bool,
    include_system_fields: bool,
    if_not_exists: bool,
) -> dict[str, Any]:
    if not isinstance(name, str) or not name.strip():
        raise OCValidationError("slot name must be a non-empty string")
    checked_models = _validate_models(models)
    checked_colls = _validate_collections(collections)
    body: dict[str, Any] = {
        "name": name,
        "snapshot": bool(snapshot),
        "include_embeddings": bool(include_embeddings),
        "include_system_fields": bool(include_system_fields),
        "if_not_exists": bool(if_not_exists),
    }
    if from_cursor is not None:
        body["from"] = from_cursor
    if checked_models is not None:
        body["models"] = checked_models
    if checked_colls is not None:
        body["collections"] = checked_colls
    return body


def _build_snapshot_body(
    *,
    slot: Optional[str],
    models: Optional[Sequence[str]],
    collections: Optional[Sequence[str]],
    include_embeddings: Optional[bool],
    include_system_fields: Optional[bool],
    limit: Optional[int],
    page_token: Optional[str],
) -> dict[str, Any]:
    checked_models = _validate_models(models)
    checked_colls = _validate_collections(collections)
    _validate_positive_int(limit, "limit")
    body: dict[str, Any] = {}
    if slot is not None:
        body["slot"] = slot
    if checked_models is not None:
        body["models"] = checked_models
    if checked_colls is not None:
        body["collections"] = checked_colls
    if include_embeddings is not None:
        body["include_embeddings"] = bool(include_embeddings)
    if include_system_fields is not None:
        body["include_system_fields"] = bool(include_system_fields)
    if limit is not None:
        body["limit"] = limit
    if page_token is not None:
        body["page_token"] = page_token
    return body


def _build_changes_params(
    *,
    slot: Optional[str],
    since: Optional[str],
    models: Optional[Sequence[str]],
    collections: Optional[Sequence[str]],
    include_embeddings: Optional[bool],
    include_system_fields: Optional[bool],
    limit: Optional[int],
    wait_ms: Optional[int],
    auto_ack: bool,
) -> dict[str, Any]:
    checked_models = _validate_models(models)
    checked_colls = _validate_collections(collections)
    _validate_positive_int(limit, "limit")
    _validate_non_negative_int(wait_ms, "wait_ms")
    params: dict[str, Any] = {}
    if slot is not None:
        params["slot"] = slot
    if since is not None:
        params["since"] = since
    if checked_models:
        params["models"] = ",".join(checked_models)
    if checked_colls:
        params["collections"] = ",".join(checked_colls)
    if include_embeddings is not None:
        params["include_embeddings"] = "true" if include_embeddings else "false"
    if include_system_fields is not None:
        params["include_system_fields"] = "true" if include_system_fields else "false"
    if limit is not None:
        params["limit"] = limit
    if wait_ms is not None:
        params["wait_ms"] = wait_ms
    if auto_ack:
        params["auto_ack"] = "true"
    return params


def _build_stream_params_and_headers(
    *,
    slot: Optional[str],
    since: Optional[str],
    snapshot: Optional[bool],
    models: Optional[Sequence[str]],
    collections: Optional[Sequence[str]],
    include_embeddings: Optional[bool],
    include_system_fields: Optional[bool],
    batch_size: Optional[int],
    heartbeat_ms: Optional[int],
    auto_ack: bool,
    last_event_id: Optional[str],
) -> tuple[dict[str, Any], dict[str, str]]:
    checked_models = _validate_models(models)
    checked_colls = _validate_collections(collections)
    _validate_positive_int(batch_size, "batch_size")
    _validate_positive_int(heartbeat_ms, "heartbeat_ms")
    params: dict[str, Any] = {}
    if slot is not None:
        params["slot"] = slot
    if since is not None:
        params["since"] = since
    if snapshot is not None:
        params["snapshot"] = "true" if snapshot else "false"
    if checked_models:
        params["models"] = ",".join(checked_models)
    if checked_colls:
        params["collections"] = ",".join(checked_colls)
    if include_embeddings is not None:
        params["include_embeddings"] = "true" if include_embeddings else "false"
    if include_system_fields is not None:
        params["include_system_fields"] = "true" if include_system_fields else "false"
    if batch_size is not None:
        params["batch_size"] = batch_size
    if heartbeat_ms is not None:
        params["heartbeat_ms"] = heartbeat_ms
    if auto_ack:
        params["auto_ack"] = "true"

    headers: dict[str, str] = {"Accept": "text/event-stream"}
    if last_event_id is not None and last_event_id.strip():
        headers["Last-Event-ID"] = last_event_id.strip()
    return params, headers


class _SseFrameAssembler:
    """Incremental RFC 8895 Server-Sent Events line assembler."""

    def __init__(
        self,
        on_snapshot_complete: Optional[Callable[[dict[str, Any]], None]] = None,
        on_checkpoint: Optional[Callable[[dict[str, Any]], None]] = None,
    ) -> None:
        self._event = "message"
        self._id = ""
        self._data: list[str] = []
        self._on_snapshot_complete = on_snapshot_complete
        self._on_checkpoint = on_checkpoint

    def feed_line(self, line: str) -> Optional[CdcEvent]:
        if line == "":
            return self.flush()
        if line.startswith(":"):
            return None
        colon = line.find(":")
        if colon == -1:
            field, value = line, ""
        else:
            field, value = line[:colon], line[colon + 1 :]
            if value.startswith(" "):
                value = value[1:]
        if field == "event":
            self._event = value
        elif field == "id":
            self._id = value
        elif field == "data":
            self._data.append(value)
        return None

    def flush(self) -> Optional[CdcEvent]:
        ev_type = self._event
        ev_id = self._id
        data_lines = self._data
        self._event = "message"
        self._id = ""
        self._data = []

        if not data_lines and not ev_id:
            return None
        joined = "\n".join(data_lines)

        if ev_type in ("snapshot", "change", "message"):
            if not joined:
                return None
            try:
                parsed = _json.loads(joined)
            except ValueError as exc:
                raise OCProtocolError(f"invalid JSON in CDC SSE {ev_type} frame") from exc
            if isinstance(parsed, dict) and ev_id and not parsed.get("cursor"):
                parsed["cursor"] = ev_id
            return _decode_event(parsed)

        if ev_type == "snapshot_complete":
            if self._on_snapshot_complete is not None and joined:
                try:
                    meta = _json.loads(joined)
                except ValueError as exc:
                    raise OCProtocolError("invalid JSON in CDC snapshot_complete frame") from exc
                if isinstance(meta, dict):
                    self._on_snapshot_complete(meta)
            return None

        if ev_type == "checkpoint":
            if self._on_checkpoint is not None and joined:
                try:
                    cp = _json.loads(joined)
                except ValueError as exc:
                    raise OCProtocolError("invalid JSON in CDC checkpoint frame") from exc
                if isinstance(cp, dict):
                    self._on_checkpoint(cp)
            return None

        if ev_type == "error":
            code = "cdc_stream_error"
            message = joined or "CDC SSE stream error"
            earliest: Optional[str] = None
            body_obj: Any = joined
            try:
                err_obj = _json.loads(joined)
                body_obj = err_obj
                if isinstance(err_obj, Mapping):
                    if isinstance(err_obj.get("error"), str):
                        code = err_obj["error"]
                    if isinstance(err_obj.get("message"), str):
                        message = err_obj["message"]
                    if isinstance(err_obj.get("earliest_cursor"), str):
                        earliest = err_obj["earliest_cursor"]
            except ValueError:
                pass
            if code == "cdc_cursor_expired":
                raise CdcCursorExpiredError(
                    message, status=410, body=body_obj, earliest_cursor=earliest
                )
            raise OCProtocolError(f"{code}: {message}", status=200, body=body_obj)

        return None


def _stream_timeout(client_timeout: httpx.Timeout) -> httpx.Timeout:
    """Disable per-chunk read timeout on SSE connections while preserving connect timeout."""
    return httpx.Timeout(
        connect=client_timeout.connect,
        read=None,
        write=client_timeout.write,
        pool=client_timeout.pool,
    )


class _CdcNamespace:
    """Synchronous ``client.cdc`` namespace for Change Data Capture and streaming."""

    def __init__(self, parent: "OriginChain") -> None:
        self._p = parent

    def create_slot(
        self,
        name: str,
        *,
        from_cursor: Optional[str] = None,
        snapshot: bool = False,
        models: Optional[Sequence[str]] = None,
        collections: Optional[Sequence[str]] = None,
        include_embeddings: bool = False,
        include_system_fields: bool = False,
        if_not_exists: bool = False,
        idempotency_key: Optional[str] = None,
    ) -> CdcSlotStatus:
        body = _build_create_slot_body(
            name,
            from_cursor=from_cursor,
            snapshot=snapshot,
            models=models,
            collections=collections,
            include_embeddings=include_embeddings,
            include_system_fields=include_system_fields,
            if_not_exists=if_not_exists,
        )
        headers = {"Idempotency-Key": idempotency_key} if idempotency_key is not None else None
        resp = self._p._request("POST", "cdc/slots", json=body, headers=headers)
        return _decode_slot_status(resp.json())

    def list_slots(self) -> list[CdcSlotStatus]:
        resp = self._p._request("GET", "cdc/slots")
        data = resp.json()
        if not isinstance(data, Mapping) or not isinstance(data.get("slots"), list):
            raise OCProtocolError("CDC list_slots response must contain a 'slots' list")
        return [_decode_slot_status(s) for s in data["slots"]]

    def get_slot(self, slot: str) -> CdcSlotStatus:
        resp = self._p._request("GET", f"cdc/slots/{segment(slot)}")
        return _decode_slot_status(resp.json())

    def ack_slot(
        self,
        slot: str,
        cursor: str,
        *,
        snapshot_completed: bool = False,
    ) -> CdcSlotStatus:
        if not isinstance(cursor, str) or not cursor.strip():
            raise OCValidationError("cursor must be a non-empty string")
        body = {"cursor": cursor, "snapshot_completed": bool(snapshot_completed)}
        resp = self._p._request(
            "POST",
            f"cdc/slots/{segment(slot)}/ack",
            json=body,
            retry_safe=True,
        )
        return _decode_slot_status(resp.json())

    def delete_slot(self, slot: str) -> dict[str, Any]:
        resp = self._p._request("DELETE", f"cdc/slots/{segment(slot)}")
        return resp.json()

    def snapshot(
        self,
        *,
        slot: Optional[str] = None,
        models: Optional[Sequence[str]] = None,
        collections: Optional[Sequence[str]] = None,
        include_embeddings: Optional[bool] = None,
        include_system_fields: Optional[bool] = None,
        limit: Optional[int] = None,
        page_token: Optional[str] = None,
    ) -> CdcSnapshotPage:
        body = _build_snapshot_body(
            slot=slot,
            models=models,
            collections=collections,
            include_embeddings=include_embeddings,
            include_system_fields=include_system_fields,
            limit=limit,
            page_token=page_token,
        )
        resp = self._p._request("POST", "cdc/snapshot", json=body, retry_safe=True)
        return _decode_snapshot_page(resp.json())

    def iter_snapshot(
        self,
        *,
        slot: Optional[str] = None,
        models: Optional[Sequence[str]] = None,
        collections: Optional[Sequence[str]] = None,
        include_embeddings: Optional[bool] = None,
        include_system_fields: Optional[bool] = None,
        limit: Optional[int] = None,
    ) -> Iterator[CdcEvent]:
        page_token: Optional[str] = None
        while True:
            page = self.snapshot(
                slot=slot,
                models=models,
                collections=collections,
                include_embeddings=include_embeddings,
                include_system_fields=include_system_fields,
                limit=limit,
                page_token=page_token,
            )
            for ev in page.events:
                yield ev
            if page.done:
                return
            if not page.next_page_token:
                raise OCProtocolError("incomplete CDC snapshot page missing next_page_token")
            page_token = page.next_page_token

    def changes(
        self,
        *,
        slot: Optional[str] = None,
        since: Optional[str] = None,
        models: Optional[Sequence[str]] = None,
        collections: Optional[Sequence[str]] = None,
        include_embeddings: Optional[bool] = None,
        include_system_fields: Optional[bool] = None,
        limit: Optional[int] = None,
        wait_ms: Optional[int] = None,
        auto_ack: bool = False,
    ) -> CdcPollBatch:
        params = _build_changes_params(
            slot=slot,
            since=since,
            models=models,
            collections=collections,
            include_embeddings=include_embeddings,
            include_system_fields=include_system_fields,
            limit=limit,
            wait_ms=wait_ms,
            auto_ack=auto_ack,
        )
        resp = self._p._request("GET", "cdc/changes", params=params)
        return _decode_poll_batch(resp.json())

    def stream(
        self,
        *,
        slot: Optional[str] = None,
        since: Optional[str] = None,
        snapshot: Optional[bool] = None,
        models: Optional[Sequence[str]] = None,
        collections: Optional[Sequence[str]] = None,
        include_embeddings: Optional[bool] = None,
        include_system_fields: Optional[bool] = None,
        batch_size: Optional[int] = None,
        heartbeat_ms: Optional[int] = None,
        auto_ack: bool = False,
        last_event_id: Optional[str] = None,
        on_snapshot_complete: Optional[Callable[[dict[str, Any]], None]] = None,
        on_checkpoint: Optional[Callable[[dict[str, Any]], None]] = None,
    ) -> Iterator[CdcEvent]:
        params, headers = _build_stream_params_and_headers(
            slot=slot,
            since=since,
            snapshot=snapshot,
            models=models,
            collections=collections,
            include_embeddings=include_embeddings,
            include_system_fields=include_system_fields,
            batch_size=batch_size,
            heartbeat_ms=heartbeat_ms,
            auto_ack=auto_ack,
            last_event_id=last_event_id,
        )
        started = _time.perf_counter()
        if self._p._token_provider is not None:
            try:
                token = _connect.check_token(self._p._token_provider())
            except Exception as err:
                cred_err = OCCredentialError("credential provider failed")
                observe(self._p._on_request, "GET", "cdc/stream", started, None, cred_err)
                raise cred_err from err
            headers["Authorization"] = f"Bearer {token}"

        logical_id, correlated = _diag.correlate(headers)
        target = self._p._endpoint("cdc/stream")
        report_path = urlsplit(target).path
        assembler = _SseFrameAssembler(
            on_snapshot_complete=on_snapshot_complete,
            on_checkpoint=on_checkpoint,
        )

        try:
            stream_cm = self._p._client.stream(
                "GET",
                target,
                params=params,
                headers=_diag.with_attempt(correlated, 1),
                timeout=_stream_timeout(self._p._client.timeout),
            )
        except httpx.RequestError as exc:
            err = OCError(f"transport error: {exc}")
            err.logical_request_id = logical_id
            observe(self._p._on_request, "GET", "cdc/stream", started, None, err)
            raise err from exc

        with stream_cm as resp:
            request_id = _diag.engine_request_id(resp.headers.get("X-OC-Request-Id"))
            if not (200 <= resp.status_code < 300):
                resp.read()
                if self._p._diagnostics is not None:
                    self._p._diagnostics.push(
                        _diag.event(
                            method="GET",
                            path=report_path,
                            started=started,
                            logical_request_id=logical_id,
                            attempt=1,
                            status=resp.status_code,
                            request_id=request_id,
                        )
                    )
                try:
                    self._p._raise_for(resp)
                except OCError as err:
                    err.request_id = request_id
                    err.logical_request_id = logical_id
                    observe(self._p._on_request, "GET", "cdc/stream", started, resp, err)
                    raise
            observe(self._p._on_request, "GET", "cdc/stream", started, resp, None)
            for line in resp.iter_lines():
                ev = assembler.feed_line(line)
                if ev is not None:
                    yield ev
            final = assembler.flush()
            if final is not None:
                yield final


class _AsyncCdcNamespace:
    """Asynchronous ``async_client.cdc`` namespace for Change Data Capture and streaming."""

    def __init__(self, parent: "AsyncOriginChain") -> None:
        self._p = parent

    async def create_slot(
        self,
        name: str,
        *,
        from_cursor: Optional[str] = None,
        snapshot: bool = False,
        models: Optional[Sequence[str]] = None,
        collections: Optional[Sequence[str]] = None,
        include_embeddings: bool = False,
        include_system_fields: bool = False,
        if_not_exists: bool = False,
        idempotency_key: Optional[str] = None,
    ) -> CdcSlotStatus:
        body = _build_create_slot_body(
            name,
            from_cursor=from_cursor,
            snapshot=snapshot,
            models=models,
            collections=collections,
            include_embeddings=include_embeddings,
            include_system_fields=include_system_fields,
            if_not_exists=if_not_exists,
        )
        headers = {"Idempotency-Key": idempotency_key} if idempotency_key is not None else None
        resp = await self._p._request("POST", "cdc/slots", json=body, headers=headers)
        return _decode_slot_status(resp.json())

    async def list_slots(self) -> list[CdcSlotStatus]:
        resp = await self._p._request("GET", "cdc/slots")
        data = resp.json()
        if not isinstance(data, Mapping) or not isinstance(data.get("slots"), list):
            raise OCProtocolError("CDC list_slots response must contain a 'slots' list")
        return [_decode_slot_status(s) for s in data["slots"]]

    async def get_slot(self, slot: str) -> CdcSlotStatus:
        resp = await self._p._request("GET", f"cdc/slots/{segment(slot)}")
        return _decode_slot_status(resp.json())

    async def ack_slot(
        self,
        slot: str,
        cursor: str,
        *,
        snapshot_completed: bool = False,
    ) -> CdcSlotStatus:
        if not isinstance(cursor, str) or not cursor.strip():
            raise OCValidationError("cursor must be a non-empty string")
        body = {"cursor": cursor, "snapshot_completed": bool(snapshot_completed)}
        resp = await self._p._request(
            "POST",
            f"cdc/slots/{segment(slot)}/ack",
            json=body,
            retry_safe=True,
        )
        return _decode_slot_status(resp.json())

    async def delete_slot(self, slot: str) -> dict[str, Any]:
        resp = await self._p._request("DELETE", f"cdc/slots/{segment(slot)}")
        return resp.json()

    async def snapshot(
        self,
        *,
        slot: Optional[str] = None,
        models: Optional[Sequence[str]] = None,
        collections: Optional[Sequence[str]] = None,
        include_embeddings: Optional[bool] = None,
        include_system_fields: Optional[bool] = None,
        limit: Optional[int] = None,
        page_token: Optional[str] = None,
    ) -> CdcSnapshotPage:
        body = _build_snapshot_body(
            slot=slot,
            models=models,
            collections=collections,
            include_embeddings=include_embeddings,
            include_system_fields=include_system_fields,
            limit=limit,
            page_token=page_token,
        )
        resp = await self._p._request("POST", "cdc/snapshot", json=body, retry_safe=True)
        return _decode_snapshot_page(resp.json())

    async def iter_snapshot(
        self,
        *,
        slot: Optional[str] = None,
        models: Optional[Sequence[str]] = None,
        collections: Optional[Sequence[str]] = None,
        include_embeddings: Optional[bool] = None,
        include_system_fields: Optional[bool] = None,
        limit: Optional[int] = None,
    ) -> AsyncIterator[CdcEvent]:
        page_token: Optional[str] = None
        while True:
            await asyncio.sleep(0)
            page = await self.snapshot(
                slot=slot,
                models=models,
                collections=collections,
                include_embeddings=include_embeddings,
                include_system_fields=include_system_fields,
                limit=limit,
                page_token=page_token,
            )
            for ev in page.events:
                yield ev
            if page.done:
                return
            if not page.next_page_token:
                raise OCProtocolError("incomplete CDC snapshot page missing next_page_token")
            page_token = page.next_page_token

    async def changes(
        self,
        *,
        slot: Optional[str] = None,
        since: Optional[str] = None,
        models: Optional[Sequence[str]] = None,
        collections: Optional[Sequence[str]] = None,
        include_embeddings: Optional[bool] = None,
        include_system_fields: Optional[bool] = None,
        limit: Optional[int] = None,
        wait_ms: Optional[int] = None,
        auto_ack: bool = False,
    ) -> CdcPollBatch:
        params = _build_changes_params(
            slot=slot,
            since=since,
            models=models,
            collections=collections,
            include_embeddings=include_embeddings,
            include_system_fields=include_system_fields,
            limit=limit,
            wait_ms=wait_ms,
            auto_ack=auto_ack,
        )
        resp = await self._p._request("GET", "cdc/changes", params=params)
        return _decode_poll_batch(resp.json())

    async def stream(
        self,
        *,
        slot: Optional[str] = None,
        since: Optional[str] = None,
        snapshot: Optional[bool] = None,
        models: Optional[Sequence[str]] = None,
        collections: Optional[Sequence[str]] = None,
        include_embeddings: Optional[bool] = None,
        include_system_fields: Optional[bool] = None,
        batch_size: Optional[int] = None,
        heartbeat_ms: Optional[int] = None,
        auto_ack: bool = False,
        last_event_id: Optional[str] = None,
        on_snapshot_complete: Optional[Callable[[dict[str, Any]], None]] = None,
        on_checkpoint: Optional[Callable[[dict[str, Any]], None]] = None,
    ) -> AsyncIterator[CdcEvent]:
        params, headers = _build_stream_params_and_headers(
            slot=slot,
            since=since,
            snapshot=snapshot,
            models=models,
            collections=collections,
            include_embeddings=include_embeddings,
            include_system_fields=include_system_fields,
            batch_size=batch_size,
            heartbeat_ms=heartbeat_ms,
            auto_ack=auto_ack,
            last_event_id=last_event_id,
        )
        started = _time.perf_counter()
        if self._p._token_provider is not None:
            try:
                val = self._p._token_provider()
                if inspect.isawaitable(val):
                    val = await asyncio.wait_for(val, timeout=self._p._provider_timeout)
                token = _connect.check_token(val)
            except asyncio.TimeoutError:
                timeout_err = httpx.TimeoutException("credential provider timed out")
                observe(self._p._on_request, "GET", "cdc/stream", started, None, timeout_err)
                raise timeout_err from None
            except Exception as err:
                cred_err = OCCredentialError("credential provider failed")
                observe(self._p._on_request, "GET", "cdc/stream", started, None, cred_err)
                raise cred_err from err
            headers["Authorization"] = f"Bearer {token}"

        logical_id, correlated = _diag.correlate(headers)
        target = self._p._endpoint("cdc/stream")
        report_path = urlsplit(target).path
        assembler = _SseFrameAssembler(
            on_snapshot_complete=on_snapshot_complete,
            on_checkpoint=on_checkpoint,
        )

        try:
            stream_cm = self._p._client.stream(
                "GET",
                target,
                params=params,
                headers=_diag.with_attempt(correlated, 1),
                timeout=_stream_timeout(self._p._client.timeout),
            )
        except httpx.RequestError as exc:
            err = OCError(f"transport error: {exc}")
            err.logical_request_id = logical_id
            observe(self._p._on_request, "GET", "cdc/stream", started, None, err)
            raise err from exc

        async with stream_cm as resp:
            request_id = _diag.engine_request_id(resp.headers.get("X-OC-Request-Id"))
            if not (200 <= resp.status_code < 300):
                await resp.aread()
                if self._p._diagnostics is not None:
                    self._p._diagnostics.push(
                        _diag.event(
                            method="GET",
                            path=report_path,
                            started=started,
                            logical_request_id=logical_id,
                            attempt=1,
                            status=resp.status_code,
                            request_id=request_id,
                        )
                    )
                try:
                    self._p._raise_for(resp)
                except OCError as err:
                    err.request_id = request_id
                    err.logical_request_id = logical_id
                    observe(self._p._on_request, "GET", "cdc/stream", started, resp, err)
                    raise
            observe(self._p._on_request, "GET", "cdc/stream", started, resp, None)
            async for line in resp.aiter_lines():
                ev = assembler.feed_line(line)
                if ev is not None:
                    yield ev
            final = assembler.flush()
            if final is not None:
                yield final
