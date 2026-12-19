"""Tests for Multi-Model Change Data Capture (CDC) & Real-Time Streaming (`client.cdc`)."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest

from originchain import (
    AsyncOriginChain,
    CdcCursorExpiredError,
    CdcEvent,
    OriginChain,
    OCValidationError,
    RequestEvent,
)


def _slot_payload(
    name: str = "warehouse_sync",
    cursor: str = "@0000000000000100",
    snapshot_pending: bool = True,
) -> dict[str, Any]:
    return {
        "name": name,
        "confirmed_cursor": cursor,
        "confirmed_lsn": 256,
        "restart_lsn": 256,
        "snapshot_pending": snapshot_pending,
        "filter": {
            "models": ["sql", "vector"],
            "collections": ["market.orders"],
            "include_embeddings": False,
            "include_system_fields": False,
        },
        "created_unix_ms": 1700000000000,
        "updated_unix_ms": 1700000000000,
        "head_lsn": 512,
        "lag_segments": 0,
        "lag_bytes_approx": 256,
    }


def test_cdc_slot_crud_and_request_observer(mock_client: Any) -> None:
    calls: list[tuple[str, str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content) if request.content else None
        calls.append((request.method, request.url.path, body))
        if request.method == "POST" and request.url.path.endswith("/cdc/slots"):
            return httpx.Response(200, json=_slot_payload())
        if request.method == "GET" and request.url.path.endswith("/cdc/slots"):
            return httpx.Response(200, json={"slots": [_slot_payload()]})
        if request.method == "GET" and request.url.path.endswith("/cdc/slots/warehouse_sync"):
            return httpx.Response(200, json=_slot_payload())
        if request.method == "POST" and request.url.path.endswith("/cdc/slots/warehouse_sync/ack"):
            assert body is not None
            return httpx.Response(
                200,
                json=_slot_payload(
                    cursor=body["cursor"],
                    snapshot_pending=not body.get("snapshot_completed", False),
                ),
            )
        if request.method == "DELETE" and request.url.path.endswith("/cdc/slots/warehouse_sync"):
            return httpx.Response(200, json={"name": "warehouse_sync", "deleted": True})
        return httpx.Response(404)

    db = mock_client(handler)
    created = db.cdc.create_slot(
        "warehouse_sync",
        from_cursor="earliest",
        snapshot=True,
        models=["sql", "vector"],
        collections=["market.orders"],
        if_not_exists=True,
    )
    assert created.name == "warehouse_sync"
    assert created.filter.models == ["sql", "vector"]
    assert calls[0][2] == {
        "name": "warehouse_sync",
        "from": "earliest",
        "snapshot": True,
        "models": ["sql", "vector"],
        "collections": ["market.orders"],
        "include_embeddings": False,
        "include_system_fields": False,
        "if_not_exists": True,
    }

    listed = db.cdc.list_slots()
    assert len(listed) == 1 and listed[0].name == "warehouse_sync"

    got = db.cdc.get_slot("warehouse_sync")
    assert got.lag_bytes_approx == 256

    acked = db.cdc.ack_slot("warehouse_sync", "0000000000000200:0", snapshot_completed=True)
    assert acked.confirmed_cursor == "0000000000000200:0"
    assert acked.snapshot_pending is False

    deleted = db.cdc.delete_slot("warehouse_sync")
    assert deleted == {"name": "warehouse_sync", "deleted": True}


def test_cdc_snapshot_pagination_and_changes_long_poll() -> None:
    observed: list[RequestEvent] = []
    seen_queries: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/cdc/snapshot"):
            body = json.loads(request.content)
            if not body.get("page_token"):
                return httpx.Response(
                    200,
                    json={
                        "events": [
                            {
                                "cursor": "@0000000000000500",
                                "lsn": 1280,
                                "op_index": 0,
                                "ts_micros": 1000,
                                "model": "sql",
                                "op": "snapshot",
                                "collection": "market.orders",
                                "record_id": "o1",
                                "payload": {"kind": "sql", "after": {"order_id": "o1", "qty": 10}},
                            }
                        ],
                        "watermark_lsn": 1280,
                        "watermark_cursor": "@0000000000000500",
                        "next_page_token": "page-2",
                        "done": False,
                    },
                )
            return httpx.Response(
                200,
                json={
                    "events": [
                        {
                            "cursor": "@0000000000000500",
                            "lsn": 1280,
                            "op_index": 1,
                            "ts_micros": 1000,
                            "model": "vector",
                            "op": "snapshot",
                            "collection": "embeddings",
                            "record_id": "v1",
                            "payload": {
                                "kind": "vector",
                                "dimension": 3,
                                "sparse": False,
                                "metadata": {},
                            },
                        }
                    ],
                    "watermark_lsn": 1280,
                    "watermark_cursor": "@0000000000000500",
                    "done": True,
                },
            )
        if request.url.path.endswith("/cdc/changes"):
            seen_queries.append(dict(request.url.params))
            return httpx.Response(
                200,
                json={
                    "events": [
                        {
                            "cursor": "0000000000000500:0",
                            "lsn": 1280,
                            "op_index": 0,
                            "ts_micros": 2000,
                            "model": "sql",
                            "op": "upsert",
                            "collection": "market.orders",
                            "record_id": "o2",
                            "payload": {"kind": "sql", "after": {"order_id": "o2", "qty": 99}},
                        }
                    ],
                    "next_cursor": "0000000000000500:0",
                    "head_lsn": 1400,
                    "head_cursor": "@0000000000000578",
                    "has_more": False,
                },
            )
        return httpx.Response(404)

    with OriginChain(
        url="https://engine.invalid/v1/tenants/t1",
        token="secret",
        transport=httpx.MockTransport(handler),
        on_request=observed.append,
    ) as db:
        snap_events = list(db.cdc.iter_snapshot(models=["sql", "vector"], limit=1))
        assert [e.record_id for e in snap_events] == ["o1", "v1"]

        batch = db.cdc.changes(
            since="@0000000000000500",
            models=["sql", "vector"],
            include_embeddings=True,
            wait_ms=1500,
        )
        assert len(batch.events) == 1
        assert batch.events[0].record_id == "o2"
        assert seen_queries[0] == {
            "since": "@0000000000000500",
            "models": "sql,vector",
            "include_embeddings": "true",
            "wait_ms": "1500",
        }

    assert all(ev.operation == "cdc" for ev in observed)


def test_cdc_sync_sse_stream_and_cursor_expired_error() -> None:
    sse_body = (
        ": cdc-keepalive\n\n"
        "event: snapshot\n"
        "id: @0000000000000100\n"
        'data: {"cursor":"@0000000000000100","lsn":256,"op_index":0,"ts_micros":100,"model":"sql","op":"snapshot","collection":"market.orders","record_id":"o1"}\n\n'
        "event: snapshot_complete\n"
        "id: @0000000000000100\n"
        'data: {"watermark_lsn":256,"watermark_cursor":"@0000000000000100"}\n\n'
        "event: change\n"
        "id: 0000000000000100:0\n"
        'data: {"cursor":"0000000000000100:0","lsn":256,"op_index":0,"ts_micros":200,"model":"fulltext","op":"upsert","collection":"docs","record_id":"d1","payload":{"kind":"fulltext","field":"body","token_count":4}}\n\n'
    ).encode("utf-8")

    received_headers: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        received_headers.update(dict(request.headers))
        if request.url.params.get("since") == "expired":
            return httpx.Response(
                410,
                json={
                    "error": "cdc_cursor_expired",
                    "earliest_cursor": "@0000000000009000",
                    "message": "WAL segment trimmed",
                },
            )
        return httpx.Response(
            200,
            headers={"content-type": "text/event-stream"},
            content=sse_body,
        )

    snap_done: list[dict[str, Any]] = []
    with OriginChain(
        url="https://engine.invalid/v1/tenants/t1",
        token="secret",
        transport=httpx.MockTransport(handler),
    ) as db:
        events = list(
            db.cdc.stream(
                snapshot=True,
                last_event_id="0000000000000080:0",
                on_snapshot_complete=snap_done.append,
            )
        )
        assert [e.record_id for e in events] == ["o1", "d1"]
        assert received_headers.get("last-event-id") == "0000000000000080:0"
        assert snap_done == [{"watermark_lsn": 256, "watermark_cursor": "@0000000000000100"}]

        with pytest.raises(CdcCursorExpiredError) as exc_info:
            next(db.cdc.stream(since="expired"))
        assert exc_info.value.status == 410
        assert exc_info.value.earliest_cursor == "@0000000000009000"

        with pytest.raises(OCValidationError):
            db.cdc.changes(models="sql")  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_cdc_async_sse_stream() -> None:
    sse_body = (
        "event: change\n"
        "id: 0000000000000300:0\n"
        'data: {"cursor":"0000000000000300:0","lsn":768,"op_index":0,"ts_micros":500,"model":"graph","op":"upsert","collection":"org.manages","record_id":"e1","payload":{"kind":"graph","role":"edge","label":"manages","from":"ceo","to":"alice"}}\n\n'
    ).encode("utf-8")

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={"content-type": "text/event-stream"},
            content=sse_body,
        )

    async with AsyncOriginChain(
        url="https://engine.invalid/v1/tenants/t1",
        token="secret",
        transport=httpx.MockTransport(handler),
    ) as db:
        collected: list[CdcEvent] = []
        async for ev in db.cdc.stream(models=["graph"]):
            collected.append(ev)
        assert len(collected) == 1
        assert collected[0].model == "graph"
        assert collected[0].record_id == "e1"
