"""``client.vector.put_bulk``: batching, the two resent answers, and failure ranges.

Wire shape from ``oc-http/src/preview_endpoints.rs::VecPutBulkReq`` /
``VecPutBulkResp`` and the door's limits from ``oc-http/src/vector_bulk_body``.
Every test runs against the sync and the async client (``mock_client``).
"""

from __future__ import annotations

import json
import math
from types import SimpleNamespace
from typing import Any, Callable, Iterator

import httpx
import pytest

from originchain import BatchWriteError, OCError, OCProtocolError, VectorPutBulkResult
from originchain import _async_namespaces, _namespaces, _vector_bulk

PATH = "/v1/tenants/01HX1TESTTENANTXXXXXXXXXX1/vector/embeddings/put_bulk"


@pytest.fixture
def sleeps(monkeypatch: Any) -> list[float]:
    """Record the waits instead of sleeping, for both clients."""
    seen: list[float] = []

    async def async_sleep(seconds: float) -> None:
        seen.append(seconds)

    import time as real_time

    monkeypatch.setattr(_namespaces, "time", SimpleNamespace(
        monotonic=real_time.monotonic, sleep=seen.append))
    monkeypatch.setattr(_async_namespaces, "asyncio", SimpleNamespace(sleep=async_sleep))
    return seen


def accept(log: list[dict[str, Any]]) -> Callable[[httpx.Request], httpx.Response]:
    """A handler that records each body and acknowledges every vector."""

    def handler(req: httpx.Request) -> httpx.Response:
        assert req.method == "POST" and req.url.path == PATH
        body = json.loads(req.content)
        log.append({"body": body, "size": len(req.content), "headers": req.headers})
        return httpx.Response(200, json={"inserted": len(body["vectors"]), "elapsed_ms": 7})

    return handler


def vecs(n: int, dim: int = 3) -> list[dict[str, Any]]:
    return [{"id": f"v{i}", "embedding": [float(i)] * dim} for i in range(n)]


def test_body_shape_and_result(mock_client) -> None:
    log: list[dict[str, Any]] = []
    client = mock_client(accept(log))
    result = client.vector.put_bulk(
        "embeddings",
        [{"id": "a", "embedding": [1, 2.5, 3], "metadata": {"tag": "x"}},
         ("b", (4.0, 5.0, 6.0)),
         ("c", iter([7.0, 8.0, 9.0]), {"n": 1})],
        metric="cosine",
        index="hnsw",
    )
    assert result == VectorPutBulkResult(inserted=3, requests=1, elapsed_ms=7)
    assert log[0]["headers"]["content-type"] == "application/json"
    assert "idempotency-key" in log[0]["headers"]
    # Unset envelope fields are left off the wire, not sent as null.
    assert log[0]["body"] == {
        "vectors": [
            {"id": "a", "embedding": [1.0, 2.5, 3.0], "metadata": {"tag": "x"}},
            {"id": "b", "embedding": [4.0, 5.0, 6.0]},
            {"id": "c", "embedding": [7.0, 8.0, 9.0], "metadata": {"n": 1}},
        ],
        "dim": 3,
        "metric": "cosine",
        "index": "hnsw",
    }


def test_splits_by_count_and_sums_results(mock_client) -> None:
    log: list[dict[str, Any]] = []
    client = mock_client(accept(log))
    result = client.vector.put_bulk("embeddings", vecs(5), batch_size=2)
    assert [len(r["body"]["vectors"]) for r in log] == [2, 2, 1]
    assert [v["id"] for r in log for v in r["body"]["vectors"]] == [f"v{i}" for i in range(5)]
    assert result == VectorPutBulkResult(inserted=5, requests=3, elapsed_ms=21)


def test_splits_by_bytes_and_never_exceeds_max_bytes(mock_client) -> None:
    log: list[dict[str, Any]] = []
    client = mock_client(accept(log))
    result = client.vector.put_bulk("embeddings", vecs(40, dim=16), max_bytes=1024)
    assert len(log) > 1
    assert all(r["size"] <= 1024 for r in log)
    # Each request is filled: the first vector of the next one would not have fit.
    def size(v: dict[str, Any]) -> int:
        return len(json.dumps(v, separators=(",", ":")))
    assert all(r["size"] + 1 + size(n["body"]["vectors"][0]) > 1024 for r, n in zip(log, log[1:]))
    assert [v["id"] for r in log for v in r["body"]["vectors"]] == [f"v{i}" for i in range(40)]
    assert result.inserted == 40 and result.requests == len(log)


def test_empty_input_sends_nothing(mock_client) -> None:
    log: list[dict[str, Any]] = []
    client = mock_client(accept(log))
    assert client.vector.put_bulk("embeddings", []) == VectorPutBulkResult(0, 0, 0)
    assert log == []


def test_bad_vector_after_a_sent_batch_names_its_range(mock_client) -> None:
    log: list[dict[str, Any]] = []
    client = mock_client(accept(log))
    data = vecs(2) + [{"id": "short", "embedding": [1.0, 2.0]}] + vecs(2)
    with pytest.raises(BatchWriteError) as caught:
        client.vector.put_bulk("embeddings", data, batch_size=2)
    assert (caught.value.offset, caught.value.count, caught.value.outcome) == (2, 1, "not_sent")
    assert isinstance(caught.value.__cause__, ValueError)
    assert len(log) == 1  # the first batch was written; nothing after it was sent


@pytest.mark.parametrize("bad", [
    {"id": "x", "embedding": [math.nan, 1.0, 2.0]},
    {"id": "x", "embedding": [1.0, 2.0, 3.0], "extra": 1},
    {"id": 7, "embedding": [1.0, 2.0, 3.0]},
    {"id": "x", "embedding": "abc"},
    {"id": "x", "embedding": [True, 1.0, 2.0]},
    {"id": "x", "embedding": []},
    {"id": "x", "embedding": [1.0, 2.0, 3.0], "metadata": [1]},
    {"embedding": [1.0, 2.0, 3.0]},
    ["x", [1.0, 2.0, 3.0]],
])
def test_unencodable_vector_is_not_sent(mock_client, bad: Any) -> None:
    log: list[dict[str, Any]] = []
    client = mock_client(accept(log))
    with pytest.raises(BatchWriteError) as caught:
        client.vector.put_bulk("embeddings", [bad])
    assert caught.value.outcome == "not_sent" and caught.value.offset == 0
    assert log == []


def test_explicit_dim_is_checked_before_sending(mock_client) -> None:
    log: list[dict[str, Any]] = []
    client = mock_client(accept(log))
    with pytest.raises(BatchWriteError):
        client.vector.put_bulk("embeddings", vecs(1, dim=3), dim=4)
    assert log == []


def test_vector_larger_than_max_bytes_is_not_sent(mock_client) -> None:
    log: list[dict[str, Any]] = []
    client = mock_client(accept(log))
    with pytest.raises(BatchWriteError) as caught:
        client.vector.put_bulk("embeddings", vecs(1, dim=300), max_bytes=1024)
    assert caught.value.outcome == "not_sent"
    assert log == []


@pytest.mark.parametrize("kwargs", [
    {"batch_size": 0}, {"batch_size": 100_001}, {"batch_size": True},
    {"max_bytes": 64 * 1024 * 1024 + 1}, {"max_bytes": 100},
    {"retries": -1}, {"retries": 11}, {"dim": 0},
])
def test_limits_are_checked_before_sending(mock_client, kwargs: dict[str, Any]) -> None:
    log: list[dict[str, Any]] = []
    client = mock_client(accept(log))
    with pytest.raises(ValueError):
        client.vector.put_bulk("embeddings", vecs(1), **kwargs)
    assert log == []


def answers(*responses: httpx.Response) -> tuple[Callable[[httpx.Request], httpx.Response], list[dict]]:
    """A handler that gives ``responses`` in order, then accepts."""
    seen: list[dict] = []
    queue = list(responses)

    def handler(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content)
        seen.append(body)
        if queue:
            return queue.pop(0)
        return httpx.Response(200, json={"inserted": len(body["vectors"]), "elapsed_ms": 1})

    return handler, seen


def changed() -> httpx.Response:
    return httpx.Response(409, headers={"Retry-After": "1"}, json={
        "error": "vector collection \"embeddings\" changed while this write was being prepared; "
                 "nothing was written. Retry the request.",
        "code": "vector_collection_changed", "retryable": True,
    })


def test_collection_changed_is_resent_after_one_second(mock_client, sleeps: list[float]) -> None:
    handler, seen = answers(changed())
    client = mock_client(handler)
    result = client.vector.put_bulk("embeddings", vecs(3))
    assert len(seen) == 2 and seen[0] == seen[1]
    assert sleeps == [1.0]
    assert result == VectorPutBulkResult(inserted=3, requests=1, elapsed_ms=1)


def test_rate_limited_is_resent_after_retry_after(mock_client, sleeps: list[float]) -> None:
    handler, seen = answers(httpx.Response(429, headers={"Retry-After": "2"}, json={"error": "busy"}))
    client = mock_client(handler)
    assert client.vector.put_bulk("embeddings", vecs(3)).inserted == 3
    assert len(seen) == 2 and sleeps == [2.0]


# Factories, not Response objects: one object would be shared by the sync and
# the async run, and a response read once cannot be served again.
@pytest.mark.parametrize("make", [
    lambda: httpx.Response(409, json={"error": "conflict", "code": "something_else"}),
    lambda: httpx.Response(409, text="conflict"),
    lambda: httpx.Response(500, json={"error": "boom"}),
    lambda: httpx.Response(503, headers={"Retry-After": "1"}, json={"error": "unavailable"}),
    lambda: httpx.Response(400, json={"error": "dimension mismatch"}),
    lambda: httpx.Response(413, json={"error": "too large", "reason": "request_parse_too_large"}),
])
def test_other_failures_are_never_resent(
    mock_client, sleeps: list[float], make: Callable[[], httpx.Response],
) -> None:
    response = make()
    handler, seen = answers(httpx.Response(200, json={"inserted": 2, "elapsed_ms": 1}), response)
    client = mock_client(handler)
    with pytest.raises(BatchWriteError) as caught:
        client.vector.put_bulk("embeddings", vecs(4), batch_size=2)
    # The first request committed; the second is the failed range.
    assert (caught.value.offset, caught.value.count, caught.value.outcome) == (2, 2, "unknown")
    assert isinstance(caught.value.__cause__, OCError)
    assert caught.value.__cause__.status == response.status_code
    assert len(seen) == 2 and sleeps == []


def test_retries_are_bounded(mock_client, sleeps: list[float]) -> None:
    handler, seen = answers(*[changed() for _ in range(10)])
    client = mock_client(handler)
    with pytest.raises(BatchWriteError) as caught:
        client.vector.put_bulk("embeddings", vecs(3), retries=2)
    assert len(seen) == 3 and sleeps == [1.0, 1.0]
    assert caught.value.__cause__.status == 409


def test_retries_zero_sends_once(mock_client, sleeps: list[float]) -> None:
    handler, seen = answers(changed())
    client = mock_client(handler)
    with pytest.raises(BatchWriteError):
        client.vector.put_bulk("embeddings", vecs(3), retries=0)
    assert len(seen) == 1 and sleeps == []


def test_wait_past_the_retry_budget_is_not_taken(mock_client, sleeps: list[float]) -> None:
    # The client's max_retry_time defaults to 30 s; a 100 s wait is past it.
    handler, seen = answers(httpx.Response(429, headers={"Retry-After": "100"}, json={"error": "busy"}))
    client = mock_client(handler)
    with pytest.raises(BatchWriteError):
        client.vector.put_bulk("embeddings", vecs(3))
    assert len(seen) == 1 and sleeps == []


@pytest.mark.parametrize("payload", [
    {"elapsed_ms": 1},
    {"inserted": 4, "elapsed_ms": 1},
    {"inserted": -1, "elapsed_ms": 1},
    {"inserted": "3", "elapsed_ms": 1},
    {"inserted": 3},
    [],
])
def test_bad_acknowledgement_is_a_protocol_error(mock_client, payload: Any) -> None:
    client = mock_client(lambda req: httpx.Response(200, json=payload))
    with pytest.raises(BatchWriteError) as caught:
        client.vector.put_bulk("embeddings", vecs(3))
    assert caught.value.outcome == "unknown"
    assert isinstance(caught.value.__cause__, OCProtocolError)


def test_input_iterator_is_read_lazily_and_closed(mock_client) -> None:
    pulled: list[int] = []
    closed: list[bool] = []

    def source() -> Iterator[dict[str, Any]]:
        try:
            for i in range(10):
                pulled.append(i)
                yield {"id": f"v{i}", "embedding": [1.0, 2.0, 3.0]}
        finally:
            closed.append(True)

    calls: list[int] = []

    def handler(req: httpx.Request) -> httpx.Response:
        calls.append(len(pulled))
        if len(calls) == 2:
            return httpx.Response(500, json={"error": "boom"})
        return httpx.Response(200, json={"inserted": len(json.loads(req.content)["vectors"]), "elapsed_ms": 1})

    client = mock_client(handler)
    with pytest.raises(BatchWriteError):
        client.vector.put_bulk("embeddings", source(), batch_size=3)
    assert calls == [3, 6]  # each request went out before the next vector was read
    assert closed == [True]


def test_engine_limits_are_pinned() -> None:
    # oc-http: VEC_PUT_BULK_MAX_BODY_BYTES and VEC_PUT_BULK_MAX.
    assert _vector_bulk.MAX_BODY_BYTES == 64 * 1024 * 1024
    assert _vector_bulk.MAX_VECTORS == 100_000
    assert _vector_bulk.DEFAULT_MAX_BYTES < _vector_bulk.MAX_BODY_BYTES


def plan(data: list[Any], max_bytes: int, batch_size: int = 1000) -> list[_vector_bulk.Batch]:
    return list(_vector_bulk.plan(data, dim=None, fields={}, batch_size=batch_size, max_bytes=max_bytes))


def test_a_body_of_exactly_max_bytes_is_one_request() -> None:
    data = vecs(2, dim=150)
    exact = len(plan(data, _vector_bulk.MAX_BODY_BYTES)[0].body)
    assert exact > 1024
    assert [b.count for b in plan(data, exact)] == [2]
    assert [b.count for b in plan(data, exact - 1)] == [1, 1]


def test_batch_offsets_are_the_input_ranges() -> None:
    data = vecs(40, dim=16)
    batches = plan(data, 1024, batch_size=10)
    counts = [b.count for b in batches]
    # Both limits split here: the first request by count, a later one by bytes.
    assert counts[0] == 10 and any(c < 10 for c in counts[:-1])
    offset = 0
    for b in batches:
        assert b.offset == offset
        assert [v["id"] for v in json.loads(b.body)["vectors"]] == [f"v{i}" for i in range(offset, offset + b.count)]
        offset += b.count
    assert offset == 40


def test_failure_after_a_byte_split_names_the_right_range(mock_client) -> None:
    log: list[dict[str, Any]] = []
    client = mock_client(accept(log))
    data = vecs(40, dim=16)
    data[30] = {"id": "short", "embedding": [1.0]}
    with pytest.raises(BatchWriteError) as caught:
        client.vector.put_bulk("embeddings", data, max_bytes=1024)
    sent = sum(len(r["body"]["vectors"]) for r in log)
    assert len(log) > 1 and sent <= 30
    assert caught.value.offset == sent and caught.value.outcome == "not_sent"


@pytest.mark.parametrize("method", [
    _namespaces._VectorNamespace.put_bulk, _async_namespaces._AsyncVectorNamespace.put_bulk,
])
def test_signature_defaults_match_the_module_constants(method: Any) -> None:
    import inspect

    params = inspect.signature(method).parameters
    assert params["batch_size"].default == _vector_bulk.DEFAULT_BATCH_SIZE
    assert params["max_bytes"].default == _vector_bulk.DEFAULT_MAX_BYTES
    assert params["retries"].default == _vector_bulk.DEFAULT_RETRIES
