"""Client-side batching for ``POST vector/:table/put_bulk``.

Shared by the sync and async ``client.vector.put_bulk``. The engine's door
(``oc-http/src/vector_bulk_body``, #4530) answers 413 before it parses a body
over 64 MiB, a body with more than 100,000 vectors, or a body whose parse it
estimates over 256 MiB. Each request is one WAL frame: all of it commits or
none of it does. A large ingest is therefore split here into requests that
stay under the byte bound, and each request is reported as an input range.

Only two answers are retried, because both mean the engine wrote nothing:

* 409 with ``code == "vector_collection_changed"``: the collection changed
  under the write (for example a concurrent index change). The engine marks
  it ``retryable`` and sends ``Retry-After: 1``.
* 429: write admission shed the request before parsing it.

Anything else (a 5xx, a transport error) is not replayed: the request may
have committed, and replaying an upsert can overwrite a newer write from
another writer.
"""

from __future__ import annotations

import json
import numbers
from dataclasses import dataclass
from typing import Any, Iterable, Iterator, Mapping, Optional

from .errors import OCError, OCProtocolError, OCRateLimitedError
from .iteration import BatchWriteError

#: The engine's body bound (``VEC_PUT_BULK_MAX_BODY_BYTES``).
MAX_BODY_BYTES = 64 * 1024 * 1024
#: The engine's vector cap per request (``VEC_PUT_BULK_MAX``).
MAX_VECTORS = 100_000
#: Default vectors per request.
DEFAULT_BATCH_SIZE = 1000
#: Default body bytes per request. A quarter of the engine's bound: the bound
#: is also the engine's whole in-flight write budget, so a body that size is
#: shed with 429 whenever any other write is in flight.
DEFAULT_MAX_BYTES = 16 * 1024 * 1024
#: Default retries per request for the two nothing-written answers.
DEFAULT_RETRIES = 3
#: The wait the engine names in ``Retry-After`` for ``vector_collection_changed``.
COLLECTION_CHANGED_WAIT_S = 1.0
_MIN_MAX_BYTES = 1024
_ITEM_KEYS = frozenset({"id", "embedding", "metadata"})


@dataclass(frozen=True)
class Batch:
    """One request: the input range it covers and its encoded body."""

    offset: int
    count: int
    body: bytes


def _dumps(value: Any) -> str:
    # The same encoding httpx 0.28 uses for ``json=``, so the size counted
    # here is the size sent. ``allow_nan=False``: JSON has no NaN.
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def check_limits(batch_size: int, max_bytes: int, retries: int) -> None:
    if type(batch_size) is not int or not 1 <= batch_size <= MAX_VECTORS:
        raise ValueError(f"batch_size must be an integer from 1 to {MAX_VECTORS}")
    if type(max_bytes) is not int or not _MIN_MAX_BYTES <= max_bytes <= MAX_BODY_BYTES:
        raise ValueError(f"max_bytes must be an integer from {_MIN_MAX_BYTES} to {MAX_BODY_BYTES}")
    if type(retries) is not int or not 0 <= retries <= 10:
        raise ValueError("retries must be an integer from 0 to 10")


def _item(value: Any) -> tuple[Any, Any, Any]:
    """``(id, embedding, metadata)`` from a mapping or a 2- or 3-tuple."""
    if isinstance(value, Mapping):
        unknown = set(value) - _ITEM_KEYS
        if unknown:
            raise ValueError(f"unknown vector field(s): {', '.join(sorted(map(str, unknown)))}")
        if "id" not in value or "embedding" not in value:
            raise ValueError("each vector needs 'id' and 'embedding'")
        return value["id"], value["embedding"], value.get("metadata")
    if isinstance(value, tuple) and len(value) in (2, 3):
        return value[0], value[1], value[2] if len(value) == 3 else None
    raise TypeError("each vector must be a mapping or an (id, embedding[, metadata]) tuple")


def _encode(value: Any, dim: Optional[int]) -> tuple[bytes, int]:
    """Encode one vector; return its bytes and its dimension."""
    vec_id, embedding, metadata = _item(value)
    if not isinstance(vec_id, str):
        raise TypeError("vector id must be a string")
    # Any iterable of real numbers, so a numpy array (whose float32 values
    # are ``numbers.Real`` but not ``float``) works without ``.tolist()``.
    if isinstance(embedding, (str, bytes, Mapping)) or not isinstance(embedding, Iterable):
        raise TypeError("embedding must be a sequence of numbers")
    floats = []
    for x in embedding:
        if isinstance(x, bool) or not isinstance(x, numbers.Real):
            raise TypeError("embedding must be a sequence of numbers")
        floats.append(float(x))
    if not floats:
        raise ValueError("embedding must not be empty")
    if dim is not None and len(floats) != dim:
        raise ValueError(f"embedding has {len(floats)} values, expected dim={dim}")
    item: dict[str, Any] = {"id": vec_id, "embedding": floats}
    if metadata is not None:
        if not isinstance(metadata, Mapping):
            raise TypeError("metadata must be a mapping")
        item["metadata"] = dict(metadata)
    return _dumps(item).encode("utf-8"), len(floats)


def _envelope(dim: int, fields: Mapping[str, Any]) -> bytes:
    """The body after the vectors array: ``],"dim":N,...}``."""
    tail: dict[str, Any] = {"dim": dim}
    tail.update({k: v for k, v in fields.items() if v is not None})
    return b"]," + _dumps(tail).encode("utf-8")[1:]


def plan(
    vectors: Iterable[Any], *, dim: Optional[int], fields: Mapping[str, Any],
    batch_size: int, max_bytes: int,
) -> Iterator[Batch]:
    """Yield request bodies over ``vectors``, lazily.

    A vector that cannot be encoded, or that alone exceeds ``max_bytes``,
    raises :class:`BatchWriteError` with outcome ``"not_sent"``; batches
    already yielded are unaffected."""
    if dim is not None and (type(dim) is not int or dim < 1):
        raise ValueError("dim must be a positive integer")
    source = iter(vectors)
    head = b'{"vectors":['
    tail: Optional[bytes] = None if dim is None else _envelope(dim, fields)
    items: list[bytes] = []
    size = 0  # bytes of the items and the commas between them
    offset = 0
    try:
        while True:
            try:
                value = next(source)
            except StopIteration:
                break
            except Exception as error:
                raise BatchWriteError(offset, len(items), "not_sent") from error
            try:
                encoded, seen_dim = _encode(value, dim)
                if dim is None:
                    dim = seen_dim
                    tail = _envelope(dim, fields)
                assert tail is not None
                if len(head) + len(encoded) + len(tail) > max_bytes:
                    raise ValueError(f"one vector encodes to more than max_bytes ({max_bytes})")
            except Exception as error:
                raise BatchWriteError(offset, len(items) + 1, "not_sent") from error
            grown = size + len(encoded) + (1 if items else 0)
            if items and len(head) + grown + len(tail) > max_bytes:
                yield Batch(offset, len(items), head + b",".join(items) + tail)
                offset += len(items)
                items, grown = [], len(encoded)
            items.append(encoded)
            size = grown
            if len(items) == batch_size:
                yield Batch(offset, len(items), head + b",".join(items) + tail)
                offset += len(items)
                items, size = [], 0
        if items:
            assert tail is not None
            yield Batch(offset, len(items), head + b",".join(items) + tail)
    finally:
        close = getattr(source, "close", None)
        if close is not None:
            close()


def nothing_written_wait(error: BaseException) -> Optional[float]:
    """Seconds to wait before resending, for an answer that wrote nothing.

    ``None`` for every other failure: it is not safe to resend."""
    if isinstance(error, OCRateLimitedError):
        return max(0.0, float(error.retry_after))
    if isinstance(error, OCError) and error.status == 409:
        body = error.body
        if isinstance(body, Mapping) and body.get("code") == "vector_collection_changed":
            return COLLECTION_CHANGED_WAIT_S
    return None


def ack(payload: Any, count: int) -> tuple[int, int]:
    """``(inserted, elapsed_ms)`` from a put_bulk response, checked."""
    inserted = payload.get("inserted") if isinstance(payload, Mapping) else None
    elapsed = payload.get("elapsed_ms") if isinstance(payload, Mapping) else None
    if type(inserted) is not int or not 0 <= inserted <= count:
        raise OCProtocolError("put_bulk response must contain a valid inserted count")
    if type(elapsed) is not int or elapsed < 0:
        raise OCProtocolError("put_bulk response must contain a valid elapsed_ms")
    return inserted, elapsed
