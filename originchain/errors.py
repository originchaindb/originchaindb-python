"""Exception hierarchy for the Python client.

All OC errors derive from :class:`OCError` so callers can catch the base
class. Specific subclasses let callers branch on retryability:

- :class:`OCAuthError` (401 / 403) - DON'T retry, the bearer is wrong.
- :class:`OCPaymentRequiredError` (402) - DON'T retry, an add-on is
  required to call this endpoint.
- :class:`OCNotFoundError` (404) - DON'T retry, the resource doesn't exist.
- :class:`OCValidationError` (400) - DON'T retry, the request is malformed.
- :class:`OCRateLimitedError` (429) - DO retry after ``Retry-After``.
- :class:`OCServerError` (5xx) - MAY retry with backoff if idempotent.
- :class:`OCConfigError` - a connection setting was refused before any
  request was sent (for example a plain ``http://`` ``OC_URL``).
- :class:`OCReplicationDegraded` - write succeeded, but sync-replication
  timed out. Set on the response, not raised. Callers can opt to log /
  page on this signal.
"""

from __future__ import annotations

from typing import Any, Mapping, Optional


class OCError(Exception):
    """Base for every error raised by this client."""

    def __init__(self, message: str, *, status: Optional[int] = None, body: Any = None):
        super().__init__(message)
        self.status = status
        self.body = body
        #: The engine's id for the request (``X-OC-Request-Id``), when it
        #: answered. Quote it in a support request: it names the exact record.
        self.request_id: str | None = None
        #: The id this client sent for the call (``X-OC-Logical-Request-Id``),
        #: the same on every retry of it.
        self.logical_request_id: str | None = None


class OCAuthError(OCError):
    """401 / 403. Bearer is missing, wrong, or not scoped to this tenant."""


class OCProtocolError(OCError, ValueError):
    """The server response does not match the supported response contract."""


def _batch_reason(raw: Mapping[str, Any]) -> Optional[str]:
    """The server's reason for a failed batch, from the batch or a nested entry."""
    if raw.get("error"):
        return str(raw["error"])
    for child in raw.get("results") or []:
        reason = _batch_reason(child) if isinstance(child, Mapping) else None
        if reason:
            return reason
    return None


def _rolled_back(raw: Mapping[str, Any]) -> Optional[bool]:
    value = raw.get("rolled_back")
    return value if isinstance(value, bool) else None


def _batch_failure(raw: Mapping[str, Any]) -> str:
    """What failed, whether the batch was rolled back, and the server's note."""
    message = "SQL batch contains a failed statement"
    reason = _batch_reason(raw)
    if reason:
        message += f": {reason.rstrip('.')}"
    rolled_back = _rolled_back(raw)
    if rolled_back is None:
        message += ". Rolled back: not reported, so check what was kept before retrying."
    else:
        message += f". Rolled back: {'yes' if rolled_back else 'no'}."
    if raw.get("note"):
        message += f" Server note: {raw['note']}"
    return message


class OCBatchError(OCError):
    """A SQL batch stopped after a failure. ``result`` retains partial results.

    The message carries the server's reason. Check ``rolled_back`` before
    deciding whether to retry: after a rollback, ``result.results`` still shows
    what each statement did while it ran, not what was kept.
    """

    def __init__(self, result: Any):
        raw = getattr(result, "raw", None)
        raw = raw if isinstance(raw, Mapping) else {}
        super().__init__(_batch_failure(raw), status=200)
        self.result = result
        #: ``True`` when the server rolled the batch back, ``None`` when it did
        #: not say. A schema change or ``COMMIT`` inside the batch stays applied
        #: even then: ``result.raw["committed_through"]``, when present, is the
        #: number of the last statement that was kept.
        self.rolled_back: Optional[bool] = _rolled_back(raw)


class OCPaymentRequiredError(OCError):
    """402. The endpoint is gated behind an add-on the tenant hasn't
    purchased. The 402 body shape is:

    .. code-block:: json

        {
          "error": "addon_required",
          "addon": "vector-search",
          "name":  "Vector Search",
          "monthly_usd": 49,
          "preview": false,
          "enterprise_only": false,
          "purchase_url": "https://app.originchain.ai/billing/addons?enable=vector-search",
          "msg": "This endpoint requires the Vector Search add-on. ..."
        }

    Surfaced to callers as attributes so they don't have to dig into
    ``.body`` themselves. ``addon`` / ``name`` / ``monthly_usd`` /
    ``preview`` / ``enterprise_only`` / ``purchase_url`` / ``msg`` are
    populated when the server returns the canonical body and ``None``
    otherwise."""

    def __init__(self, message: str, **kwargs: Any):
        super().__init__(message, **kwargs)
        body = self.body if isinstance(self.body, dict) else {}
        self.addon: Optional[str] = body.get("addon")
        self.name: Optional[str] = body.get("name")
        self.monthly_usd: Optional[float] = body.get("monthly_usd")
        self.preview: Optional[bool] = body.get("preview")
        self.enterprise_only: Optional[bool] = body.get("enterprise_only")
        self.purchase_url: Optional[str] = body.get("purchase_url")
        self.msg: Optional[str] = body.get("msg")


class OCNotFoundError(OCError):
    """404. The schema / row / instance doesn't exist."""


class OCValidationError(OCError):
    """400. The request body or query parameters are malformed."""


class OCRateLimitedError(OCError):
    """429. The token's bucket is exhausted. ``retry_after`` is in seconds."""

    def __init__(self, message: str, *, retry_after: float = 1.0, **kwargs: Any):
        super().__init__(message, **kwargs)
        self.retry_after = retry_after


class OCServerError(OCError):
    """5xx. Server-side failure; retryable for idempotent ops."""


class OCConfigError(OCError, ValueError):
    """The client was given a connection setting it will not use, such as an
    ``OC_URL`` that is plain ``http://`` to a host other than this machine, or
    an empty ``OC_TOKEN``. Raised before any request is sent. Also a
    :class:`ValueError`, like the client's other option checks."""


class OCReplicationDegraded(Warning):
    """The leader returned 200 but the follower didn't ack within the
    ``--sync-timeout-ms`` window. Surfaced as a warning rather than an
    error because the write IS durable on the leader - a follower lag
    or fence is the real cause and should be paged separately."""


# ── Spec-style aliases ────────────────────────────────────────────────
# The typed-namespace surface (``client.sql.query`` / ``client.vector.*``
# / etc.) documents 4xx errors as ``OriginChainBadRequest`` and 5xx as
# ``OriginChainServerError``. Map both to the existing typed classes so
# `except OriginChainBadRequest` works the same way callers expect from
# the spec, AND `except OCValidationError` keeps working for legacy
# call-sites. Aliases (not subclasses) so `isinstance` checks against
# either name behave identically.

OriginChainBadRequest = OCValidationError
OriginChainServerError = OCServerError
