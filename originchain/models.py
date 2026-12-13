"""Typed dataclass models for the SQL / vector / FTS / graph surfaces.

These mirror the JSON wire shapes emitted by ``oc-http``'s preview
endpoints (see ``backend/crates/oc-http/src/preview_endpoints.rs``).
Field names match the wire snake_case verbatim. Every dataclass is
``frozen=True`` so they're hashable and immutable - callers can stash
results in ``set`` / ``dict`` keys without worrying about mutation.

Decoders (``_from_payload`` classmethods) are kept tolerant of extra
fields so a server-side addition doesn't immediately break old clients
- unknown keys get dropped, known keys are coerced to the declared type
where it's cheap (e.g. ``int`` from ``float`` for depths, ``str`` from
non-string PKs that the substrate handed back as a JSON-stringified
fallback). If the server changes the shape in a non-backward-compatible
way, the SDK gets bumped major.
"""

from __future__ import annotations

from .integration import map_rows as _map_rows
from typing import Callable, TypeVar

from dataclasses import dataclass, field
from typing import Any, Mapping, Optional, Tuple, Union

_RowT = TypeVar("_RowT")


# ─────────────────────────── SQL ───────────────────────────


@dataclass(frozen=True)
class SqlSelect:
    """``{"kind": "select", "rows": [...]}``. The substrate ran a SELECT
    against the row k/v store. Row keys follow the server's projection.
    ``column_types`` is its optional output-name-to-type map. Explicitly
    typed floating specials are decoded; other cell values are preserved.
    """

    rows: Tuple[Any, ...]
    kind: str = "select"
    column_types: Optional[dict[str, str]] = None


@dataclass(frozen=True)
class SqlInsert:
    """INSERT result. ``inserted`` confirms the count when the server emits it.

    Older engines returned translated ``rows`` without executing them. An
    absent count is unknown, not proof that those rows were written. The SDK
    never automatically replays a translated write.
    """

    schema: str
    rows: Tuple[Any, ...]
    kind: str = "insert"
    inserted: Optional[int] = None


@dataclass(frozen=True)
class SqlDelete:
    """DELETE result with server-reported affected and transaction-buffer counts.

    ``rows_affected=None`` means the response did not confirm execution. Older
    engines may only translate the statement. ``rows_buffered`` describes an
    open transaction and must not be treated as a committed deletion.
    ``pk`` is absent for bulk deletions and is then ``None``.
    """

    schema: str
    pk: Optional[str] = None
    kind: str = "delete"
    rows_affected: Optional[int] = None
    rows_buffered: Optional[int] = None


SqlResponse = Union[SqlSelect, SqlInsert, SqlDelete]


def _optional_row_count(payload: Mapping[str, Any], field: str) -> Optional[int]:
    value = payload.get(field)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"invalid SQL response {field}: expected a nonnegative integer")
    return value


def _sql_column_types(payload: Mapping[str, Any]) -> Optional[dict[str, str]]:
    """Preserve valid server metadata without guessing from a cell's text."""
    raw = payload.get("column_types")
    if not isinstance(raw, Mapping) or any(
        not isinstance(key, str) or not isinstance(value, str) for key, value in raw.items()
    ):
        return None
    return dict(raw)


def _decode_sql_rows(
    payload: Mapping[str, Any], column_types: Optional[dict[str, str]],
) -> list[Any]:
    rows = list(payload.get("rows", []))
    if not column_types:
        return rows
    # PostgreSQL floating type names only. Numeric and temporal specials, text,
    # unknown types and responses without metadata remain their exact JSON value.
    floating = {name for name, kind in column_types.items()
                if kind.strip().lower() in {"double precision", "real", "float4", "float8"}}
    if not floating:
        return rows
    decoded = []
    for row in rows:
        if not isinstance(row, dict):
            decoded.append(row)
            continue
        copy = dict(row)
        for name in floating:
            value = copy.get(name)
            if isinstance(value, str) and value in {"NaN", "Infinity", "-Infinity"}:
                copy[name] = float(value)
        decoded.append(copy)
    return decoded


#: Replies that wrote nothing. An unknown kind counts as a write.
_READ_KINDS = frozenset({"select", "explain", "set", "maintenance"})


def _reply_kinds(payload: Mapping[str, Any]) -> set[Any]:
    """The reply's kind, or the kinds of every statement of a batch."""
    if payload.get("kind") != "batch":
        return {payload.get("kind")}
    return {kind for child in payload.get("results") or [] if isinstance(child, Mapping)
            for kind in _reply_kinds(child)}


def _already_ran(payload: Mapping[str, Any]) -> str:
    """What a caller who expected a SELECT must know: the server ran the
    statement before it replied, so sending it again can write twice."""
    from .errors import _batch_failure, _batch_reason

    if _batch_reason(payload) or payload.get("stopped_on_error"):
        return _batch_failure(payload)
    kinds = _reply_kinds(payload)
    if "tx" in kinds:
        outcome = "The server has already run it: check what was committed before sending it again."
    elif kinds and kinds <= _READ_KINDS:
        outcome = "The server reported no write."
    else:
        outcome = "The statement WAS applied: do not retry it."
    return f"{outcome} Use sql.run for this statement."


def _decode_sql_response(payload: Mapping[str, Any]) -> SqlResponse:
    """Tagged-union decode. ``kind`` discriminates on the wire."""
    kind = payload.get("kind")
    if kind == "select":
        column_types = _sql_column_types(payload)
        return SqlSelect(rows=tuple(_decode_sql_rows(payload, column_types)),
                         column_types=column_types)
    if kind == "insert":
        return SqlInsert(
            schema=str(payload["schema"]),
            rows=tuple(payload.get("rows", [])),
            inserted=_optional_row_count(payload, "inserted"),
        )
    if kind == "delete":
        return SqlDelete(
            schema=str(payload["schema"]),
            pk=str(payload["pk"]) if payload.get("pk") is not None else None,
            rows_affected=_optional_row_count(payload, "rows_affected"),
            rows_buffered=_optional_row_count(payload, "rows_buffered"),
        )
    from .errors import OCProtocolError

    raise OCProtocolError(  # also a ValueError
        f"unknown SQL response kind: {kind!r}. {_already_ran(payload)}", status=200, body=payload
    )


# ─────────────────────────── Vector ───────────────────────────


@dataclass(frozen=True)
class VectorHit:
    """One topk hit: ``{"id": "...", "score": 0.93}``. Score semantics
    depend on the metric the index was built with - cosine and dot
    return higher-is-closer, l2 returns lower-is-closer. The SDK doesn't
    re-sort or normalise; the substrate already returns hits in the
    right order for the metric."""

    id: str
    score: float

    @classmethod
    def _from_payload(cls, payload: Mapping[str, Any]) -> "VectorHit":
        return cls(id=str(payload["id"]), score=float(payload["score"]))


# ─────────────────────────── Full-text ───────────────────────────


@dataclass(frozen=True)
class FtsHit:
    """One BM25-ranked hit: ``{"doc_id": "...", "score": 4.21}``.

    Boolean / phrase mode return ``doc_id`` only; ``score`` is set to
    ``0.0`` in those modes so the dataclass shape is uniform."""

    doc_id: str
    score: float = 0.0

    @classmethod
    def _from_ranked(cls, payload: Mapping[str, Any]) -> "FtsHit":
        return cls(doc_id=str(payload["doc_id"]), score=float(payload["score"]))

    @classmethod
    def _from_doc_id(cls, doc_id: str) -> "FtsHit":
        return cls(doc_id=doc_id, score=0.0)


# ─────────────────────────── Graph ───────────────────────────


@dataclass(frozen=True)
class Neighbor:
    """One neighbour PK from ``/graph/:schema/neighbors`` or
    ``/graph/:schema/reverse``. ``depth`` is always ``1`` for these
    one-hop endpoints; BFS hits use :class:`GraphBfsHit` instead."""

    pk: str
    depth: int = 1


@dataclass(frozen=True)
class GraphBfsHit:
    """``{"pk": "...", "depth": N}`` returned by ``/graph/:schema/bfs``.
    ``depth`` is the BFS distance from the source PK."""

    pk: str
    depth: int

    @classmethod
    def _from_payload(cls, payload: Mapping[str, Any]) -> "GraphBfsHit":
        return cls(pk=str(payload["pk"]), depth=int(payload["depth"]))


@dataclass(frozen=True)
class GraphPath:
    """``/graph/:schema/path`` response. ``reachable`` is the only field
    the substrate returns in v0 - the actual path itself is not
    materialised. v1 will surface the edge list."""

    reachable: bool


@dataclass(frozen=True)
class DijkstraResult:
    """``/graph/:schema/dijkstra`` response. ``cost`` is ``None`` when
    the destination is unreachable from the source under the supplied
    weight function, otherwise the total weight along the cheapest
    path."""

    cost: Optional[float]


# ─────────────────────────── Typed-namespace v1 shapes ───────────────────────
# Added 2026-06-07 alongside the `client.sql` / `client.vector` /
# `client.fts` / `client.graph` typed namespace surface. The legacy
# dataclasses above are kept verbatim so existing call-sites
# (`client.sql(...)`, `client.vector_topk(...)`, `client.graph.bfs(...)`)
# don't break — these new shapes wrap richer responses (rows + columns
# for SQL, hits + facets for FTS, nodes + cost for paths) that the
# legacy methods didn't surface.


@dataclass(frozen=True)
class SqlResult:
    """SELECT-shape response with both rows and an optional column list.

    ``rows`` preserves the server's keys and values, except explicitly typed
    floating specials become Python floats. ``column_types`` is the optional
    output-name-to-type map; unknown or missing types do not cause coercion.
    ``columns``
    is the projection order when the server emits it (the preview
    ``/sql`` endpoint does not always include a separate columns array;
    when absent, fall back to ``list(row.keys())`` on the first row)."""

    rows: list[dict[str, Any]]
    columns: Optional[list[str]] = None
    column_types: Optional[dict[str, str]] = None


    def map_rows(self, decode: Callable[[Mapping[str, Any]], _RowT]) -> list[_RowT]:
        """Map independent row copies using an application decoder or validator."""
        return _map_rows(self.rows, decode)


def _decode_sql_result(payload: Mapping[str, Any]) -> SqlResult:
    if payload.get("kind") not in (None, "select"):
        from .errors import OCValidationError

        raise OCValidationError(
            f"sql.query expected SELECT, got kind={payload.get('kind')!r}. {_already_ran(payload)}",
            status=200, body=payload,
        )
    column_types = _sql_column_types(payload)
    rows = [dict(row) if isinstance(row, dict) else {"value": row}
            for row in _decode_sql_rows(payload, column_types)]
    columns_raw = payload.get("columns")
    columns = [str(column) for column in columns_raw] if isinstance(columns_raw, list) else None
    if columns is None and rows:
        columns = list(rows[0].keys())
    return SqlResult(rows=rows, columns=columns, column_types=column_types)


@dataclass(frozen=True)
class SqlExecResult:
    """SQL result counts reported by the server, never inferred from statement type.

    ``None`` means no execution count was returned. In particular, a legacy
    translation or an open transaction's buffered rows do not prove a write
    was committed. The SDK does not issue a follow-up write automatically.
    """

    kind: str
    rows_affected: Optional[int] = None
    schema: Optional[str] = None
    rows_buffered: Optional[int] = None
    rows: list[dict[str, Any]] = field(default_factory=list)
    columns: Optional[list[str]] = None
    column_types: Optional[dict[str, str]] = None
    results: list[SqlExecResult] = field(default_factory=list)
    stopped_on_error: bool = False
    raw: dict[str, Any] = field(default_factory=dict, repr=False, compare=False)

    @property
    def failed(self) -> bool:
        """Whether this result or a nested statement reports a failure."""
        return (self.stopped_on_error or self.kind == "error" or "error" in self.raw
                or any(result.failed for result in self.results))


    def map_rows(self, decode: Callable[[Mapping[str, Any]], _RowT]) -> list[_RowT]:
        """Map independent row copies using an application decoder or validator."""
        return _map_rows(self.rows, decode)


def _decode_sql_exec_response(payload: Mapping[str, Any]) -> SqlExecResult:
    """Decode the complete SQL envelope without guessing whether a write committed.

    Unknown statement kinds and additional fields survive in ``raw``. Numeric
    and temporal strings retain their wire representation. A failed batch is
    returned by this decoder so the caller can attach all partial results to an
    OCBatchError; it must never be silently treated as an empty success.
    """
    if not isinstance(payload, Mapping) or not isinstance(payload.get("kind"), str):
        from .errors import OCProtocolError
        raise OCProtocolError("SQL response must be an object with a string kind")
    kind = payload["kind"]
    rows = payload.get("rows", [])
    results = payload.get("results", [])
    stopped = payload.get("stopped_on_error", False)
    if (not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows)
            or not isinstance(results, list) or not isinstance(stopped, bool)):
        from .errors import OCProtocolError
        raise OCProtocolError("SQL response contains invalid rows, results or batch state")
    columns = payload.get("columns", payload.get("returning"))
    if columns is not None and (not isinstance(columns, list)
                               or any(not isinstance(c, str) for c in columns)):
        from .errors import OCProtocolError
        raise OCProtocolError("SQL response columns must be an array of strings")
    count = _optional_row_count(payload, "rows_affected")
    if count is None and kind == "insert":
        count = _optional_row_count(payload, "inserted")
    if count is None and kind == "select":
        count = 0
    children = []
    for child in results:
        if not isinstance(child, Mapping):
            from .errors import OCProtocolError
            raise OCProtocolError("SQL batch result must be an object")
        # Error entries can omit kind. Preserve their full envelope for callers.
        if "error" in child and "kind" not in child:
            children.append(SqlExecResult(kind="error", raw=dict(child)))
        else:
            children.append(_decode_sql_exec_response(child))
    return SqlExecResult(
        kind=kind, rows_affected=count, schema=payload.get("schema"),
        rows_buffered=_optional_row_count(payload, "rows_buffered"),
        rows=[dict(row) for row in rows], columns=columns,
        column_types=_sql_column_types(payload), results=children,
        stopped_on_error=stopped, raw=dict(payload),
    )


@dataclass(frozen=True)
class FacetBucket:
    """One bucket in a facet aggregation. Wire shape: ``{"value": "...",
    "count": N}``. Mirrors ``oc_fulltext::FacetBucket`` directly."""

    value: str
    count: int

    @classmethod
    def _from_payload(cls, payload: Mapping[str, Any]) -> "FacetBucket":
        return cls(value=str(payload["value"]), count=int(payload["count"]))


@dataclass(frozen=True)
class FtsHitWithHighlights:
    """One BM25 hit with optional per-field highlight snippets. Boolean /
    phrase modes produce this dataclass too with ``score=0.0`` and no
    highlights so the typed-namespace shape stays uniform.

    Distinct from the legacy :class:`FtsHit` (which doesn't carry
    highlights) so callers can keep importing the simpler shape from
    pre-typed-namespace code without picking up a wider interface."""

    doc_id: str
    score: float
    highlights: Optional[dict[str, list[str]]] = None

    @classmethod
    def _from_ranked(cls, payload: Mapping[str, Any]) -> "FtsHitWithHighlights":
        return cls(doc_id=str(payload["doc_id"]), score=float(payload["score"]))

    @classmethod
    def _from_enriched(cls, payload: Mapping[str, Any]) -> "FtsHitWithHighlights":
        hl_raw = payload.get("highlights") or {}
        hl: Optional[dict[str, list[str]]] = (
            {str(k): [str(s) for s in v] for k, v in hl_raw.items()} if hl_raw else None
        )
        return cls(
            doc_id=str(payload["doc_id"]),
            score=float(payload["score"]),
            highlights=hl,
        )

    @classmethod
    def _from_doc_id(cls, doc_id: str) -> "FtsHitWithHighlights":
        return cls(doc_id=doc_id, score=0.0, highlights=None)


@dataclass(frozen=True)
class FtsResult:
    """Container for the BM25 / boolean / phrase response. ``hits`` is
    always populated; ``facets`` is populated only when the caller
    passed ``facets=[...]`` and the server returned the enriched
    envelope (``{hits: [...], facets: {field: [...]}}``)."""

    hits: list[FtsHitWithHighlights]
    facets: Optional[dict[str, list[FacetBucket]]] = None
    raw: Any = field(default=None, repr=False, compare=False)


@dataclass(frozen=True)
class Path:
    """One ranked graph path. ``nodes`` is the decoded PK label list,
    source first; ``cost`` is the sum of edge weights along the path
    (defaults to hop count when the relation has no weight column)."""

    nodes: list[str]
    cost: float

    @classmethod
    def _from_payload(cls, payload: Mapping[str, Any]) -> "Path":
        nodes = [str(n) for n in payload.get("nodes", [])]
        return cls(nodes=nodes, cost=float(payload.get("cost", 0.0)))


@dataclass(frozen=True)
class InstallCentroidsResult:
    """``/vector/:table/install-centroids`` response. Echoes the number
    of partitions installed and the vector dimensionality the server
    accepted, so callers can sanity-check against their corpus shape."""

    installed: bool
    partitions: int
    dim: int

    @classmethod
    def _from_payload(cls, payload: Mapping[str, Any]) -> "InstallCentroidsResult":
        return cls(
            installed=bool(payload.get("installed", True)),
            partitions=int(payload.get("partitions", 0)),
            dim=int(payload.get("dim", 0)),
        )


# ─────────────────── 0.5 additions (2026-06-08) ───────────────────
# Wraps engine endpoints that landed after the 0.4.0 typed-namespace
# batch (commit 6b2f0046). Each dataclass mirrors the wire shape from
# the named handler in `backend/crates/oc-http/src/handlers/`; field
# names match snake_case verbatim.


@dataclass(frozen=True)
class VectorDeleteResult:
    """``DELETE /vector/:table/:vec_id`` response. The handler returns
    ``{"deleted": true}`` on a real removal and ``{"deleted": false}``
    on an idempotent missing-row no-op — never 404, so callers don't
    have to swallow not-found in cleanup paths."""

    deleted: bool

    @classmethod
    def _from_payload(cls, payload: Mapping[str, Any]) -> "VectorDeleteResult":
        return cls(deleted=bool(payload.get("deleted", False)))


@dataclass(frozen=True)
class VectorDeleteBulkResult:
    """``POST /vector/:table/delete-bulk`` response. ``deleted_count``
    counts ids that were live before the call; ``missing_count`` counts
    ids that were already absent. Sum may be less than ``len(ids)``
    after dedup — the server collapses duplicate ids in one batch."""

    deleted_count: int
    missing_count: int

    @classmethod
    def _from_payload(cls, payload: Mapping[str, Any]) -> "VectorDeleteBulkResult":
        return cls(
            deleted_count=int(payload.get("deleted_count", 0)),
            missing_count=int(payload.get("missing_count", 0)),
        )


@dataclass(frozen=True)
class VectorPutBulkResult:
    """What ``client.vector.put_bulk`` wrote. ``inserted`` sums the engine's
    per-request ``inserted`` (duplicate ids inside one request each count, and
    the last one wins). ``requests`` is how many requests committed, and
    ``elapsed_ms`` sums the engine's own time for them."""

    inserted: int
    requests: int
    elapsed_ms: int


@dataclass(frozen=True)
class IvfRebalanceStatus:
    """``GET /vector/:table/ivf-rebalance-status`` response. ``action``
    is one of ``"none" | "recommended" | "required"``; nothing is
    auto-triggered server-side — the operator reads this and decides
    whether to call ``train_and_install_centroids`` again."""

    total_live: int
    partitions: int
    live_per_cell: list[int]
    skew: float
    action: str

    @classmethod
    def _from_payload(cls, payload: Mapping[str, Any]) -> "IvfRebalanceStatus":
        raw_action = payload.get("action", "none")
        # Server emits the action as a serde-tagged string ("None" /
        # "Recommended" / "Required" or the snake_case equivalent
        # depending on the serde-rename in oc_vector::RebalanceAction).
        # Normalise to lowercase snake_case so SDK callers see a single
        # vocabulary regardless of the server's serde-attr choices.
        action_str = str(raw_action).lower()
        return cls(
            total_live=int(payload.get("total_live", 0)),
            partitions=int(payload.get("partitions", 0)),
            live_per_cell=[int(c) for c in payload.get("live_per_cell", [])],
            skew=float(payload.get("skew", 0.0)),
            action=action_str,
        )


@dataclass(frozen=True)
class TrainAndInstallCentroidsResult:
    """``POST /vector/:table/train-and-install-centroids`` response.
    Carries both training diagnostics (``iterations`` / ``converged``
    / ``last_max_shift`` / ``training_corpus_size``) and the install
    outcome (``installed`` / ``partitions`` / ``dim``)."""

    trained: bool
    installed: bool
    partitions: int
    dim: int
    iterations: int
    converged: bool
    last_max_shift: float
    training_corpus_size: int

    @classmethod
    def _from_payload(
        cls, payload: Mapping[str, Any]
    ) -> "TrainAndInstallCentroidsResult":
        return cls(
            trained=bool(payload.get("trained", False)),
            installed=bool(payload.get("installed", False)),
            partitions=int(payload.get("partitions", 0)),
            dim=int(payload.get("dim", 0)),
            iterations=int(payload.get("iterations", 0)),
            converged=bool(payload.get("converged", False)),
            last_max_shift=float(payload.get("last_max_shift", 0.0)),
            training_corpus_size=int(payload.get("training_corpus_size", 0)),
        )


@dataclass(frozen=True)
class CentroidsPreview:
    """``GET /vector/:table/centroids`` response. ``installed=False``
    when no centroids have been installed yet; ``centroids_preview`` is
    a truncated peek (server-side cap is 4 centroids × first 8 dims)
    so the response stays cheap even at production dimensionality."""

    installed: bool
    partitions: int
    dim: int
    centroids_preview: list[list[float]]

    @classmethod
    def _from_payload(cls, payload: Mapping[str, Any]) -> "CentroidsPreview":
        raw_preview = payload.get("centroids_preview", [])
        preview: list[list[float]] = [
            [float(x) for x in row] for row in raw_preview
        ]
        return cls(
            installed=bool(payload.get("installed", False)),
            partitions=int(payload.get("partitions", 0)),
            dim=int(payload.get("dim", 0)),
            centroids_preview=preview,
        )


@dataclass(frozen=True)
class GraphEmbeddingHit:
    """One ``(pk, score)`` row from the persisted-embedding topk
    endpoints (``/graph/:schema/node2vec/:rel/topk`` and the GraphSAGE
    sibling). Score semantics follow the metric: cosine/dot are
    higher-is-closer; l2/manhattan are lower-is-closer."""

    pk: str
    score: float

    @classmethod
    def _from_payload(cls, payload: Mapping[str, Any]) -> "GraphEmbeddingHit":
        return cls(pk=str(payload["pk"]), score=float(payload["score"]))


@dataclass(frozen=True)
class GraphSageResult:
    """``POST /graph/:schema/graphsage`` response. ``embeddings`` is the
    ``{pk_label: [..f32..]}`` map the server returned (decoded via the
    same ``decode_pk_label`` path every graph endpoint uses).
    ``persisted`` mirrors the request's ``persist`` flag — when ``True``
    the sibling ``/graphsage/:rel/topk`` endpoint becomes callable."""

    embeddings: dict[str, list[float]]
    vocab_size: int
    training_pairs: int
    final_loss: float
    embedding_dim: int
    feature_dim: int
    persisted: bool

    @classmethod
    def _from_payload(cls, payload: Mapping[str, Any]) -> "GraphSageResult":
        raw_emb = payload.get("embeddings", {})
        emb: dict[str, list[float]] = {
            str(k): [float(x) for x in v] for k, v in raw_emb.items()
        }
        return cls(
            embeddings=emb,
            vocab_size=int(payload.get("vocab_size", 0)),
            training_pairs=int(payload.get("training_pairs", 0)),
            final_loss=float(payload.get("final_loss", 0.0)),
            embedding_dim=int(payload.get("embedding_dim", 0)),
            feature_dim=int(payload.get("feature_dim", 0)),
            persisted=bool(payload.get("persisted", False)),
        )


@dataclass(frozen=True)
class MaterializedViewInstallResult:
    """``POST /sql/materialized-views`` response. ``rows_materialized``
    and ``bytes_written`` describe the snapshot the executor just
    stamped; ``refresh_ts`` is the server-side unix-epoch second at
    which the snapshot was taken."""

    name: str
    rows_materialized: int
    bytes_written: int
    refresh_ts: int

    @classmethod
    def _from_payload(
        cls, payload: Mapping[str, Any]
    ) -> "MaterializedViewInstallResult":
        return cls(
            name=str(payload.get("name", "")),
            rows_materialized=int(payload.get("rows_materialized", 0)),
            bytes_written=int(payload.get("bytes_written", 0)),
            refresh_ts=int(payload.get("refresh_ts", 0)),
        )


@dataclass(frozen=True)
class MaterializedViewRefreshResult:
    """``POST /sql/materialized-views/:name/refresh`` response. Same
    shape as :class:`MaterializedViewInstallResult` — every refresh
    atomically overwrites the prior snapshot."""

    name: str
    rows_materialized: int
    bytes_written: int
    refresh_ts: int

    @classmethod
    def _from_payload(
        cls, payload: Mapping[str, Any]
    ) -> "MaterializedViewRefreshResult":
        return cls(
            name=str(payload.get("name", "")),
            rows_materialized=int(payload.get("rows_materialized", 0)),
            bytes_written=int(payload.get("bytes_written", 0)),
            refresh_ts=int(payload.get("refresh_ts", 0)),
        )


@dataclass(frozen=True)
class MaterializedViewRows:
    """``GET /sql/materialized-views/:name`` response. ``rows`` carries
    the rmp-decoded row bundle the executor stamped at the last
    refresh; the shape is whatever the original SELECT projected."""

    name: str
    rows: list[Any]

    @classmethod
    def _from_payload(cls, payload: Mapping[str, Any]) -> "MaterializedViewRows":
        rows = payload.get("rows", [])
        return cls(
            name=str(payload.get("name", "")),
            rows=list(rows),
        )


@dataclass(frozen=True)
class TenantConfigSnapshot:
    """``GET / POST /v1/admin/tenants/:tenant/config`` response.
    ``replication_mode`` is one of ``"active_passive"`` (today's default,
    direct-WAL writes) or ``"raft_quorum"`` (Phase D consensus path).
    ``installed`` is ``True`` on the install response and ``None`` on
    the read response — the same shape serves both endpoints."""

    replication_mode: str
    installed: Optional[bool] = None

    @classmethod
    def _from_payload(cls, payload: Mapping[str, Any]) -> "TenantConfigSnapshot":
        inst = payload.get("installed")
        return cls(
            replication_mode=str(payload.get("replication_mode", "active_passive")),
            installed=None if inst is None else bool(inst),
        )


@dataclass(frozen=True)
class VectorHitV2:
    """Typed-namespace VectorHit. Distinct from the legacy
    :class:`VectorHit` because it also surfaces server-returned
    metadata (cosine-similar callers often want the original tag /
    source URL alongside the score). ``vec_id`` mirrors the spec field
    name; ``id`` is exposed as a property alias for legacy code."""

    vec_id: str
    score: float
    metadata: Optional[dict[str, Any]] = None
    raw: dict[str, Any] = field(default_factory=dict, repr=False, compare=False)

    @property
    def id(self) -> str:
        return self.vec_id

    @classmethod
    def _from_payload(cls, payload: Mapping[str, Any]) -> "VectorHitV2":
        md_raw = payload.get("metadata")
        md: Optional[dict[str, Any]] = dict(md_raw) if isinstance(md_raw, dict) else None
        return cls(
            vec_id=str(payload.get("id") or payload.get("vec_id")),
            score=float(payload["score"]),
            metadata=md,
            raw=dict(payload),
        )


# ─────────────────────────── Usage / configuration ───────────────────────────


@dataclass(frozen=True)
class TenantConfiguration:
    """Neutral, spec-based compute configuration from ``GET
    $OC_URL/usage``.

    This REPLACES the internal weather codename (thunder/storm/cyclone/…)
    the engine used to surface - the SDK never exposes that codename.
    ``slug`` is the stable machine id (``entry`` / ``standard`` /
    ``advanced`` / ``custom``); ``label`` is display text such as
    ``"4 vCPU / 16 GB, HA"``. Quantitative fields and ``monthly_price``
    are ``None`` for the sales-sized ``custom`` configuration."""

    slug: str
    label: str
    ha: bool
    vcpu: Optional[int] = None
    ram_gb: Optional[int] = None
    storage_gb: Optional[int] = None
    monthly_price: Optional[int] = None

    @classmethod
    def _from_payload(cls, p: Mapping[str, Any]) -> "TenantConfiguration":
        return cls(
            slug=str(p.get("slug", "")),
            label=str(p.get("label", "")),
            ha=bool(p.get("ha", False)),
            vcpu=int(p["vcpu"]) if p.get("vcpu") is not None else None,
            ram_gb=int(p["ram_gb"]) if p.get("ram_gb") is not None else None,
            storage_gb=int(p["storage_gb"]) if p.get("storage_gb") is not None else None,
            monthly_price=(
                int(p["monthly_price"]) if p.get("monthly_price") is not None else None
            ),
        )


@dataclass(frozen=True)
class TenantUsage:
    """Response of the engine's ``GET $OC_URL/usage``.

    ``tier`` is the neutral configuration slug (``entry`` / ``standard``
    / ``advanced`` / ``custom``) - never the internal weather codename,
    which the SDK does not expose. Prefer ``configuration`` for the full
    spec + list price. ``tier``, ``configuration``, and ``limits`` are
    all ``None`` in legacy per-addon mode."""

    tenant: str
    used: Mapping[str, Any]
    tier: Optional[str] = None
    configuration: Optional[TenantConfiguration] = None
    limits: Optional[Mapping[str, Any]] = None
    schemas: Tuple[Any, ...] = ()

    @classmethod
    def _from_payload(cls, p: Mapping[str, Any]) -> "TenantUsage":
        cfg = p.get("configuration")
        limits = p.get("limits")
        return cls(
            tenant=str(p.get("tenant", "")),
            used=dict(p.get("used", {})),
            tier=str(p["tier"]) if p.get("tier") is not None else None,
            configuration=(
                TenantConfiguration._from_payload(cfg)
                if isinstance(cfg, Mapping)
                else None
            ),
            limits=dict(limits) if isinstance(limits, Mapping) else None,
            schemas=tuple(p.get("schemas", ()) or ()),
        )


__all__ = [
    "SqlSelect",
    "SqlInsert",
    "SqlDelete",
    "SqlResponse",
    "SqlResult",
    "SqlExecResult",
    "VectorHit",
    "VectorHitV2",
    "FtsHit",
    "FtsHitWithHighlights",
    "FtsResult",
    "FacetBucket",
    "Neighbor",
    "GraphBfsHit",
    "GraphPath",
    "DijkstraResult",
    "Path",
    "InstallCentroidsResult",
    # 0.5 additions
    "VectorDeleteResult",
    "VectorDeleteBulkResult",
    "IvfRebalanceStatus",
    "TrainAndInstallCentroidsResult",
    "CentroidsPreview",
    "GraphEmbeddingHit",
    "GraphSageResult",
    "MaterializedViewInstallResult",
    "MaterializedViewRefreshResult",
    "MaterializedViewRows",
    "TenantConfigSnapshot",
    # weather-name removal
    "TenantConfiguration",
    "TenantUsage",
]
