"""``sql.query`` and ``sql_one`` only read.

The server applies a write before it replies, so an error raised after the
reply invites a retry that writes twice. A statement that starts with a write
is therefore refused before anything is sent, and a write that still reaches
the server (a ``WITH ... INSERT``, a batch that ends in a write) is reported
as applied.
"""

from __future__ import annotations

import json
import re

import httpx
import pytest

from originchain import OCProtocolError, OCValidationError

SELECTED = {"kind": "select", "rows": [{"one": 1}]}
INSERTED = {"kind": "insert", "schema": "demo.items", "inserted": 1}
ROLLED_BACK = {
    "kind": "batch",
    "results": [SELECTED],
    "stopped_on_error": True,
    "error": "statement 2 of the batch failed: constraint violation",
    "rolled_back": True,
    "note": "nothing statements 1 to 2 wrote was committed.",
}

WRITE_WORDS = {
    "INSERT", "UPDATE", "DELETE", "MERGE", "TRUNCATE", "CREATE", "ALTER", "DROP",
    "GRANT", "REVOKE", "REFRESH", "COMMENT",
}

WRITES = [
    "INSERT INTO demo.items VALUES (1)",
    "update demo.items SET n = 1",
    "DELETE FROM demo.items WHERE id = 1",
    "MERGE INTO demo.items USING demo.more ON true WHEN MATCHED THEN DELETE",
    "TRUNCATE demo.items",
    "CREATE TABLE demo.items (id TEXT PRIMARY KEY)",
    "ALTER TABLE demo.items ADD COLUMN n BIGINT",
    "DROP TABLE demo.items",
    "GRANT SELECT ON demo.items TO reader",
    "REVOKE SELECT ON demo.items FROM reader",
    "REFRESH MATERIALIZED VIEW demo.totals",
    "COMMENT ON TABLE demo.items IS 'x'",
    "INSERT INTO demo.items VALUES (1) RETURNING id",
    "INSERT INTO demo.items VALUES (1); SELECT 1",
    " \r\n\t-- SELECT\n/* a /* nested */ b */ ( INSERT INTO demo.items VALUES (1))",
    ";INSERT INTO demo.items VALUES (1)",
    "\ufeffINSERT INTO demo.items VALUES (1)",
    "\u200bDELETE FROM demo.items WHERE id = 1",
]

READS = [
    "SELECT id FROM demo.items",
    "select 1",
    "WITH x AS (SELECT 1 AS n) SELECT n FROM x",
    "VALUES (1), (2)",
    "SHOW server_version",
    "EXPLAIN SELECT 1",
    "CALL demo.report()",
    "(SELECT 1)",
    "SELECT /* INSERT */ id FROM demo.items",
    "/* INSERT INTO demo.items VALUES (1) */ SELECT 1",
    "-- DELETE FROM demo.items\nSELECT 1",
    "/* outer /* DROP */ still a comment */ SELECT 1",
    "SELECT inserted FROM demo.updates",
    "inserted_rows",
    "/* an unclosed comment\nINSERT INTO demo.items VALUES (1)",
]


@pytest.fixture(params=["sql.query", "sql_one"])
def helper(request):
    return request.param


def replying(reply, sent):
    """A handler that records each statement it receives and answers ``reply``."""

    def handler(request):
        assert request.url.path.endswith("/sql")
        sent.append(json.loads(request.content)["sql"])
        return httpx.Response(200, json=reply)

    return handler


def read(client, helper, statement):
    return client.sql.query(statement) if helper == "sql.query" else client.sql_one(statement)


def first_write_word(statement):
    """The write word the refusal must name: the first one outside comments."""
    code = re.sub(r"--[^\n]*", " ", statement)
    while "/*" in code:
        code = re.sub(r"/\*(?:(?!/\*|\*/).)*\*/", " ", code, flags=re.S)
    return re.findall(r"\w+", code)[0].upper()


@pytest.mark.parametrize("statement", WRITES)
def test_a_write_is_refused_before_anything_is_sent(mock_client, helper, statement):
    sent = []
    client = mock_client(replying(INSERTED, sent))
    with pytest.raises(OCValidationError) as caught:
        read(client, helper, statement)
    assert sent == []
    word = first_write_word(statement)
    assert word in WRITE_WORDS
    assert str(caught.value) == (
        f"{helper} only reads, and this statement starts with {word}. "
        "Nothing was sent. Use sql.run for statements that write."
    )


@pytest.mark.parametrize("statement", READS)
def test_a_read_is_still_sent(mock_client, helper, statement):
    sent = []
    result = read(mock_client(replying(SELECTED, sent)), helper, statement)
    assert sent == [statement]
    if helper == "sql.query":
        assert result.rows == [{"one": 1}]
    else:
        assert result == {"one": 1}


@pytest.mark.parametrize(
    "statement, reply",
    [
        ("WITH x AS (SELECT 1 AS n) INSERT INTO demo.items SELECT n FROM x", INSERTED),
        ("SELECT 1; INSERT INTO demo.items VALUES (1)",
         {"kind": "batch", "results": [SELECTED, INSERTED]}),
        # A batch reply that names no statement kind is not proof that nothing was written.
        ("SELECT 1; INSERT INTO demo.items VALUES (1)", {"kind": "batch"}),
        ("SELECT 1; INSERT INTO demo.items VALUES (1)", {"kind": "batch", "results": []}),
    ],
)
def test_a_write_the_server_applied_is_reported_as_applied(mock_client, helper, statement, reply):
    sent = []
    # sql_one has always raised a ValueError for a batch reply.
    expected = ValueError if helper == "sql_one" and reply["kind"] == "batch" else OCValidationError
    with pytest.raises(expected) as caught:
        read(mock_client(replying(reply, sent)), helper, statement)
    assert sent == [statement]
    assert "The statement WAS applied: do not retry it. Use sql.run" in str(caught.value)


@pytest.mark.parametrize(
    "reply, outcome",
    [
        (ROLLED_BACK, "Rolled back: yes."),
        ({"kind": "explain", "plan": "scan"}, "The server reported no write."),
        ({"kind": "batch", "results": [SELECTED, SELECTED]}, "The server reported no write."),
        ({"kind": "batch", "results": [{"kind": "tx", "op": "begin"}, INSERTED]},
         "check what was committed before sending it again."),
    ],
)
def test_other_replies_are_not_reported_as_applied(mock_client, helper, reply, outcome):
    with pytest.raises((OCValidationError, OCProtocolError)) as caught:
        read(mock_client(replying(reply, [])), helper, "SELECT 1; SELECT 2")
    assert outcome in str(caught.value)
    assert "WAS applied" not in str(caught.value)


def test_the_call_form_reports_an_applied_update(mock_client):
    reply = {"kind": "update", "schema": "demo.items", "rows_affected": 1}
    with pytest.raises(ValueError, match="unknown SQL response kind: 'update'") as caught:
        mock_client(replying(reply, [])).sql("UPDATE demo.items SET n = 1")
    assert "The statement WAS applied: do not retry it." in str(caught.value)
