"""The SQL writer, tested with a recording fake connection (no SQL Server in the unit-test environment).

What this proves: the statements run in the right order inside one transaction, the aggregates only run when
new facts were inserted, transient errors are retried and others are not, missing reference data is reported
plainly, and the SQL text is valid T-SQL and uses only tables and columns that exist in the DDL.
What it does not prove: that SQL Server accepts and executes the statements. Run scripts/smoke_sql.py for that.
"""
import re
from pathlib import Path

import pytest
import sqlglot

from src.common.errors import ConfigError
from src.serving import writer as w
from src.serving.db import SQL_DIR, split_batches
from src.serving.writer import ServingWriter, is_transient

ROOT = Path(__file__).resolve().parents[2]
ROWS = [("11111111-1111-4111-8111-111111111111", "S01T01", "2026-12-04 10:00:00.123", "2026-12-04 10:00:00.500", 21.5, 0),
        ("22222222-2222-4222-8222-222222222222", "S01H01", "2026-12-04 10:00:01.000", "2026-12-04 10:00:01.400", 45.0, 1)]


class FakeCursor:
    def __init__(self, conn): self.conn, self.fast_executemany = conn, False
    def execute(self, sql, *params):
        self.conn.log.append(("execute", sql.strip().split("\n")[0][:60], params))
        self.conn.statements.append(sql)
        if self.conn.fail_on and self.conn.fail_on in sql:
            raise self.conn.error
        self._result = self.conn.answers.get(next((k for k in self.conn.answers if k in sql), None), [(0,)])
        return self
    def executemany(self, sql, rows):
        self.conn.log.append(("executemany", sql.strip()[:40], len(rows)))
        if self.conn.fail_on == "executemany":
            raise self.conn.error
    def fetchall(self): return self._result if isinstance(self._result, list) else [self._result]
    def fetchone(self): return self.fetchall()[0]


class FakeConn:
    def __init__(self, answers=None, fail_on=None, error=None):
        self.answers, self.fail_on, self.error = answers or {}, fail_on, error
        self.log, self.statements, self.commits, self.rollbacks, self.closed = [], [], 0, 0, False
    def cursor(self): return FakeCursor(self)
    def commit(self): self.commits += 1
    def rollback(self): self.rollbacks += 1
    def close(self): self.closed = True


class Err(Exception):
    pass


def writer_for(*conns, **kw):
    queue = list(conns)
    return ServingWriter(lambda: queue.pop(0), sleep=lambda s: None, **kw)


def test_new_facts_are_staged_inserted_and_then_aggregated_in_one_transaction():
    conn = FakeConn(answers={"FROM #stage_fact s WHERE NOT EXISTS": [], "SELECT COUNT(*) FROM #new_fact": [(2,)]})
    result = writer_for(conn).write_facts(ROWS)
    assert result == {"staged": 2, "inserted": 2}
    kinds = [e[0] for e in conn.log]
    assert kinds.count("executemany") == 1 and conn.commits == 1 and conn.closed
    text = "\n".join(conn.statements)
    assert text.index("CREATE TABLE #stage_fact") < text.index("INSERT INTO dw.fact_sensor_reading") < text.index("INTO #agg_site")
    assert "INSERT INTO dw.agg_sensor_1min_device" in text


def test_when_nothing_is_new_no_aggregate_is_touched_so_a_retried_batch_changes_nothing():
    conn = FakeConn(answers={"FROM #stage_fact s WHERE NOT EXISTS": [], "SELECT COUNT(*) FROM #new_fact": [(0,)]})
    result = writer_for(conn).write_facts(ROWS)
    assert result == {"staged": 2, "inserted": 0}
    assert not any("agg_sensor_1min" in s for s in conn.statements)


def test_an_empty_batch_does_not_open_a_connection():
    assert writer_for().write_facts([]) == {"staged": 0, "inserted": 0}


def test_a_device_missing_from_the_dimension_table_is_reported_in_plain_words_and_rolled_back():
    conn = FakeConn(answers={"FROM #stage_fact s WHERE NOT EXISTS": [("S01T01",)]})
    with pytest.raises(ConfigError) as caught:
        writer_for(conn).write_facts(ROWS)
    assert "S01T01" in caught.value.message and "init_db" in caught.value.hint
    assert conn.rollbacks == 1 and conn.commits == 0 and conn.closed


def test_a_deadlock_is_retried_with_a_fresh_connection_and_then_succeeds():
    bad = FakeConn(fail_on="executemany", error=Err("40001", "deadlock victim"))
    good = FakeConn(answers={"FROM #stage_fact s WHERE NOT EXISTS": [], "SELECT COUNT(*) FROM #new_fact": [(2,)]})
    assert writer_for(bad, good).write_facts(ROWS)["inserted"] == 2
    assert bad.rollbacks == 1 and bad.closed and good.commits == 1


def test_a_permission_or_syntax_error_is_not_retried():
    bad = FakeConn(fail_on="executemany", error=Err("42000", "syntax error"))
    spare = FakeConn()
    with pytest.raises(Err):
        writer_for(bad, spare).write_facts(ROWS)
    assert bad.rollbacks == 1 and not spare.log                   # the second connection was never used


def test_the_retry_limit_is_respected():
    conns = [FakeConn(fail_on="executemany", error=Err("08S01", "link failure")) for _ in range(3)]
    with pytest.raises(Err):
        writer_for(*conns).write_facts(ROWS)
    assert all(c.rollbacks == 1 for c in conns)


@pytest.mark.parametrize("state,expected", [("40001", True), ("HYT00", True), ("08S01", True), ("42000", False), ("23000", False)])
def test_which_sql_errors_are_transient(state, expected):
    assert is_transient(Err(state, "x")) is expected


def test_dlq_rows_are_staged_and_inserted_without_bulk_binding():
    conn = FakeConn()
    rows = [("OUT_OF_RANGE", "msg", None, "{}", 0, 0, 5, "2026-12-04 10:00:00.000")]
    assert writer_for(conn).write_dlq(rows) == {"staged": 1}
    assert conn.commits == 1 and "INSERT INTO ops.dlq_event" in "\n".join(conn.statements)


# ---------------------------------------------------------------- the SQL text itself

def test_every_statement_in_the_writer_is_valid_tsql():
    for name, value in vars(w).items():
        if name.isupper() and isinstance(value, str) and re.match(r"\s*;?\s*(WITH|INSERT|UPDATE|SELECT|CREATE)", value, re.I):
            sqlglot.parse(value.replace("?", "1").lstrip("\n;"), read="tsql")


def test_every_ddl_batch_is_valid_tsql():
    for path in sorted(SQL_DIR.glob("*.sql")):
        for batch in split_batches(path.read_text(encoding="utf-8")):
            sqlglot.parse(batch, read="tsql")


def ddl_text():
    return "\n".join(p.read_text(encoding="utf-8") for p in sorted(SQL_DIR.glob("*.sql")))


def test_every_table_the_code_and_the_dashboard_use_is_created_by_the_ddl():
    created = set(re.findall(r"CREATE TABLE ((?:dw|ops)\.\w+)", ddl_text()))
    used = set()
    for rel in ("src/serving/writer.py", "src/serving/reference_load.py", "src/serving/db.py",
                "grafana/dashboards/iot_pipeline.json"):
        path = ROOT / rel
        if path.exists():
            used |= set(re.findall(r"\b((?:dw|ops)\.[a-z_0-9]+)", path.read_text(encoding="utf-8")))
    assert used - created == set(), f"used but not created: {sorted(used - created)}"


def test_staged_columns_follow_the_column_constants_and_the_placeholders_match():
    assert w.LOAD_STAGE_FACTS.count("?") == len(w.FACT_COLUMNS)
    for column in w.FACT_COLUMNS:
        assert column in w.STAGE_FACTS
    assert w.LOAD_STAGE_DLQ.count("?") == len(w.DLQ_COLUMNS)
    from src.streaming.pipeline import DLQ_COLUMNS
    assert tuple(DLQ_COLUMNS) == w.DLQ_COLUMNS, "the DLQ message and the SQL staging table must have the same columns"


def test_fact_columns_in_the_ddl_cover_what_the_writer_inserts():
    fact = re.search(r"CREATE TABLE dw\.fact_sensor_reading \((.*?)\n\);", ddl_text(), re.S).group(1)
    for column in ("event_id", "device_key", "site_key", "sensor_type_key", "event_ts", "ingest_ts", "served_ts", "value", "is_late"):
        assert re.search(rf"\b{column}\b", fact), column
    assert "DEFAULT SYSUTCDATETIME()" in fact          # served_ts is set by SQL Server (D29)


def test_aggregate_keys_cannot_be_inserted_twice():
    ddl = ddl_text()
    assert "PRIMARY KEY (window_start, site_key, sensor_type_key)" in ddl
    assert "PRIMARY KEY (window_start, device_key)" in ddl
    assert "UNIQUE (kafka_partition, kafka_offset)" in ddl
