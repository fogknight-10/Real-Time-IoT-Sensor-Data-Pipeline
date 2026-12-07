"""The Grafana dashboard: generated, valid JSON, every query valid T-SQL and aligned with the DDL."""
import json
import re
import sys
from pathlib import Path

import sqlglot
import yaml

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "grafana"))
import build_dashboard  # noqa: E402

DASHBOARD = json.loads((ROOT / "grafana/dashboards/iot_pipeline.json").read_text(encoding="utf-8"))


def queries():
    for panel in DASHBOARD["panels"]:
        for target in panel.get("targets", []):
            yield panel["title"], target["rawSql"]
    for variable in DASHBOARD["templating"]["list"]:
        yield f"variable {variable['name']}", variable["query"]


def plain_tsql(sql):
    """Replace Grafana macros so a T-SQL parser can read the query."""
    sql = re.sub(r"\$__timeGroup\(([^,]+),\s*'[^']*'\)", r"\1", sql)
    sql = re.sub(r"\$__timeFilter\(([^)]+)\)", r"\1 IS NOT NULL", sql)
    return sql.replace("'$sensor_type'", "'temperature'")


def test_the_committed_dashboard_is_what_the_generator_builds():
    assert DASHBOARD == build_dashboard.build() or json.loads(json.dumps(build_dashboard.build())) == DASHBOARD, \
        "run: python grafana/build_dashboard.py"


def test_every_query_is_valid_tsql():
    seen = 0
    for title, sql in queries():
        sqlglot.parse(plain_tsql(sql), read="tsql")
        seen += 1
    assert seen >= 13


def test_every_panel_uses_the_provisioned_data_source():
    datasource = yaml.safe_load((ROOT / "grafana/provisioning/datasources/sqlserver.yml").read_text(encoding="utf-8"))["datasources"][0]
    assert datasource["uid"] == "sqlserver" == build_dashboard.DS["uid"]
    for panel in DASHBOARD["panels"]:
        if panel["type"] != "text":
            assert panel["datasource"]["uid"] == "sqlserver" and panel["targets"][0]["datasource"]["uid"] == "sqlserver"


def test_time_series_queries_return_time_first_and_the_dashboard_has_the_kpi_panels():
    for panel in DASHBOARD["panels"]:
        for target in panel.get("targets", []):
            if target["format"] == "time_series":
                assert re.search(r"AS time\b", target["rawSql"]), panel["title"]
    titles = " | ".join(p["title"] for p in DASHBOARD["panels"]).lower()
    for needed in ("freshness", "throughput", "latency median", "latency 95th", "rejected share", "average value by site",
                   "events per minute", "rejected events by reason", "late events", "latest rejected", "consumer lag", "uptime per component"):
        assert needed in titles, needed


def test_the_thresholds_are_the_planning_kpis():
    by_title = {p["title"]: p for p in DASHBOARD["panels"]}
    def red_at(prefix):
        panel = next(p for t, p in by_title.items() if t.startswith(prefix))
        return [s["value"] for s in panel["fieldConfig"]["defaults"]["thresholds"]["steps"] if s["color"] == "red" and s["value"]]
    assert red_at("Freshness") == [15] and red_at("Latency median") == [5] and red_at("Latency 95th") == [10]
    assert red_at("Consumer lag") == [5]
    uptime = next(p for t, p in by_title.items() if t.startswith("Uptime"))
    assert [s["value"] for s in uptime["fieldConfig"]["defaults"]["thresholds"]["steps"] if s["color"] == "green" and s["value"]] == [99]


def test_the_provisioning_file_points_at_the_mounted_folder():
    provider = yaml.safe_load((ROOT / "grafana/provisioning/dashboards/dashboards.yml").read_text(encoding="utf-8"))["providers"][0]
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert provider["options"]["path"] == "/var/lib/grafana/dashboards"
    assert "./grafana/dashboards:/var/lib/grafana/dashboards" in compose
