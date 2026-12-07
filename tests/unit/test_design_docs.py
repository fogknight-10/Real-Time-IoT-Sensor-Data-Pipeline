"""The design diagrams must describe what the code does."""
import re
from pathlib import Path

from src.common.errors import REASON_MESSAGES
from src.streaming.pipeline import CLEAN_COLUMNS, DLQ_COLUMNS

DESIGN = Path(__file__).resolve().parents[2] / "docs" / "design"


def read(name):
    return (DESIGN / name).read_text(encoding="utf-8")


def test_the_activity_diagram_shows_every_reason_code_the_validators_can_produce():
    shown = set(re.findall(r'R\d+\["([A-Z_]+)"\]', read("04_activity_event_processing.md")))
    assert shown == set(REASON_MESSAGES) - {"PROCESSING_ERROR"}


def test_the_er_document_lists_the_lake_columns_the_job_writes():
    text = read("02_er_diagram.md")
    for column in CLEAN_COLUMNS + DLQ_COLUMNS:
        assert column in text, column


def test_every_guideline_item_has_a_diagram_file():
    wanted = {
        "01_context_and_data_flow.md": 2, "02_er_diagram.md": 1, "03_sequence_ingest_to_dashboard.md": 1,
        "04_activity_event_processing.md": 1, "05_deployment_and_components.md": 2,
    }
    for name, count in wanted.items():
        assert read(name).count("```mermaid") == count, name
    assert "+----" in read("06_dashboard_wireframes.md")


def test_the_diagrams_use_the_agreed_identifiers_and_units():
    text = " ".join(read(n) for n in ("01_context_and_data_flow.md", "02_er_diagram.md"))
    assert "S01T01" in text and "S01" in text
    assert "SITE-001" not in text and "DEV-0001" not in text and "dev-0001" not in text
