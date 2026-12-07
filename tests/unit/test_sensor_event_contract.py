import json
from pathlib import Path

from jsonschema import Draft202012Validator

ROOT = Path(__file__).resolve().parents[2]
SCHEMA_PATH = ROOT / "src" / "contracts" / "sensor_event.schema.json"
FIXTURES_PATH = ROOT / "tests" / "fixtures" / "contract_test_cases.jsonl"


def load_cases():
    with FIXTURES_PATH.open("r", encoding="utf-8-sig") as handle:
        return [
            json.loads(line)
            for line in handle
            if line.strip()
        ]


def test_contract_schema_is_valid():
    with SCHEMA_PATH.open("r", encoding="utf-8-sig") as handle:
        schema = json.load(handle)

    Draft202012Validator.check_schema(schema)


def test_fixture_schema_validity_matches_declarations():
    with SCHEMA_PATH.open("r", encoding="utf-8-sig") as handle:
        schema = json.load(handle)

    validator = Draft202012Validator(schema)
    cases = load_cases()

    assert cases, "No contract fixtures were found."

    mismatches = []
    for index, case in enumerate(cases, start=1):
        actual = validator.is_valid(case["event"])
        expected = case["schema_valid"]

        if actual != expected:
            mismatches.append(
                f"fixture line {index}: expected schema_valid={expected}, "
                f"actual={actual}"
            )

    assert not mismatches, "\n".join(mismatches)
