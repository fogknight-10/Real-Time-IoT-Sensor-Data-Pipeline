from src.data_quality.device_registry import validate_device_registration


TEST_REGISTRY = {
    "S01T01": "S01",
    "S01H01": "S01",
}


def test_registered_device_and_matching_site_are_valid():
    result = validate_device_registration(
        {"device_id": "S01T01", "site_id": "S01"},
        TEST_REGISTRY,
    )
    assert result["valid"] is True
    assert result["reason_code"] is None


def test_unknown_device_is_rejected():
    result = validate_device_registration(
        {"device_id": "S99T99", "site_id": "S01"},
        TEST_REGISTRY,
    )
    assert result["valid"] is False
    assert result["reason_code"] == "UNKNOWN_DEVICE"


def test_site_mismatch_is_rejected():
    result = validate_device_registration(
        {"device_id": "S01T01", "site_id": "S02"},
        TEST_REGISTRY,
    )
    assert result["valid"] is False
    assert result["reason_code"] == "SITE_MISMATCH"


def test_empty_registry_does_not_assume_devices():
    result = validate_device_registration(
        {"device_id": "S01T01", "site_id": "S01"},
        {},
    )
    assert result["valid"] is False
    assert result["reason_code"] == "UNKNOWN_DEVICE"
