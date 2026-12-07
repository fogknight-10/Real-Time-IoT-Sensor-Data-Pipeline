"""Load the reference CSV files into the SQL Server dimension tables (safe to run again)."""

from src.common.errors import CHECK_ORDER, REASON_MESSAGES
from src.common.reference import Reference


def load_reference_into_sql(conn, reference: Reference) -> dict:
    """Update what exists, insert what is missing. Devices are never moved to another site or type (D19)."""
    cursor = conn.cursor()
    for sensor in reference.sensor_types.values():
        args = (sensor.code, sensor.unit, sensor.min_value, sensor.max_value, sensor.name)
        cursor.execute("UPDATE dw.dim_sensor_type SET code = ?, unit = ?, min_value = ?, max_value = ? "
                       "WHERE sensor_type = ?", *args)
        cursor.execute("INSERT INTO dw.dim_sensor_type (sensor_type, code, unit, min_value, max_value) "
                       "SELECT ?, ?, ?, ?, ? WHERE NOT EXISTS (SELECT 1 FROM dw.dim_sensor_type WHERE sensor_type = ?)",
                       sensor.name, sensor.code, sensor.unit, sensor.min_value, sensor.max_value, sensor.name)
    for site_id, site in reference.sites.items():
        cursor.execute("UPDATE dw.dim_site SET site_name = ?, region = ? WHERE site_id = ?",
                       site["site_name"], site["region"], site_id)
        cursor.execute("INSERT INTO dw.dim_site (site_id, site_name, region) "
                       "SELECT ?, ?, ? WHERE NOT EXISTS (SELECT 1 FROM dw.dim_site WHERE site_id = ?)",
                       site_id, site["site_name"], site["region"], site_id)
    for device in reference.devices.values():
        cursor.execute("UPDATE dw.dim_device SET status = ? WHERE device_id = ?", device.status, device.device_id)
        cursor.execute(
            "INSERT INTO dw.dim_device (device_id, site_key, sensor_type_key, status, registered_at) "
            "SELECT ?, s.site_key, t.sensor_type_key, ?, SYSUTCDATETIME() "
            "FROM dw.dim_site s, dw.dim_sensor_type t WHERE s.site_id = ? AND t.sensor_type = ? "
            "AND NOT EXISTS (SELECT 1 FROM dw.dim_device d WHERE d.device_id = ?)",
            device.device_id, device.status, device.site_id, device.sensor_type, device.device_id)
    for code, message in REASON_MESSAGES.items():
        order = CHECK_ORDER.get(code)
        cursor.execute("UPDATE ops.reason_code SET check_order = ?, message = ? WHERE reason_code = ?", order, message, code)
        cursor.execute("INSERT INTO ops.reason_code (reason_code, check_order, message) "
                       "SELECT ?, ?, ? WHERE NOT EXISTS (SELECT 1 FROM ops.reason_code WHERE reason_code = ?)",
                       code, order, message, code)
    return {"sensor_types": len(reference.sensor_types), "sites": len(reference.sites),
            "devices": len(reference.devices), "reason_codes": len(REASON_MESSAGES)}
