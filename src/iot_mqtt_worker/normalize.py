"""
Chuẩn hóa dữ liệu raw trước khi phân loại và publish, theo
IoTIngestion_README.md mục 8.4:

- Giữ thống nhất đơn vị nhiệt độ là Celsius.
- Giữ thống nhất độ ẩm theo phần trăm.
- Kiểm tra timestamp đúng ISO 8601 (đã làm ở validation.py).
- Ép kiểu number/boolean nếu cần.
- Loại bỏ field chỉ dùng để debug như scenario_hint_for_teacher.
"""

from __future__ import annotations

from typing import Any, Dict, Optional


def _to_float_or_none(value: Any) -> Optional[float]:
    if value is None:
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value)
        except ValueError:
            return None
    return None


def _to_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in ("true", "1", "yes")
    return bool(value)


def normalize_payload(raw: Dict[str, Any]) -> Dict[str, Any]:
    """Trả về dict đã chuẩn hóa, KHÔNG còn field scenario_hint_for_teacher.

    Các field số được ép kiểu float (hoặc None nếu thiếu/sai kiểu — để
    bước classify.py phát hiện sensor_error). motion_detected ép kiểu bool.
    Field debug-only bị loại bỏ tường minh theo README mục 8.4.
    """
    normalized = {
        "event_id": raw.get("event_id"),
        "event_type": raw.get("event_type"),
        "source_service": raw.get("source_service"),
        "device_id": raw.get("device_id"),
        "timestamp": raw.get("timestamp"),
        "location": raw.get("location"),
        "temperature_c": _to_float_or_none(raw.get("temperature_c")),
        "humidity_percent": _to_float_or_none(raw.get("humidity_percent")),
        "motion_detected": _to_bool(raw.get("motion_detected")),
        "light_lux": _to_float_or_none(raw.get("light_lux")),
        "co2_ppm": _to_float_or_none(raw.get("co2_ppm")),
        "smoke_ppm": _to_float_or_none(raw.get("smoke_ppm")),
        "battery_percent": _to_float_or_none(raw.get("battery_percent")),
    }
    # scenario_hint_for_teacher bị loại bỏ tường minh: không copy field này
    # sang processed event dù raw payload có chứa nó.
    return normalized
