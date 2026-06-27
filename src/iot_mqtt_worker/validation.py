"""
Validate schema của raw sensor event nhận từ topic
`smart-campus/raw/iot/environment`.

Theo IoTIngestion_README.md mục 8.2, các field bắt buộc:
- event_id
- event_type
- timestamp
- device_id
- temperature_c
- humidity_percent
- motion_detected
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Dict, List, Tuple

REQUIRED_FIELDS = [
    "event_id",
    "event_type",
    "timestamp",
    "device_id",
    "temperature_c",
    "humidity_percent",
    "motion_detected",
]


def find_missing_fields(payload: Dict[str, Any]) -> List[str]:
    """Trả về danh sách field bắt buộc bị thiếu (không có key, hoặc None
    đối với những field mà None được coi là "thiếu" theo nghiệp vụ).

    Lưu ý: temperature_c / humidity_percent = null vẫn được coi là CÓ field
    (đúng schema) nhưng sẽ được xử lý ở bước phân loại thành sensor_error.
    Ở bước validate schema, ta chỉ kiểm tra field có tồn tại trong payload
    hay không (key có mặt), không kiểm tra giá trị.
    """
    missing = []
    for field in REQUIRED_FIELDS:
        if field not in payload:
            missing.append(field)
    return missing


def is_valid_iso8601(timestamp: str) -> bool:
    try:
        # Hỗ trợ định dạng có offset như +07:00
        datetime.fromisoformat(timestamp)
        return True
    except (ValueError, TypeError):
        return False


def validate_schema(payload: Dict[str, Any]) -> Tuple[bool, List[str]]:
    """Kiểm tra schema đầu vào.

    Trả về (is_valid, missing_fields).
    Nếu is_valid=False, service KHÔNG được publish event này sang
    smart-campus/events/sensor — chỉ log lỗi (theo README mục 8.2).
    """
    missing_fields = find_missing_fields(payload)
    if missing_fields:
        return False, missing_fields

    timestamp = payload.get("timestamp")
    if not is_valid_iso8601(timestamp):
        return False, ["timestamp(invalid_format)"]

    return True, []
