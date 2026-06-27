"""
Phân loại trạng thái môi trường (status / alert_level / reason) dựa trên
rule mô tả tại IoTIngestion_README.md mục 8.5.

QUAN TRỌNG: Service KHÔNG được dùng field `scenario_hint_for_teacher` để
quyết định status/alert_level. Field này chỉ phục vụ giảng viên debug và
phải bị loại bỏ trước khi publish (xem README mục 8.4).
"""

from __future__ import annotations

from typing import Any, Dict, Optional, Tuple

Classification = Tuple[str, str, str]  # (status, alert_level, reason)


def _is_missing_numeric(value: Any) -> bool:
    """True nếu giá trị null hoặc không phải kiểu số hợp lệ."""
    if value is None:
        return True
    if isinstance(value, bool):
        # bool là subclass của int trong Python -> loại trừ tường minh
        return True
    if isinstance(value, (int, float)):
        return False
    # Chuỗi số dạng "31.2" coi như hợp lệ sau khi convert ở bước normalize,
    # nhưng tới bước này dữ liệu đã được ép kiểu rồi nên cái gì không phải
    # int/float coi như thiếu.
    return True


def classify_environment(
    *,
    temperature_c: Any,
    humidity_percent: Any,
    co2_ppm: Any,
    smoke_ppm: Any,
    battery_percent: Any,
    device_registered: bool,
) -> Classification:
    """Trả về (status, alert_level, reason) theo rule README mục 8.5.

    Thứ tự kiểm tra ưu tiên: invalid_device > sensor_error > danger >
    warning > normal. Lý do: nếu thiết bị không có trong registry,
    không nên cố phân tích trị số đo được từ một thiết bị không xác định
    (an toàn nghiệp vụ).

    Quyết định nghiệp vụ (đã chốt với giảng viên/tài liệu): khi NHIỀU field
    cùng vượt ngưỡng ở cùng một mức (ví dụ cả temperature_c và co2_ppm đều
    đạt mức danger), `reason` chỉ ghi MỘT lý do — lý do của rule được kiểm
    tra đầu tiên theo thứ tự cố định trong code (temperature > co2 > smoke
    cho danger; temperature > humidity > co2 > smoke > battery cho
    warning). Không cố gắng liệt kê tất cả nguyên nhân trong cùng field
    `reason` để tránh chuỗi reason dài, khó xử lý phía Core/Analytics.
    """

    if not device_registered:
        return "invalid_device", "high", "device_not_registered"

    if _is_missing_numeric(temperature_c) or _is_missing_numeric(humidity_percent):
        return "sensor_error", "medium", "missing_sensor_value"

    # Tại điểm này, temperature_c / humidity_percent chắc chắn là số.
    temp = float(temperature_c)
    humidity = float(humidity_percent)
    co2 = float(co2_ppm) if not _is_missing_numeric(co2_ppm) else 0.0
    smoke = float(smoke_ppm) if not _is_missing_numeric(smoke_ppm) else 0.0
    battery = float(battery_percent) if not _is_missing_numeric(battery_percent) else 100.0

    # --- danger ---
    if temp >= 40:
        return "danger", "high", "temperature_too_high"
    if co2 >= 1800:
        return "danger", "high", "co2_too_high"
    if smoke >= 1.0:
        return "danger", "high", "smoke_detected"

    # --- warning ---
    if temp >= 35:
        return "warning", "medium", "temperature_high"
    if humidity >= 85:
        return "warning", "medium", "humidity_high"
    if co2 >= 1200:
        return "warning", "medium", "co2_high"
    if smoke >= 0.5:
        return "warning", "medium", "smoke_elevated"
    if battery < 20:
        return "warning", "medium", "battery_low"

    # --- normal ---
    return "normal", "none", "environment_normal"
