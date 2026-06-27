"""
Core Bridge — gửi phụ sang REST endpoint riêng của team-core.

BỐI CẢNH:
Theo Dependency Map (mục II.1 tài liệu nghiệp vụ), IoT -> Core là Queue
async qua MQTT trên broker HiveMQ Cloud CHUNG của lớp. Worker chính
(main.py) đã làm đúng việc này: publish lên topic
`smart-campus/events/sensor` trên HiveMQ Cloud, đúng schema thống nhất.

Tuy nhiên, team-core hiện chưa có credential subscribe HiveMQ Cloud nên
đã chốt dùng REST: team-core dựng sẵn 1 endpoint, team-iot POST event
sang. Module này chỉ là một NHÁNH PHỤ, KHÔNG thay thế luồng publish
chính sang HiveMQ Cloud.

Nếu endpoint của Core không phản hồi được (sai IP, đổi máy demo, tắt
Radmin VPN, Core service crash...), lỗi ở đây KHÔNG được làm gián đoạn
luồng publish chính lên HiveMQ Cloud — đó vẫn là luồng bắt buộc theo
nghiệp vụ. Lỗi cũng KHÔNG được làm crash toàn bộ worker.

CẤU HÌNH (đọc từ .env, xem .env.example):
    CORE_BRIDGE_ENABLED=true
    CORE_BRIDGE_URL=http://26.69.73.234:8090/api/iot-events
    CORE_BRIDGE_TIMEOUT_SECONDS=5
    CORE_BRIDGE_MAX_RETRIES=2

SCHEMA MAP (theo yêu cầu Core chốt, KHÔNG đổi field nào khác):
    temperature_c     -> temperature
    humidity_percent   -> humidity
    motion_detected     -> motion
    timestamp           -> event_time
    device_id, location  -> giữ nguyên tên
    Các field khác (co2_ppm, smoke_ppm, battery_percent, status,
    alert_level, reason...) Core chưa dùng nên KHÔNG gửi, tránh Core
    phải tự lọc field thừa.
"""

from __future__ import annotations

import logging
import os
import threading

import requests

logger = logging.getLogger("iot.core_bridge")

ENABLED = os.getenv("CORE_BRIDGE_ENABLED", "false").strip().lower() == "true"
URL = os.getenv("CORE_BRIDGE_URL", "")
TIMEOUT_SECONDS = float(os.getenv("CORE_BRIDGE_TIMEOUT_SECONDS", "5"))
MAX_RETRIES = int(os.getenv("CORE_BRIDGE_MAX_RETRIES", "2"))

_lock = threading.Lock()

BRIDGE_STATE = {
    "enabled": ENABLED,
    "url": URL,
    "messages_sent": 0,
    "messages_failed": 0,
    "last_error": None,
    "last_status_code": None,
}


def _to_core_schema(processed_event: dict) -> dict:
    """Map từ schema chuẩn của lớp sang schema mà team-core đã chốt.

    Theo đúng bảng map team-core yêu cầu:
        temperature_c    -> temperature
        humidity_percent -> humidity
        motion_detected   -> motion
        timestamp         -> event_time
    device_id và location giữ nguyên tên. Các field còn lại (co2_ppm,
    smoke_ppm, battery_percent, status, alert_level, reason, event_id,
    raw_event_id...) KHÔNG gửi vì Core hiện chưa dùng.
    """
    return {
        "device_id": processed_event.get("device_id"),
        "location": processed_event.get("location"),
        "temperature": processed_event.get("temperature_c"),
        "humidity": processed_event.get("humidity_percent"),
        "motion": processed_event.get("motion_detected"),
        "event_time": processed_event.get("timestamp"),
    }


def start() -> None:
    """Log trạng thái bridge lúc khởi động. Không cần thread riêng vì
    REST không cần giữ kết nối thường trực như MQTT — chỉ gọi khi có
    event mới."""
    if not ENABLED:
        logger.info("core_bridge_disabled — bỏ qua (CORE_BRIDGE_ENABLED=false)")
        return
    if not URL:
        logger.warning(
            "core_bridge_missing_url — CORE_BRIDGE_ENABLED=true nhưng "
            "thiếu CORE_BRIDGE_URL, bridge sẽ không gửi được"
        )
        return
    logger.info("core_bridge_ready url=%s timeout=%ss", URL, TIMEOUT_SECONDS)


def publish(processed_event: dict) -> bool:
    """Gửi processed_event sang REST endpoint của Core, map đúng schema.

    Trả về True nếu gửi thành công (status 2xx), False nếu bị bỏ qua
    hoặc lỗi. KHÔNG raise exception ra ngoài — lỗi ở đây không được làm
    crash worker chính hoặc chặn luồng publish lên HiveMQ Cloud.
    """
    if not ENABLED or not URL:
        return False

    payload = _to_core_schema(processed_event)

    with _lock:
        last_exc = None
        for attempt in range(1, MAX_RETRIES + 2):  # thử 1 lần + retry thêm
            try:
                response = requests.post(URL, json=payload, timeout=TIMEOUT_SECONDS)
                BRIDGE_STATE["last_status_code"] = response.status_code
                if 200 <= response.status_code < 300:
                    BRIDGE_STATE["messages_sent"] += 1
                    logger.info(
                        "core_bridge_published device_id=%s -> %s (status=%s, lần thử %s)",
                        payload.get("device_id"),
                        URL,
                        response.status_code,
                        attempt,
                    )
                    return True
                logger.warning(
                    "core_bridge_http_error status=%s lần thử=%s url=%s",
                    response.status_code,
                    attempt,
                    URL,
                )
            except requests.exceptions.RequestException as exc:
                last_exc = exc
                logger.warning(
                    "core_bridge_request_failed lần thử=%s/%s err=%s "
                    "(kiểm tra Radmin VPN, hoặc Core đổi IP/port chưa)",
                    attempt,
                    MAX_RETRIES + 1,
                    exc,
                )

        BRIDGE_STATE["messages_failed"] += 1
        BRIDGE_STATE["last_error"] = str(last_exc) if last_exc else "http_error"
        return False
