"""
Analytics Bridge — publish phụ sang broker MQTT riêng của team-analytics.

BỐI CẢNH:
Theo Dependency Map (mục II.1 tài liệu nghiệp vụ), IoT -> Analytics là
Queue async qua MQTT trên broker HiveMQ Cloud CHUNG của lớp. Worker chính
(main.py) đã làm đúng việc này: publish lên topic
`smart-campus/events/sensor` trên HiveMQ Cloud, đúng schema thống nhất.

Tuy nhiên, nhóm Analytics yêu cầu THÊM một đường publish trực tiếp sang
broker Mosquitto họ tự dựng trên máy demo của họ, truy cập qua Radmin VPN
(không phải HiveMQ Cloud, không TLS, port 1883), với schema field name
riêng (camelCase) khác với schema chuẩn của lớp.

Module này chỉ là một NHÁNH PHỤ, KHÔNG thay thế luồng publish chính.
Nếu broker của Analytics không kết nối được (sai IP, đổi máy demo, tắt
Radmin VPN...), lỗi ở đây KHÔNG được làm crash hoặc làm gián đoạn luồng
publish chính sang HiveMQ Cloud — đó vẫn là luồng bắt buộc theo nghiệp vụ.

CẤU HÌNH (đọc từ .env, xem .env.example):
    ANALYTICS_BRIDGE_ENABLED=true
    ANALYTICS_BRIDGE_HOST=26.109.160.213   # Radmin IP máy demo Analytics
    ANALYTICS_BRIDGE_PORT=1883
    ANALYTICS_BRIDGE_TOPIC=smart-campus/events/sensor
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time

from paho.mqtt import client as mqtt

logger = logging.getLogger("iot.analytics_bridge")

ENABLED = os.getenv("ANALYTICS_BRIDGE_ENABLED", "false").strip().lower() == "true"
HOST = os.getenv("ANALYTICS_BRIDGE_HOST", "")
PORT = int(os.getenv("ANALYTICS_BRIDGE_PORT", "1883"))
TOPIC = os.getenv("ANALYTICS_BRIDGE_TOPIC", "smart-campus/events/sensor")
RECONNECT_DELAY_SECONDS = int(os.getenv("ANALYTICS_BRIDGE_RECONNECT_DELAY", "5"))

_client: mqtt.Client | None = None
_connected = False
_lock = threading.Lock()

BRIDGE_STATE = {
    "enabled": ENABLED,
    "connected": False,
    "messages_sent": 0,
    "messages_failed": 0,
    "last_error": None,
}


def _on_connect(client, userdata, flags, reason_code, properties=None):
    global _connected
    ok = reason_code == 0 or str(reason_code) == "Success"
    _connected = ok
    BRIDGE_STATE["connected"] = ok
    if ok:
        logger.info("analytics_bridge_connected host=%s port=%s", HOST, PORT)
    else:
        logger.warning("analytics_bridge_connect_failed reason_code=%s", reason_code)


def _on_disconnect(client, userdata, *args):
    global _connected
    _connected = False
    BRIDGE_STATE["connected"] = False
    logger.warning(
        "analytics_bridge_disconnected — sẽ tự reconnect sau %ss", RECONNECT_DELAY_SECONDS
    )


def _build_client() -> mqtt.Client:
    client_id = f"team-iot-analytics-bridge-{os.getpid()}"
    client = mqtt.Client(client_id=client_id, protocol=mqtt.MQTTv5)
    # Broker riêng của Analytics chạy plain MQTT qua Radmin VPN (LAN ảo nội
    # bộ lớp), không cần TLS — khác với HiveMQ Cloud ở main.py.
    client.on_connect = _on_connect
    client.on_disconnect = _on_disconnect
    client.reconnect_delay_set(min_delay=1, max_delay=RECONNECT_DELAY_SECONDS)
    return client


def _connect_loop() -> None:
    global _client
    _client = _build_client()
    while True:
        try:
            logger.info("analytics_bridge_connecting host=%s port=%s", HOST, PORT)
            _client.connect(HOST, PORT, keepalive=60)
            _client.loop_forever(retry_first_connection=True)
        except Exception as exc:
            BRIDGE_STATE["last_error"] = str(exc)
            logger.warning(
                "analytics_bridge_loop_error err=%s — thử lại sau %ss "
                "(kiểm tra Radmin VPN còn join đúng network không)",
                exc,
                RECONNECT_DELAY_SECONDS,
            )
            time.sleep(RECONNECT_DELAY_SECONDS)


def start() -> None:
    """Khởi động bridge trong thread riêng. Không làm gì nếu bị tắt qua .env."""
    if not ENABLED:
        logger.info("analytics_bridge_disabled — bỏ qua (ANALYTICS_BRIDGE_ENABLED=false)")
        return
    if not HOST:
        logger.warning(
            "analytics_bridge_missing_host — ANALYTICS_BRIDGE_ENABLED=true nhưng "
            "thiếu ANALYTICS_BRIDGE_HOST, bridge sẽ không khởi động"
        )
        return

    thread = threading.Thread(target=_connect_loop, daemon=True)
    thread.start()
    logger.info(
        "analytics_bridge_started host=%s port=%s topic=%s", HOST, PORT, TOPIC
    )


def _to_analytics_schema(processed_event: dict) -> dict:
    """Map từ schema chuẩn của lớp sang schema camelCase mà Analytics yêu cầu.

    Schema chuẩn (đã publish lên HiveMQ) có status 5 mức:
        normal / warning / danger / sensor_error / invalid_device

    Schema Analytics chỉ chấp nhận alertLevel 3 mức: none / warning / danger.
    Quy tắc rút gọn (quyết định của team-iot, ghi rõ để minh bạch):
        normal                       -> none
        warning, sensor_error        -> warning
        danger, invalid_device       -> danger
    Đây là rút gọn CÓ MẤT THÔNG TIN — chỉ dùng cho nhánh phụ này. Core và
    HiveMQ Cloud vẫn nhận status đầy đủ 5 mức như cũ, không bị ảnh hưởng.
    """
    status = processed_event.get("status", "normal")
    alert_level_map = {
        "normal": "none",
        "warning": "warning",
        "sensor_error": "warning",
        "danger": "danger",
        "invalid_device": "danger",
    }
    alert_level = alert_level_map.get(status, "warning")

    return {
        "location": processed_event.get("location"),
        "temperatureC": processed_event.get("temperature_c"),
        "humidityPercent": processed_event.get("humidity_percent"),
        "co2Ppm": processed_event.get("co2_ppm"),
        "smokePpm": processed_event.get("smoke_ppm"),
        "deviceId": processed_event.get("device_id"),
        "batteryPercent": processed_event.get("battery_percent"),
        "alertLevel": alert_level,
        "reason": processed_event.get("reason"),
    }


def publish(processed_event: dict) -> bool:
    """Gửi processed_event sang broker Analytics, map đúng schema camelCase.

    Trả về True nếu publish thành công, False nếu bị bỏ qua hoặc lỗi.
    KHÔNG raise exception ra ngoài — lỗi ở đây không được làm crash worker
    chính hoặc chặn luồng publish lên HiveMQ Cloud.
    """
    if not ENABLED or _client is None:
        return False

    with _lock:
        if not _connected:
            BRIDGE_STATE["messages_failed"] += 1
            logger.warning(
                "analytics_bridge_skip_publish — chưa kết nối tới %s:%s "
                "(kiểm tra Radmin VPN, hoặc máy Analytics đã đổi IP chưa)",
                HOST,
                PORT,
            )
            return False

        try:
            payload = _to_analytics_schema(processed_event)
            payload_json = json.dumps(payload, ensure_ascii=False)
            result = _client.publish(TOPIC, payload_json, qos=0)
            ok = result.rc == mqtt.MQTT_ERR_SUCCESS
            if ok:
                BRIDGE_STATE["messages_sent"] += 1
                logger.info(
                    "analytics_bridge_published device_id=%s alertLevel=%s -> %s:%s/%s",
                    payload.get("deviceId"),
                    payload.get("alertLevel"),
                    HOST,
                    PORT,
                    TOPIC,
                )
            else:
                BRIDGE_STATE["messages_failed"] += 1
                logger.warning("analytics_bridge_publish_rc_failed rc=%s", result.rc)
            return ok
        except Exception as exc:
            BRIDGE_STATE["messages_failed"] += 1
            BRIDGE_STATE["last_error"] = str(exc)
            logger.warning("analytics_bridge_publish_exception err=%s", exc)
            return False
