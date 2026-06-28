"""
IoT MQTT Worker — team-iot

Luồng xử lý (theo IoTIngestion_README.md):

    Pi IoT Simulator
    -> HiveMQ topic: smart-campus/raw/iot/environment
    -> [WORKER NÀY] Validate + Normalize + Classify + Transform
    -> HiveMQ topic: smart-campus/events/sensor
    -> Core Business / Analytics

Worker này KHÔNG phải là REST API. Nó là một process độc lập, chạy song
song với service FastAPI (`iot_app`), kết nối thường trực tới HiveMQ Cloud
qua MQTT over TLS (port 8883).

Thiết kế:
- auto-reconnect khi mất kết nối broker (yêu cầu mục 12, file
  "Chuẩn_bị_buổi_6").
- không bao giờ publish event sai schema (yêu cầu mục 8.2 README).
- không hard-code danh sách thiết bị (đọc từ CSV qua device_registry.py).
- không dùng scenario_hint_for_teacher để quyết định nghiệp vụ.
"""

from __future__ import annotations

import json
import logging
import os
import ssl
import sys
import threading
import time
from collections import deque
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from paho.mqtt import client as mqtt

from device_registry import DeviceRegistry
from validation import validate_schema
from normalize import normalize_payload
from classify import classify_environment
from throttle import should_publish
import analytics_bridge
import core_bridge

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("iot.mqtt_worker")

# --- Cấu hình lấy từ biến môi trường (.env) ---
MQTT_HOST = os.getenv("MQTT_HOST", "")
MQTT_PORT = int(os.getenv("MQTT_PORT", "8883"))
MQTT_USERNAME = os.getenv("MQTT_USERNAME", "")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD", "")

RAW_TOPIC = os.getenv("MQTT_RAW_TOPIC", "smart-campus/raw/iot/environment")
PROCESSED_TOPIC = os.getenv("MQTT_PROCESSED_TOPIC", "smart-campus/events/sensor")

SOURCE_SERVICE = os.getenv("SERVICE_NAME", "team-iot")

RECONNECT_DELAY_SECONDS = int(os.getenv("MQTT_RECONNECT_DELAY", "5"))

DASHBOARD_HTML_PATH = os.path.join(os.path.dirname(__file__), "dashboard.html")

registry = DeviceRegistry()

_event_counter = 0

WORKER_STATE = {
    "mqtt_connected": False,
    "last_message_at": None,
    "last_published_at": None,
    "messages_received": 0,
    "messages_published": 0,
    "messages_rejected": 0,
    "messages_throttled": 0,
    "messages_publish_failed": 0,
}

# Lưu N event gần nhất cho dashboard /dashboard và /api/events đọc.
# Chỉ giữ trong RAM (không phải database) — đủ cho mục đích xem nhanh,
# mất khi container restart, không ảnh hưởng tới luồng publish nghiệp vụ.
RECENT_EVENTS_MAXLEN = int(os.getenv("DASHBOARD_RECENT_EVENTS", "200"))
recent_events: "deque[dict]" = deque(maxlen=RECENT_EVENTS_MAXLEN)
_device_last_seen: dict = {}


def _now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def _next_event_id() -> str:
    global _event_counter
    _event_counter += 1
    today = datetime.now(timezone.utc).strftime("%Y%m%d")
    return f"sensor-event-{today}-{_event_counter:06d}"


def build_processed_event(raw_payload: dict) -> dict:
    """Pipeline: normalize -> check registry -> classify -> build output.

    Trả về dict đúng schema mục 9 của README, sẵn sàng publish.
    """
    normalized = normalize_payload(raw_payload)
    device_id = normalized.get("device_id", "")

    device_registered = registry.is_registered(device_id)

    status, alert_level, reason = classify_environment(
        temperature_c=normalized["temperature_c"],
        humidity_percent=normalized["humidity_percent"],
        co2_ppm=normalized["co2_ppm"],
        smoke_ppm=normalized["smoke_ppm"],
        battery_percent=normalized["battery_percent"],
        device_registered=device_registered,
    )

    location = normalized.get("location") or "Unknown Area"
    if status == "invalid_device":
        # Theo ví dụ mục 9.3 của README, location của thiết bị lạ ghi
        # "Unknown Area" nếu service không xác định được vị trí thật.
        registry_entry = registry.get(device_id)
        if registry_entry and registry_entry.get("location"):
            location = registry_entry["location"]
        elif not normalized.get("location"):
            location = "Unknown Area"

    processed = {
        "event_id": _next_event_id(),
        "event_type": "sensor.reading.processed",
        "source_service": SOURCE_SERVICE,
        "timestamp": _now_iso(),
        "raw_event_id": raw_payload.get("event_id"),
        "device_id": device_id,
        "location": location,
        "temperature_c": normalized["temperature_c"],
        "humidity_percent": normalized["humidity_percent"],
        "motion_detected": normalized["motion_detected"],
        "light_lux": normalized["light_lux"],
        "co2_ppm": normalized["co2_ppm"],
        "smoke_ppm": normalized["smoke_ppm"],
        "battery_percent": normalized["battery_percent"],
        "status": status,
        "alert_level": alert_level,
        "reason": reason,
    }
    return processed


def on_connect(client: mqtt.Client, userdata, flags, reason_code, properties=None):
    if reason_code == 0 or str(reason_code) == "Success":
        logger.info("mqtt_connected host=%s port=%s", MQTT_HOST, MQTT_PORT)
        WORKER_STATE["mqtt_connected"] = True
        client.subscribe(RAW_TOPIC, qos=1)
        logger.info("mqtt_subscribed topic=%s", RAW_TOPIC)
    else:
        WORKER_STATE["mqtt_connected"] = False
        logger.error("mqtt_connect_failed reason_code=%s", reason_code)


def on_disconnect(client: mqtt.Client, userdata, *args):
    # paho-mqtt v1 truyền (rc); v2 truyền (flags, reason_code, properties).
    WORKER_STATE["mqtt_connected"] = False
    logger.warning("mqtt_disconnected — sẽ tự reconnect sau %ss", RECONNECT_DELAY_SECONDS)


def on_message(client: mqtt.Client, userdata, message: mqtt.MQTTMessage):
    WORKER_STATE["messages_received"] += 1
    WORKER_STATE["last_message_at"] = _now_iso()

    raw_text = message.payload.decode("utf-8", errors="replace")

    try:
        raw_payload = json.loads(raw_text)
    except json.JSONDecodeError:
        logger.error("invalid_json topic=%s raw=%s", message.topic, raw_text[:200])
        WORKER_STATE["messages_rejected"] += 1
        return

    is_valid, missing_fields = validate_schema(raw_payload)
    if not is_valid:
        # README mục 8.2: log lỗi, KHÔNG publish event sai schema.
        logger.error(
            "missing_required_field event_id=%s missing_fields=%s",
            raw_payload.get("event_id", "unknown"),
            missing_fields,
        )
        WORKER_STATE["messages_rejected"] += 1
        return

    try:
        processed_event = build_processed_event(raw_payload)
    except Exception:
        logger.exception(
            "processing_error event_id=%s — bỏ qua event này, không publish",
            raw_payload.get("event_id", "unknown"),
        )
        WORKER_STATE["messages_rejected"] += 1
        return

    if not should_publish(processed_event["device_id"], processed_event["status"]):
        # Throttle CHỈ áp dụng cho status=normal liên tục cùng device_id.
        # warning/danger/sensor_error/invalid_device luôn đi qua nhánh
        # should_publish=True ở trên nên không bao giờ bị giữ lại ở đây.
        WORKER_STATE["messages_throttled"] += 1
        logger.info(
            "normal_event_throttled device_id=%s — bỏ qua publish, đã có event normal gần đây",
            processed_event["device_id"],
        )
        return

    payload_json = json.dumps(processed_event, ensure_ascii=False)

    # QUAN TRỌNG: KHÔNG gọi wait_for_publish() ở đây.
    # on_message chạy TRONG CÙNG thread với network loop (loop_forever).
    # wait_for_publish() chờ network loop gửi/nhận PUBACK — nhưng network
    # loop chính là thread đang chạy đoạn code này, nên nó tự chặn chính
    # nó (deadlock cho tới khi timeout 5s). Đây là nguyên nhân khiến một
    # số message bị "treo" và không rơi vào published/rejected/throttled.
    # Cách đúng: chỉ kiểm tra return code ngay lập tức (MQTT_ERR_SUCCESS
    # nghĩa là request đã được paho-mqtt nhận và xếp hàng gửi đi — với
    # QoS=1, paho tự lo việc gửi lại nếu cần, không cần ta chờ ACK).
    publish_result = client.publish(PROCESSED_TOPIC, payload_json, qos=1)
    published_ok = publish_result.rc == mqtt.MQTT_ERR_SUCCESS

    if published_ok:
        WORKER_STATE["messages_published"] += 1
        WORKER_STATE["last_published_at"] = _now_iso()
        logger.info(
            "processed_event_published device_id=%s status=%s alert_level=%s reason=%s -> topic=%s",
            processed_event["device_id"],
            processed_event["status"],
            processed_event["alert_level"],
            processed_event["reason"],
            PROCESSED_TOPIC,
        )

        # Lưu lại cho dashboard (/dashboard, /api/events). Chỉ trong RAM,
        # không ảnh hưởng tới luồng publish nghiệp vụ phía trên/dưới.
        recent_events.appendleft(processed_event)
        _device_last_seen[processed_event["device_id"]] = processed_event

        # Nhánh phụ: gửi thêm sang broker riêng của team-analytics qua
        # Radmin VPN. Luồng publish chính lên HiveMQ Cloud (trên) đã
        # publish_ok=True rồi nên KHÔNG bị ảnh hưởng dù bridge lỗi/timeout.
        try:
            analytics_bridge.publish(processed_event)
        except Exception:
            logger.exception(
                "analytics_bridge_unexpected_error — không ảnh hưởng tới "
                "luồng publish chính lên HiveMQ Cloud"
            )

        # Nhánh phụ: gửi thêm sang REST endpoint riêng của team-core (Core
        # chưa có credential subscribe HiveMQ Cloud nên chốt dùng REST).
        # Cũng KHÔNG được ảnh hưởng tới luồng publish chính ở trên.
        try:
            core_bridge.publish(processed_event)
        except Exception:
            logger.exception(
                "core_bridge_unexpected_error — không ảnh hưởng tới "
                "luồng publish chính lên HiveMQ Cloud"
            )
    else:
        WORKER_STATE["messages_publish_failed"] += 1
        logger.error(
            "publish_failed device_id=%s event_id=%s rc=%s mqtt_connected=%s — "
            "kiểm tra kết nối broker hoặc quyền publish lên topic %s",
            processed_event["device_id"],
            processed_event["event_id"],
            publish_result.rc,
            client.is_connected(),
            PROCESSED_TOPIC,
        )


def build_client() -> mqtt.Client:
    client_id = f"team-iot-worker-{os.getpid()}"
    client = mqtt.Client(client_id=client_id, protocol=mqtt.MQTTv5)
    client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)
    client.tls_set(tls_version=ssl.PROTOCOL_TLS_CLIENT)

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message

    # paho-mqtt tự động reconnect với backoff khi mất kết nối.
    client.reconnect_delay_set(min_delay=1, max_delay=RECONNECT_DELAY_SECONDS)

    return client


class HealthHandler(BaseHTTPRequestHandler):
    """HTTP /health tối giản cho worker MQTT (không phải FastAPI).

    Worker này không expose REST nghiệp vụ — chỉ /health để Docker
    healthcheck và các nhóm khác xác nhận worker còn sống và đang giữ kết
    nối MQTT, theo quy ước /health bắt buộc trong "Chuẩn_bị_buổi_6" mục 9.
    """

    def log_message(self, format, *args):  # noqa: A002 - giữ tên gốc của base class
        pass  # im lặng access log mặc định, đã có logging riêng ở trên

    def do_GET(self):
        if self.path == "/health":
            self._handle_health()
        elif self.path == "/api/events":
            self._handle_api_events()
        elif self.path == "/dashboard":
            self._handle_dashboard()
        else:
            self.send_response(404)
            self.end_headers()

    def _handle_health(self):
        body = {
            "status": "ok" if WORKER_STATE["mqtt_connected"] else "degraded",
            "service": SOURCE_SERVICE,
            "mqtt_connected": WORKER_STATE["mqtt_connected"],
            "device_registry_count": registry.count(),
            "messages_received": WORKER_STATE["messages_received"],
            "messages_published": WORKER_STATE["messages_published"],
            "messages_rejected": WORKER_STATE["messages_rejected"],
            "messages_throttled": WORKER_STATE["messages_throttled"],
            "messages_publish_failed": WORKER_STATE["messages_publish_failed"],
            "last_message_at": WORKER_STATE["last_message_at"],
            "last_published_at": WORKER_STATE["last_published_at"],
            "analytics_bridge": analytics_bridge.BRIDGE_STATE,
            "core_bridge": core_bridge.BRIDGE_STATE,
        }
        self._send_json(body, 200 if WORKER_STATE["mqtt_connected"] else 503)

    def _handle_api_events(self):
        body = {
            "worker_state": WORKER_STATE,
            "device_registry_count": registry.count(),
            "devices": list(_device_last_seen.values()),
            "recent_events": list(recent_events),
            "analytics_bridge": analytics_bridge.BRIDGE_STATE,
            "core_bridge": core_bridge.BRIDGE_STATE,
        }
        self._send_json(body, 200)

    def _handle_dashboard(self):
        try:
            with open(DASHBOARD_HTML_PATH, "rb") as f:
                content = f.read()
        except OSError:
            self.send_response(500)
            self.end_headers()
            self.wfile.write(b"dashboard.html not found")
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)

    def _send_json(self, body: dict, status_code: int):
        payload = json.dumps(body, ensure_ascii=False).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


def start_health_server() -> None:
    port = int(os.getenv("WORKER_HEALTH_PORT", "8090"))
    server = ThreadingHTTPServer(("0.0.0.0", port), HealthHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    logger.info("health_server_started port=%d path=/health", port)


def main() -> None:
    if not MQTT_HOST or not MQTT_USERNAME or not MQTT_PASSWORD:
        logger.error(
            "missing_mqtt_config — kiểm tra MQTT_HOST/MQTT_USERNAME/MQTT_PASSWORD trong .env"
        )
        sys.exit(1)

    logger.info(
        "device_registry_ready count=%d path=%s", registry.count(), registry.csv_path
    )

    start_health_server()

    analytics_bridge.start()
    core_bridge.start()

    client = build_client()

    while True:
        try:
            logger.info("mqtt_connecting host=%s port=%s", MQTT_HOST, MQTT_PORT)
            client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
            client.loop_forever(retry_first_connection=True)
        except Exception:
            logger.exception(
                "mqtt_loop_crashed — thử kết nối lại sau %ss", RECONNECT_DELAY_SECONDS
            )
            time.sleep(RECONNECT_DELAY_SECONDS)


if __name__ == "__main__":
    main()
