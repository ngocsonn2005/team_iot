"""
Script test thủ công: publish một raw event giả lập lên topic
smart-campus/raw/iot/environment, sau đó subscribe luôn topic
smart-campus/events/sensor để xem worker xử lý ra kết quả gì.

Dùng để tự test pipeline ở nhà MÀ KHÔNG CẦN chờ Pi IoT Simulator của
giảng viên gửi data (simulator chạy 24/7 nhưng mỗi 5s mới có 1 event, và
event ngẫu nhiên scenario nên không chủ động test được rule cụ thể).

Cách dùng:
    python test_publish_raw.py normal
    python test_publish_raw.py high_temperature
    python test_publish_raw.py invalid_device
    python test_publish_raw.py sensor_error

Yêu cầu: iot-mqtt-worker đang chạy (docker compose up) và đã subscribe
đúng topic raw, vì test này publish vào CHÍNH topic mà Pi simulator dùng.
"""

from __future__ import annotations

import json
import os
import ssl
import sys
import time
from datetime import datetime, timezone

from dotenv import load_dotenv
from paho.mqtt import client as mqtt

load_dotenv()

MQTT_HOST = os.getenv("MQTT_HOST", "f6f78e87db4a4c189dd3d706745a5e93.s1.eu.hivemq.cloud")
MQTT_PORT = int(os.getenv("MQTT_PORT", "8883"))
MQTT_USERNAME = os.getenv("MQTT_USERNAME", "DVKN_IOT_2026")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD", "ThaiBao12A@")
RAW_TOPIC = os.getenv("MQTT_RAW_TOPIC", "smart-campus/raw/iot/environment")
PROCESSED_TOPIC = os.getenv("MQTT_PROCESSED_TOPIC", "smart-campus/events/sensor")

SCENARIOS = {
    "normal": {
        "device_id": "esp32-lab-a101",
        "location": "Lab A101",
        "temperature_c": 31.2,
        "humidity_percent": 68.5,
        "motion_detected": False,
        "light_lux": 420,
        "co2_ppm": 650,
        "smoke_ppm": 0.02,
        "battery_percent": 87,
    },
    "high_temperature": {
        "device_id": "esp32-lab-a101",
        "location": "Lab A101",
        "temperature_c": 42.1,
        "humidity_percent": 71.2,
        "motion_detected": True,
        "light_lux": 390,
        "co2_ppm": 710,
        "smoke_ppm": 0.03,
        "battery_percent": 86,
    },
    "smoke_detected": {
        # Đúng Kịch bản 1 trong "Nghiệp vụ 7 service" (trang 19):
        # smoke_ppm cao -> status=danger -> Core tạo alert severity=critical
        # -> Notification gửi tối thiểu 2 kênh.
        "device_id": "esp32-lab-a101",
        "location": "Lab A101",
        "temperature_c": 33.0,
        "humidity_percent": 60.0,
        "motion_detected": False,
        "light_lux": 200,
        "co2_ppm": 900,
        "smoke_ppm": 1.2,
        "battery_percent": 80,
    },
    "co2_high": {
        "device_id": "esp32-hall-b201",
        "location": "Hall B201",
        "temperature_c": 30.0,
        "humidity_percent": 70.0,
        "motion_detected": False,
        "light_lux": 350,
        "co2_ppm": 1300,
        "smoke_ppm": 0.05,
        "battery_percent": 90,
    },
    "battery_low": {
        "device_id": "esp32-library-01",
        "location": "Library 01",
        "temperature_c": 29.0,
        "humidity_percent": 60.0,
        "motion_detected": False,
        "light_lux": 300,
        "co2_ppm": 500,
        "smoke_ppm": 0.01,
        "battery_percent": 15,
    },
    "invalid_device": {
        "device_id": "esp32-unknown-99",
        "location": "Unknown Area",
        "temperature_c": 30.1,
        "humidity_percent": 66.0,
        "motion_detected": False,
        "light_lux": 300,
        "co2_ppm": 700,
        "smoke_ppm": 0.01,
        "battery_percent": 92,
    },
    "sensor_error": {
        "device_id": "esp32-lab-a102",
        "location": "Lab A102",
        "temperature_c": None,
        "humidity_percent": 70.2,
        "motion_detected": False,
        "light_lux": 410,
        "co2_ppm": 600,
        "smoke_ppm": 0.01,
        "battery_percent": 77,
    },
}


def build_raw_event(scenario_key: str) -> dict:
    base = SCENARIOS[scenario_key]
    now = datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")
    return {
        "event_id": f"raw-iot-test-{int(time.time())}",
        "event_type": "iot.environment.sampled",
        "source_service": "manual-test-publisher",
        "timestamp": now,
        "scenario_hint_for_teacher": scenario_key,
        **base,
    }


def main() -> None:
    scenario_key = sys.argv[1] if len(sys.argv) > 1 else "normal"
    if scenario_key not in SCENARIOS:
        print(f"Scenario không hợp lệ: {scenario_key}")
        print(f"Chọn một trong: {list(SCENARIOS.keys())}")
        sys.exit(1)

    raw_event = build_raw_event(scenario_key)
    print("Đang publish raw event:")
    print(json.dumps(raw_event, indent=2, ensure_ascii=False))

    received = {"got_it": False}

    def on_connect(client, userdata, flags, reason_code, properties=None):
        print(f"Connected: {reason_code}")
        client.subscribe(PROCESSED_TOPIC, qos=1)
        client.publish(RAW_TOPIC, json.dumps(raw_event, ensure_ascii=False), qos=1)
        print(f"Đã publish lên topic raw: {RAW_TOPIC}")
        print(f"Đang subscribe topic processed: {PROCESSED_TOPIC} (đợi worker xử lý)...")

    def on_message(client, userdata, message):
        payload = json.loads(message.payload.decode("utf-8"))
        if payload.get("raw_event_id") == raw_event["event_id"]:
            print("\n--- Worker đã xử lý xong, kết quả processed event ---")
            print(json.dumps(payload, indent=2, ensure_ascii=False))
            received["got_it"] = True

    client = mqtt.Client(protocol=mqtt.MQTTv5)
    client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)
    client.tls_set(tls_version=ssl.PROTOCOL_TLS_CLIENT)
    client.on_connect = on_connect
    client.on_message = on_message

    client.connect(MQTT_HOST, MQTT_PORT)
    client.loop_start()

    timeout = 15
    waited = 0
    while not received["got_it"] and waited < timeout:
        time.sleep(1)
        waited += 1

    client.loop_stop()
    client.disconnect()

    if not received["got_it"]:
        print(
            f"\nKhông nhận được processed event sau {timeout}s. "
            "Kiểm tra: iot-mqtt-worker có đang chạy không "
            "(docker compose ps), log worker (docker compose logs iot-mqtt-worker)."
        )
        sys.exit(1)


if __name__ == "__main__":
    main()
