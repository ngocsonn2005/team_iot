"""
Đọc danh sách thiết bị hợp lệ từ file CSV (device_registry.csv).

Yêu cầu trong IoTIngestion_README.md mục 7:
- Service phải đọc danh sách thiết bị từ device_registry.csv hoặc database.
- Không hard-code toàn bộ danh sách thiết bị trong code xử lý chính.
- Nếu device_id không tồn tại trong registry thì gắn status = invalid_device.
"""

from __future__ import annotations

import csv
import logging
import os
import threading
from pathlib import Path
from typing import Dict, Optional

logger = logging.getLogger("iot.device_registry")

DEFAULT_REGISTRY_PATH = os.getenv(
    "DEVICE_REGISTRY_PATH",
    str(Path(__file__).resolve().parent.parent.parent / "data" / "device_registry.csv"),
)


class DeviceRegistry:
    """Nạp và cache danh sách thiết bị hợp lệ từ CSV.

    Registry được nạp một lần khi khởi động worker và có thể reload() lại
    thủ công nếu file CSV được cập nhật trong lúc service đang chạy.
    """

    def __init__(self, csv_path: Optional[str] = None) -> None:
        self.csv_path = csv_path or DEFAULT_REGISTRY_PATH
        self._devices: Dict[str, dict] = {}
        self._lock = threading.Lock()
        self.reload()

    def reload(self) -> int:
        """Đọc lại file CSV. Trả về số thiết bị đã nạp."""
        path = Path(self.csv_path)
        devices: Dict[str, dict] = {}

        if not path.exists():
            logger.warning(
                "device_registry_not_found path=%s — mọi device_id sẽ bị coi là invalid_device",
                path,
            )
            with self._lock:
                self._devices = {}
            return 0

        with path.open("r", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            for row in reader:
                device_id = (row.get("device_id") or "").strip()
                if not device_id:
                    continue
                devices[device_id] = {
                    "device_type": (row.get("device_type") or "").strip(),
                    "location": (row.get("location") or "").strip(),
                    "room": (row.get("room") or "").strip(),
                    "status": (row.get("status") or "").strip(),
                }

        with self._lock:
            self._devices = devices

        logger.info("device_registry_loaded path=%s count=%d", path, len(devices))
        return len(devices)

    def is_registered(self, device_id: str) -> bool:
        with self._lock:
            return device_id in self._devices

    def is_active(self, device_id: str) -> bool:
        """Thiết bị có trong registry và status=active."""
        with self._lock:
            entry = self._devices.get(device_id)
        return bool(entry and entry.get("status") == "active")

    def get(self, device_id: str) -> Optional[dict]:
        with self._lock:
            return self._devices.get(device_id)

    def count(self) -> int:
        with self._lock:
            return len(self._devices)
