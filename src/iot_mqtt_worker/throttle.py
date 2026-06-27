"""
Throttle theo device_id cho event status=normal.

Quyết định nghiệp vụ (đã chốt): Pi simulator phát mỗi 5 giây/thiết bị. Nếu
môi trường liên tục bình thường, publish mọi gói lên smart-campus/events/sensor
là dư thừa cho Core/Analytics (Core không cần phản ứng, Analytics chỉ cần
mẫu đại diện để tính trung bình theo phòng).

Quy tắc:
- CHỈ throttle khi status == "normal".
- KHÔNG BAO GIỜ throttle warning / danger / sensor_error / invalid_device —
  các trạng thái cần phản ứng hoặc cần ghi nhận đầy đủ để truy vết không
  được phép bị rớt vì throttle.
- Throttle tính theo từng device_id riêng (một thiết bị bị giữ lại không
  ảnh hưởng thiết bị khác).
- Event normal đầu tiên sau một khoảng "im lặng" (gap) luôn được publish
  ngay, để Core/Analytics thấy rõ thời điểm môi trường trở lại bình thường
  sau một sự cố.
"""

from __future__ import annotations

import os
import threading
import time
from typing import Dict

NORMAL_THROTTLE_SECONDS = int(os.getenv("NORMAL_THROTTLE_SECONDS", "30"))

_last_normal_publish_at: Dict[str, float] = {}
_lock = threading.Lock()


def should_publish(device_id: str, status: str) -> bool:
    """Trả về True nếu event này nên được publish ngay.

    status khác "normal" luôn trả True (không throttle).
    status == "normal" chỉ trả True nếu đã quá NORMAL_THROTTLE_SECONDS kể
    từ lần publish "normal" gần nhất CHO ĐÚNG device_id đó.
    """
    if status != "normal":
        # Bất kỳ trạng thái cần chú ý đều không bị giữ lại.
        with _lock:
            _last_normal_publish_at.pop(device_id, None)
        return True

    now = time.monotonic()
    with _lock:
        last = _last_normal_publish_at.get(device_id)
        if last is None or (now - last) >= NORMAL_THROTTLE_SECONDS:
            _last_normal_publish_at[device_id] = now
            return True
        return False


def reset() -> None:
    """Dùng cho unit test: xóa toàn bộ trạng thái throttle đã lưu."""
    with _lock:
        _last_normal_publish_at.clear()
