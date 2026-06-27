# Buổi 6 — team-iot: Hướng dẫn chạy & test tích hợp

Tài liệu này bổ sung cho `README.md` gốc (Lab 05). Lab 05 chỉ có REST API +
DB + AI mock — **chưa kết nối MQTT thật**. Buổi 6 yêu cầu nhóm IoT phải
nhận dữ liệu từ HiveMQ, xử lý nghiệp vụ, và publish sang Core/Analytics.
File này hướng dẫn phần mới đó.

Toàn bộ logic nghiệp vụ trong `src/iot_mqtt_worker/` đã được đối chiếu và
khớp 100% với tài liệu chính thức **"Nghiệp vụ 7 service" (Nghiệp_vụ_7_
service.pdf)**, mục "1. IoT Ingestion Service" — bao gồm 5 field bắt buộc,
4 ngưỡng danger, 5 ngưỡng warning, và quy tắc loại bỏ
`scenario_hint_for_teacher`.

## 0. Tiêu chí tự kiểm tra (theo tài liệu nghiệp vụ, mục I.2)

> *"Nếu loại bỏ service của nhóm khỏi hệ thống mà các service phía sau vẫn
> nhận được dữ liệu đầy đủ và đúng nghiệp vụ, thì service của nhóm chưa
> tạo ra giá trị."*

Worker hiện tại đáp ứng tiêu chí này vì nếu bỏ qua nó, Core/Analytics sẽ
chỉ nhận được payload raw — không có `status`, `alert_level`, `reason`,
vẫn còn `scenario_hint_for_teacher`, và có thể chứa thiết bị lạ hoặc giá
trị null gây lỗi xử lý phía sau. 5 bước bắt buộc đã implement đầy đủ:

| Bước | File | Mô tả |
|---|---|---|
| VALIDATE | `validation.py` | Kiểm tra đủ field bắt buộc + timestamp đúng ISO 8601 |
| (CHECK registry) | `device_registry.py` | Đối chiếu `device_id` với `device_registry.csv`, không hard-code |
| NORMALIZE | `normalize.py` | Ép kiểu số/boolean, loại bỏ `scenario_hint_for_teacher` |
| CLASSIFY | `classify.py` | Áp ngưỡng → `status`/`alert_level`/`reason` |
| PRODUCE | `main.py` (`build_processed_event`) | Build event mới đúng schema, publish sang `smart-campus/events/sensor` |
| (throttle) | `throttle.py` | Giảm tần suất publish khi `status=normal` liên tục — xem mục 8 |

---

## 1. Có gì mới so với Lab 05

```text
src/iot_mqtt_worker/          ← MỚI: worker MQTT độc lập
├── main.py                   ← subscribe raw, validate/normalize/classify, publish
├── device_registry.py        ← đọc device_registry.csv, KHÔNG hard-code
├── validation.py              ← validate schema bắt buộc
├── normalize.py                ← chuẩn hóa kiểu dữ liệu, bỏ scenario_hint_for_teacher
├── classify.py                  ← rule normal/warning/danger/sensor_error/invalid_device
├── throttle.py                   ← MỚI: giảm tần suất publish khi status=normal liên tục
└── test_publish_raw.py          ← script tự test pipeline, 7 scenario đúng tài liệu nghiệp vụ

data/device_registry.csv       ← MỚI: danh sách thiết bị hợp lệ
Dockerfile.mqtt-worker          ← MỚI: build image riêng cho worker
docker-compose.yml               ← ĐÃ SỬA: thêm service iot-mqtt-worker
.env.example                       ← ĐÃ SỬA: thêm config MQTT_HOST/USERNAME/PASSWORD, NORMAL_THROTTLE_SECONDS...
```

Service `api` (FastAPI cũ ở Lab 05) vẫn giữ nguyên, dùng cho contract REST
nếu team-core/team-analytics cần gọi ngược lại team-iot (ví dụ lấy lịch sử
reading). Worker MQTT là **service riêng**, chạy song song.

---

## 2. Chạy thử ở nhà

```bash
cd lab-5-ngocsonn2005   # hoặc tên thư mục repo của bạn
cp .env.example .env    # đã có sẵn MQTT_HOST/USERNAME/PASSWORD từ README IoT
docker compose up -d --build
docker compose ps
```

Kỳ vọng thấy 4 container: `api`, `iot-mqtt-worker`, `db`, `ai-service`, tất cả `healthy` hoặc `running`.

Kiểm tra health:

```bash
curl http://localhost:8000/health        # REST API
curl http://localhost:8090/health        # MQTT worker
```

`http://localhost:8090/health` sẽ trả:

```json
{"status": "ok", "mqtt_connected": true, "device_registry_count": 5, ...}
```

Nếu `mqtt_connected: false` → xem mục 9 (xử lý lỗi) bên dưới.

Theo dõi log worker xử lý từng event:

```bash
docker compose logs -f iot-mqtt-worker
```

Vì Pi IoT Simulator của giảng viên chạy 24/7 và gửi mỗi 5 giây, sau khi
worker connect thành công, log sẽ tự động xuất hiện `processed_event_published`
liên tục — **không cần làm gì thêm để nhận data**.

---

## 3. Tự test các scenario cụ thể (không cần chờ simulator ngẫu nhiên)

Vì Pi Simulator phát ngẫu nhiên scenario, để test một rule cụ thể theo
đúng bảng quy tắc trong "Nghiệp vụ 7 service" (trang 5), publish thủ công:

```bash
pip install -r requirements.txt
python src/iot_mqtt_worker/test_publish_raw.py normal
python src/iot_mqtt_worker/test_publish_raw.py high_temperature
python src/iot_mqtt_worker/test_publish_raw.py smoke_detected
python src/iot_mqtt_worker/test_publish_raw.py co2_high
python src/iot_mqtt_worker/test_publish_raw.py battery_low
python src/iot_mqtt_worker/test_publish_raw.py invalid_device
python src/iot_mqtt_worker/test_publish_raw.py sensor_error
```

Hoặc dùng Makefile:

```bash
make test-mqtt-normal
make test-mqtt-danger      # temperature_c >= 40
make test-mqtt-smoke       # smoke_ppm >= 1.0 — đúng Kịch bản 1 (xem mục 8)
make test-mqtt-co2         # co2_ppm >= 1200 -> warning
make test-mqtt-battery     # battery_percent < 20 -> warning
make test-mqtt-invalid
make test-mqtt-sensor-error
```

Kết quả mong đợi cho từng scenario (đã verify khớp tài liệu nghiệp vụ):

| Scenario | status | alert_level | reason |
|---|---|---|---|
| `normal` | normal | none | environment_normal |
| `high_temperature` | danger | high | temperature_too_high |
| `smoke_detected` | danger | high | smoke_detected |
| `co2_high` | warning | medium | co2_high |
| `battery_low` | warning | medium | battery_low |
| `invalid_device` | invalid_device | high | device_not_registered |
| `sensor_error` | sensor_error | medium | missing_sensor_value |

Script sẽ publish raw event lên `smart-campus/raw/iot/environment`, rồi tự
subscribe `smart-campus/events/sensor` và in ra kết quả worker đã xử lý —
dùng kết quả này làm `integration-evidence.png` / log cho `reports/`.

---

## 4. Để team-core / team-analytics subscribe được dữ liệu của bạn

Theo dependency map (ảnh đính kèm), **team-iot là consumer của không ai cả
ở bước này — team-iot là PROVIDER cho team-core và team-analytics qua Queue
async (MQTT)**. Điều đó có nghĩa:

- Bạn (team-iot) chỉ cần publish đúng lên `smart-campus/events/sensor`.
- team-core và team-analytics tự subscribe topic này bằng **broker HiveMQ
  chung của lớp** — không cần Radmin VPN hay hotspot cho phần MQTT này
  (MQTT đi qua Internet → HiveMQ Cloud, không qua LAN).
- Radmin VPN / hotspot chỉ cần thiết nếu có thêm **contract REST riêng**
  giữa hai nhóm (ví dụ team-core gọi REST sang team-iot để lấy lịch sử).

Việc bạn cần làm để hai nhóm đó verify được:

1. Gửi cho team-core/team-analytics: broker host, topic
   `smart-campus/events/sensor`, và file `IoTIngestion_README.md` (mục 9) để
   họ biết schema.
2. Cùng họ chạy `mosquitto_sub` hoặc MQTT Explorer trỏ vào topic đó, xác
   nhận họ thấy message khi bạn publish (dùng script `test_publish_raw.py`
   để publish theo lệnh, dễ verify hơn chờ simulator ngẫu nhiên).

```bash
mosquitto_sub -h f6f78e87db4a4c189dd3d706745a5e93.s1.eu.hivemq.cloud -p 8883 \
  -u DVKN_IOT_2026 -P 'ThaiBao12A@' \
  -t "smart-campus/events/sensor" -v
```

---

## 5. Nếu có thêm contract REST với nhóm khác (Radmin VPN / hotspot)

Nếu team-core cần một endpoint REST riêng (ví dụ `GET /readings/latest`
sẵn có ở `src/iot_app/main.py`), thì áp dụng đúng quy trình hai tài liệu
"Chuẩn_bị_buổi_6" và "Chung_IP_từ_xa":

- **Ở nhà / không cùng phòng** → dùng Radmin IP, điền vào `.env`:
  ```env
  CORE_SERVICE_URL=http://26.__.__.__:8000
  ```
- **Trên lớp với hotspot Product** → dùng IP dải `172.20.10.x`:
  ```env
  CORE_SERVICE_URL=http://172.20.10.__:8000
  ```
- Sau khi sửa `.env`: `docker compose restart` (hoặc `up -d --build` nếu
  cần build lại).
- API của bạn (`src/iot_app/main.py`) đã bind `0.0.0.0` và publish port
  `8000` trong `docker-compose.yml` — đáp ứng đúng 2 điều kiện bắt buộc để
  nhóm khác gọi được. Chỉ cần mở thêm Windows Firewall cho port `8000` (và
  `8090` nếu muốn họ curl health worker) trên máy demo:
  ```powershell
  netsh advfirewall firewall add rule name="FIT4110 IoT API 8000" dir=in action=allow protocol=TCP localport=8000
  netsh advfirewall firewall add rule name="FIT4110 IoT Worker 8090" dir=in action=allow protocol=TCP localport=8090
  ```

---

## 6. Throttle cho status=normal (đã chốt với nhóm)

Tài liệu nghiệp vụ hỏi rõ ở phần "Nhóm phải tự quyết định": *"Có giảm tần
suất lưu/gửi khi dữ liệu liên tục bình thường không?"* — nhóm đã chốt: **có**.

Quy tắc trong `throttle.py`:

- Chỉ áp dụng cho `status == "normal"`.
- Mỗi `device_id` được publish tối đa 1 event normal mỗi
  `NORMAL_THROTTLE_SECONDS` giây (mặc định 30s, sửa trong `.env`).
- `warning` / `danger` / `sensor_error` / `invalid_device` **không bao giờ**
  bị throttle — luôn publish ngay lập tức, vì đây là các trạng thái Core
  cần phản ứng hoặc cần ghi nhận đầy đủ để truy vết.
- Sau một event bất thường, event `normal` tiếp theo luôn được publish
  ngay (không chờ hết throttle window) để Core/Analytics thấy rõ thời
  điểm môi trường trở lại bình thường.

Kiểm tra số lượng event bị throttle qua health endpoint:

```bash
curl http://localhost:8090/health
# {"messages_published": 42, "messages_throttled": 18, ...}
```

---

## 7. Quyết định nghiệp vụ đã chốt: khi nhiều field cùng vượt ngưỡng

Tài liệu nghiệp vụ hỏi: *"Cách xử lý khi nhiều field cùng vượt ngưỡng (chọn
mức cao nhất, hay ghi nhiều reason)?"* — nhóm đã chốt: **chỉ ghi 1 reason
duy nhất**, theo rule được kiểm tra đầu tiên trong thứ tự cố định ở
`classify.py`:

- Mức `danger`: kiểm tra `temperature_c` → `co2_ppm` → `smoke_ppm` (dừng ở
  điều kiện đầu tiên đúng).
- Mức `warning`: kiểm tra `temperature_c` → `humidity_percent` → `co2_ppm`
  → `smoke_ppm` → `battery_percent`.

Lý do chốt theo cách này: Core Business chỉ cần biết **mức độ nghiêm
trọng** (`status`/`alert_level`) để áp policy tạo alert — `reason` chỉ là
gợi ý hiển thị, không phải input để Core tính toán lại. Giữ 1 reason giúp
log gọn và tránh Core/Notification phải parse một list không cố định.

---

## 8. Đối chiếu với Kịch bản 1 trong tài liệu nghiệp vụ

> *Kịch bản 1 — Cảnh báo môi trường nguy hiểm: IoT Ingestion nhận gói raw
> có smoke_ppm cao → validate → kiểm tra registry → phân loại status =
> danger → publish smart-campus/events/sensor.*

Test trực tiếp đúng kịch bản này:

```bash
make test-mqtt-smoke
```

Kỳ vọng: `status=danger`, `alert_level=high`, `reason=smoke_detected`. Sau
khi publish, team-core sẽ tiêu thụ event này, áp policy "danger = tạo cảnh
báo", và tạo alert `severity=critical` để gửi sang Notification — đó là
trách nhiệm của team-core, không phải của team-iot. Vai trò của team-iot
dừng lại đúng ở bước phân loại + publish event sạch.

---

## 9. Xử lý lỗi thường gặp

| Hiện tượng | Nguyên nhân | Cách xử lý |
|---|---|---|
| `mqtt_connected: false` mãi không lên `true` | Sai `MQTT_USERNAME`/`MQTT_PASSWORD`, hoặc máy không ra được Internet | Kiểm tra lại `.env`, `docker compose logs iot-mqtt-worker`, test `ping 8.8.8.8` |
| Log báo `missing_mqtt_config` rồi container exit | `.env` chưa có `MQTT_HOST`/`MQTT_USERNAME`/`MQTT_PASSWORD` | Kiểm tra `docker compose config` xem biến có nạp đúng không |
| `device_registry_count=0` | Sai `DEVICE_REGISTRY_PATH`, hoặc file CSV không được copy vào image | Kiểm tra `data/device_registry.csv` có tồn tại, build lại image |
| Worker chạy nhưng không thấy `processed_event_published` | Chưa nhận được raw event nào — kiểm tra simulator giảng viên có đang chạy, hoặc thử `test_publish_raw.py` để tự tạo event | Liên hệ giảng viên nếu nghi simulator lỗi |
| team-core báo "không nhận được message gì" | Sai tên topic, hoặc team-core dùng sai credential broker | So lại đúng `smart-campus/events/sensor`, gửi lại `IoTIngestion_README.md` cho họ |
| Container `iot-mqtt-worker` cứ restart liên tục | Exception trong `main()` trước khi vào `loop_forever` (vd: sai cú pháp `.env`) | `docker compose logs iot-mqtt-worker` xem traceback đầy đủ |
| Event `normal` không thấy xuất hiện liên tục mỗi 5s | Đây là **hành vi đúng** nếu throttle đang hoạt động (`NORMAL_THROTTLE_SECONDS=30`) | Kiểm tra `messages_throttled` trong `/health` tăng dần — nếu có nghĩa là throttle đang chạy đúng, không phải lỗi |

---

## 10. Checklist trước khi báo "sẵn sàng demo" (bổ sung cho checklist Lab 05)

- [ ] `docker compose ps` thấy `iot-mqtt-worker` đang `running`/`healthy`
- [ ] `curl http://localhost:8090/health` trả `mqtt_connected: true`
- [ ] Log worker thấy `processed_event_published` xuất hiện liên tục (tự nhiên từ Pi simulator, đã trừ phần bị throttle)
- [ ] Đã chạy thử `test_publish_raw.py` cho cả 7 scenario: normal / high_temperature / smoke_detected / co2_high / battery_low / invalid_device / sensor_error
- [ ] Kết quả mỗi scenario khớp đúng bảng ở mục 3
- [ ] Đã gửi schema `smart-campus/events/sensor` (trang 6 tài liệu nghiệp vụ) cho team-core và team-analytics
- [ ] team-core / team-analytics xác nhận subscribe được và payload đúng schema
- [ ] (Nếu có REST riêng) Đã test `/health` và endpoint REST chéo qua Radmin IP hoặc hotspot IP
- [ ] Đã lưu evidence vào `reports/`: log worker, screenshot MQTT Explorer/mosquitto_sub của team-core
- [ ] Có thể giải thích rõ: nếu bỏ service của nhóm đi, Core/Analytics sẽ thiếu gì (xem mục 0 — tiêu chí tự kiểm tra)
