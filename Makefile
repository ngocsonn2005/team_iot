.PHONY: install lint build run compose-up compose-down logs test-compose worker-logs test-mqtt-normal test-mqtt-danger test-mqtt-smoke test-mqtt-co2 test-mqtt-battery test-mqtt-invalid test-mqtt-sensor-error

# Install Node dependencies for Prism/Spectral/Newman
install:
	npm install

# Lint OpenAPI contracts with Spectral
lint:
	npx spectral lint contracts/*.yaml

# Build Docker image for API only
build:
	docker build -t fit4110/iot-ingestion:lab05 .

# Run API container standalone (not via compose)
run:
	docker run --rm --name fit4110-api-lab05 -p 8000:8000 --env-file .env.example fit4110/iot-ingestion:lab05

# Compose commands
compose-up:
	docker compose up -d --build

compose-down:
	docker compose down

logs:
	docker compose logs -f

# Log riêng của worker MQTT (subscribe HiveMQ, validate/classify/publish)
worker-logs:
	docker compose logs -f iot-mqtt-worker

# Run Newman tests on compose stack
test-compose:
	npm run test:compose

# Test thủ công pipeline MQTT bằng cách publish raw event giả lập rồi
# verify worker xử lý đúng (xem src/iot_mqtt_worker/test_publish_raw.py).
# Yêu cầu: đã `pip install -r requirements.txt` và iot-mqtt-worker đang chạy.
test-mqtt-normal:
	python src/iot_mqtt_worker/test_publish_raw.py normal

test-mqtt-danger:
	python src/iot_mqtt_worker/test_publish_raw.py high_temperature

test-mqtt-smoke:
	python src/iot_mqtt_worker/test_publish_raw.py smoke_detected

test-mqtt-co2:
	python src/iot_mqtt_worker/test_publish_raw.py co2_high

test-mqtt-battery:
	python src/iot_mqtt_worker/test_publish_raw.py battery_low

test-mqtt-invalid:
	python src/iot_mqtt_worker/test_publish_raw.py invalid_device

test-mqtt-sensor-error:
	python src/iot_mqtt_worker/test_publish_raw.py sensor_error