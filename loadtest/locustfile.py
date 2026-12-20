"""
Locust - нагрузочное тестирование iot-metrics-service

Запуск (после kubectl port-forward svc/iot-metrics 8080:8080)
    locust -f locustfile.py --host http://localhost:8080 --users 100 --spawn-rate 20 -t 5m --headless

Ожидаемый результат: >= 1000 RPS, p95 < 50 мс, ошибки ~0.
"""

import random
import time
from datetime import datetime, timezone

from locust import HttpUser, between, task


class IoTSimulator(HttpUser):
    """Симулятор роя IoT-устройств."""

    wait_time = between(0.05, 0.15)  # 7-20 запросов/сек на юзера

    def on_start(self):
        # Каждому виртуальному пользователю - своё устройство
        self.device_id = f"dev-{random.randint(1, 50):03d}"
        # Базовый профиль устройства (нормальное состояние)
        self.base_cpu = random.uniform(20.0, 60.0)
        # Прогрев - регистрируем устройство в движке ДО первого чтения /analyze
        self.client.post("/api/v1/metrics", json={
            "device_id": self.device_id,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "cpu": round(self.base_cpu, 2),
            "mem_mb": 512.0,
            "rps": 1.0,
            })

    @task(9)
    def send_telemetry(self):
        cpu = self.base_cpu + random.gauss(0, 3)

        # ~5% вероятность аномального всплеска (проверка z-score детекции)
        if random.random() < 0.05:
            cpu += random.uniform(25.0, 40.0)

        payload = {
            "device_id": self.device_id,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "cpu": round(max(0.0, min(100.0, cpu)), 2),
            "mem_mb": round(random.uniform(256, 4096), 1),
            "rps": round(random.uniform(1.0, 30.0), 2),
        }
        self.client.post("/api/v1/metrics", json=payload)

    @task(1)
    def read_analytics(self):
        self.client.get(f"/analyze/{self.device_id}")


class Analyst(HttpUser):
    """Лёгкий читатель сводки — имитация дашборда Grafana."""

    wait_time = between(0.5, 2.0)

    @task
    def summary(self):
        self.client.get("/analyze")

    @task
    def health(self):
        self.client.get("/healthz")