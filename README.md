# IoT Metrics Service

Сервис приёма и аналитики телеметрии IoT-устройств, написанный на **Go**.

Принимает точки телеметрии от устройств (CPU, память, RPS), обрабатывает их аналитическим движком на goroutines + channels и детектирует аномалии по **z-score** внутри скользящего окна (rolling average, окно = 50 событий, порог = 2σ). Результаты кэшируются в **Redis**, экспонируются в **Prometheus** и визуализируются в **Grafana**. Сервис развёрнут в Kubernetes с HPA-автоскейлингом и набором алертов.

## Архитектура

```
                ┌─────────────────────────────── iot-metrics-service ───────────────────────────────┐
IoT-устройства  │                                                                                   │
     │          │  HTTP (ServeMux, Go 1.22)          analytics.Engine                               │
     ▼          │  ┌──────────────┐   metricsCh    ┌─────────────────────┐                          │
 POST /api/v1/  │  │   handlers   ├───────────────►│  N воркер-горутин   │                          │
 metrics        │  │  (+validate) │   (буфер 8192) │  rolling window 50  │                          │
                │  └──────┬───────┘                │  z-score, stddev    │                          │
                │         │                        └──────────┬──────────┘                          │
                │         │                                   │ resultsCh                           │
                │         │                                   ▼                                     │
                │         │                        ┌─────────────────────┐      ┌───────────────┐   │
                │         ▼                        │ горутина-подписчик  ├─────►│    Redis      │   │
                │   GET /analyze                   │ (кэш + логи аномалий)│     │ latest + hist │   │
                │   GET /healthz                   └─────────────────────┘      └───────────────┘   │
                │   GET /metrics  ◄── prometheus client_golang (counter/gauge/histogram)            │
                └───────────────────────────────────────────────────────────────────────────────────┘
```

**Ключевые особенности:**

- **Backpressure без блокировок** — при переполнении канала точка отбрасывается, счётчик `iot_metrics_dropped_total` растёт;
- **Degraded mode** — при недоступном Redis сервис продолжает работать in-memory, кэш просто пропускается (`/healthz` отдаёт `degraded (redis unavailable)`, статус остаётся 200);
- **Онлайн-статистика** — rolling average и z-score считаются за O(1) на запись (кольцевой буфер с накопленными суммами);
- **Graceful shutdown** — SIGINT/SIGTERM → shutdown HTTP-сервера → закрытие канала → воркеры дочитывают буфер;
- **Низкая кардинальность метрик** — `/analyze/{id}` нормализуется в `/analyze/{id}` в Prometheus-лейблах.

## Структура проекта

```
iot-metrics-service/
├── main.go                  # точка входа: конфиг, HTTP-сервер, graceful shutdown
├── models/
│   └── metric.go            # модели Metric / AnalysisResult + валидация
├── handlers/
│   └── handler.go           # HTTP-слой: маршруты, JSON, метрики запросов
├── analytics/
│   ├── engine.go            # аналитическое ядро: воркеры, каналы, снапшоты
│   ├── window.go            # кольцевой буфер rolling window (avg/stddev/z-score)
│   └── engine_test.go       # тесты точности, аномалий, edge-cases, race
├── cache/
│   └── redis.go             # клиент Redis: latest + history, degraded mode
├── metrics/
│   └── prometheus.go        # реестр и хелперы Prometheus-метрик
├── loadtest/
│   └── locustfile.py        # нагрузочный сценарий Locust (симулятор роя устройств)
├── k8s/                     # манифесты Kubernetes (namespace iot-platform)
│   ├── 00-namespace.yaml    #   Namespace + ResourceQuota
│   ├── 10-configmap.yaml    #   конфигурация движка
│   ├── 20-app-deployment.yaml  # Deployment + Service (rolling update)
│   ├── 30-redis.yaml        #   Redis (maxmemory 256mb, allkeys-lru)
│   ├── 40-hpa.yaml          #   HPA 2→5 при CPU > 70%
│   ├── 50-ingress.yaml      #   NGINX Ingress (host iot.local)
│   └── monitoring/          #   Prometheus + Alertmanager + Grafana + алерты
├── Dockerfile               # multi-stage build, итоговый образ < 30 МБ
├── kind-config.yaml         # kind-кластер с пробросом 80/443 для Ingress
├── go.mod / go.sum
└── .gitignore
```

## API

| Метод | Путь | Описание | Ответы |
|-------|------|----------|--------|
| `POST` | `/api/v1/metrics` | Приём одной точки телеметрии | `202` accepted / queued, `400` invalid JSON, `422` ошибка валидации |
| `GET` | `/analyze` | Сводка аналитики по всем устройствам (с чтением из кэша) | `200` |
| `GET` | `/analyze/{device_id}` | Состояние одного устройства (кэш → движок) | `200` / `404` device not found |
| `GET` | `/healthz` | Liveness + состояние Redis | `200` (в т.ч. degraded) |
| `GET` | `/metrics` | Prometheus-метрики | `200` |

## Алгоритм детекции аномалий

Для каждого устройства independently ведётся `RollingWindow` (кольцевой буфер, размер = `WINDOW_SIZE`):

1. Каждая точка кладётся в окно; при заполнении вытесняется старейшая;
2. По окну онлайн-считаются скользящее среднее CPU/RPS и стандартное отклонение CPU;
3. Для последней точки вычисляется `z = (x − μ) / σ` (при `σ = 0` возвращается 0);
4. `|z| > ZSCORE_THRESHOLD` → `is_anomaly = true`;
5. Прогноз RPS = среднее по окну;
6. В Prometheus счётчик аномалий инкрементится только на **новых** аномалиях (переход normal → anomaly), чтобы счётчик не раздувался на длинных всплесках.

## Конфигурация (переменные окружения)

Задаётся через ConfigMap `iot-analytics-config` в Kubernetes.

| Переменная | По умолчанию | Описание |
|-----------|--------------|----------|
| `PORT` | `8080` | порт HTTP-сервера |
| `REDIS_ADDR` | `localhost:6379` | адрес Redis |
| `REDIS_PASSWORD` | — | пароль Redis |
| `WINDOW_SIZE` | `50` | размер окна rolling average (по ТЗ = 50) |
| `ZSCORE_THRESHOLD` | `2.0` | порог аномалии в сигмах (по ТЗ = 2) |
| `ANALYTICS_WORKERS` | `4` | число воркер-горутин движка |
| `METRICS_BUFFER` | `8192` | размер буфера канала метрик |
| `CACHE_TTL_SEC` | `300` | TTL записи `latest` в Redis (5 мин) |
| `HISTORY_LEN` | `100` | глубина истории на устройство в Redis |
| `LOG_ANOMALIES` | `true` | логировать обнаруженные аномалии |

## Метрики Prometheus

Экспортируются на `GET /metrics` (scrape interval 5s):

| Метрика | Тип | Лейблы | Описание |
|---------|-----|--------|----------|
| `iot_http_requests_total` | counter | `method`, `endpoint`, `status` | все HTTP-запросы (endpoint нормализуется) |
| `iot_metric_processing_seconds` | histogram | — | латентность обработки точки через движок |
| `iot_metrics_processed_total` | counter | — | обработано точек телеметрии |
| `iot_anomalies_detected_total` | counter | `device_id` | детекций аномалий |
| `iot_device_rps_avg` | gauge | `device_id` | rolling average RPS по устройству |
| `iot_devices_known` | gauge | — | число известных устройств |
| `iot_cache_ops_total` | counter | `result` (hit/miss/error) | операции кэша Redis |
| `iot_metrics_dropped_total` | counter | — | метрики, отброшенные при переполнении канала |

### Алерты (Prometheus rules)

| Алерт | Условие | Severity |
|-------|---------|----------|
| `HighAnomalyRate` | `increase(iot_anomalies_detected_total[1m]) > 5` | warning |
| `HighLatencyP95` | p95 обработки > 50 мс в течение 1 мин | warning |
| `MetricsDropping` | rate дропов > 10/с в течение 1 мин | critical |

Алерты уходят в Alertmanager (webhook-приёмник).

## Деплой в Kubernetes

Манифесты лежат в `k8s/`, namespace — `iot-platform`, всё разворачивается в порядке имён файлов.

### kind (локальный кластер)

```bash
# кластер с пробросом 80/443 для NGINX Ingress
kind create cluster --config kind-config.yaml

# образ в кластер
docker build -t iot-metrics-service:v1 .
kind load docker-image iot-metrics-service:v1 --name kind

# манифесты
kubectl apply -f k8s/00-namespace.yaml
kubectl apply -f k8s/10-configmap.yaml
kubectl apply -f k8s/20-app-deployment.yaml
kubectl apply -f k8s/30-redis.yaml
kubectl apply -f k8s/40-hpa.yaml
kubectl apply -f k8s/50-ingress.yaml
kubectl apply -f k8s/monitoring/

# доступ по iot.local
echo "$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' kind-control-plane) iot.local" | sudo tee -a /etc/hosts
```

### Мониторинг

```bash
kubectl -n iot-platform port-forward svc/prometheus 9090:9090   # Prometheus
kubectl -n iot-platform port-forward svc/grafana 3000:3000      # Grafana (admin/admin)
kubectl -n iot-platform port-forward svc/iot-metrics-service 8080:8080  # сервис
```

Datasource Prometheus провижинится автоматически. Ожидаемые дашборды (по ТЗ): IoT Overview, Latency & RPS, Anomalies.

### Ключевые настройки кластера

- **Deployment**: 2 реплики, rolling update (`maxSurge: 1, maxUnavailable: 0`), probes на `/healthz`, `readOnlyRootFilesystem`, non-root;
- **HPA**: 2 → 5 реплик при CPU > 70%; scale-up +2 пода / 30 с, scale-down −1 под / 60 с (стабилизация 30/120 с);
- **ResourceQuota**: requests 4 CPU / 8Gi, limits 8 CPU / 16Gi;
- **Ingress**: host `iot.local`, пути `/api/v1/metrics`, `/analyze`, `/metrics`, body limit 1 MB.

## Нагрузочное тестирование (Locust)

Сценарий `loadtest/locustfile.py` симулирует рой IoT-устройств: каждый виртуальный пользователь — устройство с собственным профилем CPU и ~5% вероятностью аномального всплеска (проверка z-score детекции), плюс пользователи-«аналитики», читающие сводку как дашборд Grafana.

```bash
kubectl -n iot-platform port-forward svc/iot-metrics-service 8080:8080

locust -f loadtest/locustfile.py --host http://localhost:8080 --users 300 --spawn-rate 20 -t 5m --headless
```

Целевые показатели: **≥ 1000 RPS, p95 < 50 мс, ошибки ~0**.