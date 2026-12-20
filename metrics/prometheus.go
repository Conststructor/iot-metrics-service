package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
)

var (
	// счётчик принятых HTTP-запросов (по эндпоинту и методу)
	httpRequests = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "iot_http_requests_total",
			Help: "Total HTTP requests handled by the service.",
		},
		[]string{"method", "endpoint", "status"},
	)

	// гистограмма латентности обработки метрики
	httpLatency = prometheus.NewHistogram(
		prometheus.HistogramOpts{
			Name:    "iot_metric_processing_seconds",
			Help:    "Time spent processing one metric through the analytics engine.",
			Buckets: prometheus.DefBuckets, // .005 ... 10
		},
	)

	// счётчик обработанных точек телеметрии
	metricsProcessed = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "iot_metrics_processed_total",
			Help: "Total telemetry points accepted by the analytics engine.",
		},
	)

	// счётчик обнаруженных аномалий по устройствам
	anomaliesDetected = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "iot_anomalies_detected_total",
			Help: "Total anomaly detections (z-score beyond threshold).",
		},
		[]string{"device_id"},
	)

	// текущий rolling average RPS по устройствам
	rpsGauge = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "iot_device_rps_avg",
			Help: "Rolling average RPS per device (window=50).",
		},
		[]string{"device_id"},
	)

	// число известных устройств.
	devicesGauge = prometheus.NewGauge(
		prometheus.GaugeOpts{
			Name: "iot_devices_known",
			Help: "Number of distinct devices seen by the engine.",
		},
	)

	// счётчики кэша Redis.
	cacheOps = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "iot_cache_ops_total",
			Help: "Redis cache operations by result (hit|miss|error).",
		},
		[]string{"result"},
	)

	// счётчик отброшенных метрик при переполнении канала.
	droppedMetrics = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "iot_metrics_dropped_total",
			Help: "Telemetry points dropped due to full analytics channel.",
		},
	)
)

// Register - регистрирует все метрики в реестре + стандартные
// метрики горутин
func Register() {
	prometheus.MustRegister(
		httpRequests,
		httpLatency,
		metricsProcessed,
		anomaliesDetected,
		rpsGauge,
		devicesGauge,
		cacheOps,
		droppedMetrics,
		// collectors.NewGoCollector(),
	)
}

// --- Публичные хелперы для других пакетов ---

func ObserveRequest(method, endpoint, status string) {
	httpRequests.WithLabelValues(method, endpoint, status).Inc()
}

func ObserveLatency(seconds float64) { httpLatency.Observe(seconds) }

func IncProcessed() { metricsProcessed.Inc() }

func IncAnomaly(deviceID string) { anomaliesDetected.WithLabelValues(deviceID).Inc() }

func SetDeviceRPS(deviceID string, v float64) { rpsGauge.WithLabelValues(deviceID).Set(v) }

func SetDevices(n int) { devicesGauge.Set(float64(n)) }

func IncCacheHit()   { cacheOps.WithLabelValues("hit").Inc() }
func IncCacheMiss()  { cacheOps.WithLabelValues("miss").Inc() }
func IncCacheError() { cacheOps.WithLabelValues("error").Inc() }
func IncDropped()    { droppedMetrics.Inc() }
