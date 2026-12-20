package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	"iot-metrics-service/analytics"
	"iot-metrics-service/cache"
	"iot-metrics-service/handlers"
	"iot-metrics-service/metrics"
	"iot-metrics-service/models"
)

// Конфигурация из переменных окружения (задаётся ConfigMap в Kubernetes)
// ---------------------------------------------------------------------------
type config struct {
	Port         string
	RedisAddr    string
	RedisPass    string
	WindowSize   int
	Threshold    float64
	Workers      int
	BufferSize   int
	CacheTTL     time.Duration
	HistoryN     int64
	LogAnomalies bool
}

func loadConfig() config {
	c := config{
		Port:         envStr("PORT", "8080"),
		RedisAddr:    envStr("REDIS_ADDR", "localhost:6379"),
		RedisPass:    envStr("REDIS_PASSWORD", ""),
		WindowSize:   envInt("WINDOW_SIZE", 50),         // окно rolling average (ТЗ = 50)
		Threshold:    envFloat("ZSCORE_THRESHOLD", 2.0), // порог (ТЗ = 2)
		Workers:      envInt("ANALYTICS_WORKERS", 4),
		BufferSize:   envInt("METRICS_BUFFER", 8192),
		CacheTTL:     time.Duration(envInt("CACHE_TTL_SEC", 300)) * time.Second,
		HistoryN:     int64(envInt("HISTORY_LEN", 100)),
		LogAnomalies: envStr("LOG_ANOMALIES", "true") == "true",
	}
	return c
}

func main() {
	cfg := loadConfig()

	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	log.Printf("[main] starting iot-metrics-service port=%s redis=%s window=%d threshold=%.1f workers=%d",
		cfg.Port, cfg.RedisAddr, cfg.WindowSize, cfg.Threshold, cfg.Workers)

	// --- Prometheus ---
	metrics.Register()

	// --- Кэш Redis (degraded mode если недоступен) ---
	rds := cache.New(cfg.RedisAddr, cfg.RedisPass, cfg.CacheTTL, cfg.HistoryN)
	defer rds.Close()
	rds.SetHooks(metrics.IncCacheHit, metrics.IncCacheMiss, metrics.IncCacheError)

	// --- Аналитический движок (goroutines + channels) ---
	engine := analytics.NewEngine(analytics.EngineConfig{
		WindowSize: cfg.WindowSize,
		Threshold:  cfg.Threshold,
		Workers:    cfg.Workers,
		BufferSize: cfg.BufferSize,
	})

	var dropped int64
	engine.SetHooks(
		func(deviceID string) { metrics.IncAnomaly(deviceID) },
		metrics.IncProcessed,
		metrics.ObserveLatency,
	)

	// --- Горутина-подписчик на результаты кэш + логирование аномалий ---
	var cacheWrites int64
	go func() {
		for res := range engine.Results() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			if err := rds.CacheResult(ctx, res); err == nil {
				atomic.AddInt64(&cacheWrites, 1)
			}
			cancel()

			if cfg.LogAnomalies && res.IsAnomaly {
				log.Printf("[anomaly] device=%s cpu=%.2f z=%.2f (threshold=%.1fσ) avg_rps=%.1f",
					res.DeviceID, res.ZScore*res.StdDevCPU+res.RollingAvgCPU, // last value ≈ mean + z*stddev
					res.ZScore, res.Threshold, res.RollingAvgRPS)
			}
		}
	}()

	// --- Периодический экспорт gauge-метрик (раз в 5 секунд) ---
	go func() {
		t := time.NewTicker(5 * time.Second)
		defer t.Stop()
		for range t.C {
			snap := engine.Snapshot()
			for _, r := range snap {
				metrics.SetDeviceRPS(r.DeviceID, r.RollingAvgRPS)
			}
			metrics.SetDevices(engine.Devices())
			log.Printf("[stats] devices=%d cache_writes=%d dropped=%d",
				engine.Devices(), atomic.LoadInt64(&cacheWrites), atomic.LoadInt64(&dropped))
		}
	}()

	// --- HTTP-сервер (Go 1.22 ServeMux с method+path паттернами) ---
	mux := http.NewServeMux()
	h := handlers.New(engine, rds)
	h.Register(mux)

	rootMux := http.NewServeMux()
	rootMux.Handle("/", withRequestMetrics(mux))

	srv := &http.Server{
		Addr:              ":" + cfg.Port,
		Handler:           rootMux,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	go func() {
		log.Printf("[main] listening on :%s", cfg.Port)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("[main] server: %v", err)
		}
	}()

	// --- Плавное завершение ---
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	sig := <-stop
	log.Printf("[main] signal %s received, shutting down...", sig)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("[main] shutdown error: %v", err)
	}
	engine.Close() // закрывает канал -> воркеры дочитывают буфер и выходят
	time.Sleep(500 * time.Millisecond)
	log.Println("[main] bye")
}

// withRequestMetrics - счётчик запросов
func withRequestMetrics(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rw, r)

		ep := normalizeEndpoint(r.URL.Path)
		metrics.ObserveRequest(r.Method, ep, strconv.Itoa(rw.status))
		_ = start
	})
}

// statusWriter перехватывает код ответа для метрик.
type statusWriter struct {
	http.ResponseWriter
	status int
}

func (sw *statusWriter) WriteHeader(code int) {
	sw.status = code
	sw.ResponseWriter.WriteHeader(code)
}

// normalizeEndpoint схлопывает /analyze/id в шаблон
// чтобы кардинальность метрики не росла с числом устройств
func normalizeEndpoint(p string) string {
	switch {
	case p == "/api/v1/metrics":
		return "/api/v1/metrics"
	case p == "/analyze":
		return "/analyze"
	case len(p) > 9 && p[:9] == "/analyze/":
		return "/analyze/{id}"
	case p == "/healthz":
		return "/healthz"
	case p == "/metrics":
		return "/metrics"
	default:
		return "other"
	}
}

// --- env helpers ---

func envStr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func envFloat(key string, def float64) float64 {
	if v := os.Getenv(key); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}
	return def
}

// compile-time проверка использования импорта models (для читаемости)
var _ = models.Metric{}
