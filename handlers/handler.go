package handlers

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"iot-metrics-service/analytics"
	"iot-metrics-service/cache"
	"iot-metrics-service/metrics"
	"iot-metrics-service/models"
)

// Handler - HTTP слой сервиса
type Handler struct {
	engine *analytics.Engine
	cache  *cache.Redis
}

func New(e *analytics.Engine, c *cache.Redis) *Handler {
	return &Handler{engine: e, cache: c}
}

// Register монтирует маршруты на ServeMux
func (h *Handler) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST /api/v1/metrics", h.IngestMetric)
	mux.HandleFunc("GET /analyze", h.AnalyzeAll)
	mux.HandleFunc("GET /analyze/{device_id}", h.AnalyzeDevice)
	mux.HandleFunc("GET /healthz", h.Health)
	mux.Handle("GET /metrics", promhttp.Handler())
}

// IngestMetric - POST /api/v1/metrics
// Приём одной точки телеметрии
func (h *Handler) IngestMetric(w http.ResponseWriter, r *http.Request) {
	defer func() {
		if rec := recover(); rec != nil {
			log.Printf("[ingest] panic: %v", rec)
			http.Error(w, `{"error":"internal error"}`, http.StatusInternalServerError)
		}
	}()

	var m models.Metric
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)) // 64 KB лимит
	if err := dec.Decode(&m); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}

	if err := m.Validate(); err != nil {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": err.Error()})
		return
	}

	ok := h.engine.Submit(m)
	if !ok {
		metrics.IncDropped()
		writeJSON(w, http.StatusAccepted, map[string]string{"status": "queued (backpressure)"})
		return
	}

	writeJSON(w, http.StatusAccepted, map[string]string{"status": "accepted"})
}

// AnalyzeAll - GET /analyze сводка по всем устройствам
func (h *Handler) AnalyzeAll(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()

	results := h.engine.Snapshot()
	out := make([]map[string]any, 0, len(results))
	for _, res := range results {
		cached, ok := cachedResult(ctx, h.cache, res.DeviceID)
		if ok && cached != nil {
			res = *cached
		}
		metrics.SetDeviceRPS(res.DeviceID, res.RollingAvgRPS)
		out = append(out, resultToMap(res))
	}

	metrics.SetDevices(h.engine.Devices())
	writeJSON(w, http.StatusOK, map[string]any{
		"devices": len(out),
		"items":   out,
	})
}

// AnalyzeDevice — GET /analyze/device_id состояние одного устройства
func (h *Handler) AnalyzeDevice(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("device_id")
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()

	// кэш
	if cached, ok := cachedResult(ctx, h.cache, id); ok && cached != nil {
		writeJSON(w, http.StatusOK, resultToMap(*cached))
		return
	}

	// движок
	res, ok := h.engine.Get(id)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "device not found"})
		return
	}

	metrics.SetDeviceRPS(res.DeviceID, res.RollingAvgRPS)
	writeJSON(w, http.StatusOK, resultToMap(res))
}

// Health - GET /healthz: liveness + состояние Redis
func (h *Handler) Health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()

	redisOK := h.cache.Healthy(ctx)
	status := "ok"
	if !redisOK {
		status = "degraded (redis unavailable)" // остаётся 200 - сервис жив без Redis
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"status":       status,
		"redis":        redisOK,
		"devices":      h.engine.Devices(),
		"uptime_check": time.Now().UTC().Format(time.RFC3339),
	})
}

// --- helpers ---

func cachedResult(ctx context.Context, c *cache.Redis, id string) (*models.AnalysisResult, bool) {
	if c == nil {
		return nil, false
	}
	return c.GetCached(ctx, id)
}

func resultToMap(res models.AnalysisResult) map[string]any {
	return map[string]any{
		"device_id":       res.DeviceID,
		"samples":         res.Samples,
		"rolling_avg_cpu": round2(res.RollingAvgCPU),
		"rolling_avg_rps": round2(res.RollingAvgRPS),
		"predicted_rps":   round2(res.PredictedRPS),
		"stddev_cpu":      round2(res.StdDevCPU),
		"z_score":         round3(res.ZScore),
		"is_anomaly":      res.IsAnomaly,
		"threshold_sigma": res.Threshold,
		"last_updated":    res.LastUpdated.Format(time.RFC3339),
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func round2(f float64) float64 { return float64(int(f*100+0.5)) / 100 }
func round3(f float64) float64 {
	if f < 0 {
		return float64(int(f*1000-0.5)) / 1000
	}
	return float64(int(f*1000+0.5)) / 1000
}
