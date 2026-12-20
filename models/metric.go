package models

import "time"

// Metric - одна точка телеметрии от IoT-устройства
type Metric struct {
	DeviceID  string    `json:"device_id"`
	Timestamp time.Time `json:"timestamp"`
	CPU       float64   `json:"cpu"` // % загрузки CPU (0..100)
	MemMB     float64   `json:"mem_mb"`
	RPS       float64   `json:"rps"` // запросов/с сгенерированные устройством
}

// Validate - валидация входящего JSON
func (m *Metric) Validate() error {
	if m.DeviceID == "" {
		return ErrEmptyDeviceID
	}
	if m.CPU < 0 || m.CPU > 100 {
		return ErrCPURange
	}
	if m.Timestamp.IsZero() {
		m.Timestamp = time.Now().UTC()
	}
	return nil
}

// AnalysisResult - результат аналитического движка для устройства
type AnalysisResult struct {
	DeviceID      string    `json:"device_id"`
	Samples       int       `json:"samples"`
	RollingAvgCPU float64   `json:"rolling_avg_cpu"`
	RollingAvgRPS float64   `json:"rolling_avg_rps"`
	PredictedRPS  float64   `json:"predicted_rps"` // прогноз = среднее по окну
	StdDevCPU     float64   `json:"stddev_cpu"`
	ZScore        float64   `json:"z_score"`
	IsAnomaly     bool      `json:"is_anomaly"`
	Threshold     float64   `json:"threshold_sigma"`
	LastUpdated   time.Time `json:"last_updated"`
}

// Errors пакета models
type MetricError string

func (e MetricError) Error() string { return string(e) }

const (
	ErrEmptyDeviceID = MetricError("device_id is required")
	ErrCPURange      = MetricError("cpu must be in range [0, 100]")
)
