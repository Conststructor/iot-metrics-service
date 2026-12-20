package analytics

import (
	"log"
	"sync"
	"time"

	"iot-metrics-service/models"
)

// Engine — аналитическое ядро сервиса.
// Каждое устройство детектируется независимо: свой rolling average (окно 50)
// своё станд отклонение, свой z-score.
type Engine struct {
	metricsCh chan models.Metric
	resultsCh chan models.AnalysisResult // для подписчиков/логов

	windowSize int
	threshold  float64
	workers    int

	mu      sync.RWMutex
	windows map[string]*RollingWindow
	lastRes map[string]models.AnalysisResult

	// Счётчики для Prometheus-метрик.
	anomalyTotal func(deviceID string)
	sampleTotal  func()
	latencyObs   func(seconds float64)

	wg        sync.WaitGroup
	closeOnce sync.Once
}

// EngineConfig — параметры движка (приходят из ConfigMap).
type EngineConfig struct {
	WindowSize int     // окно rolling average, по ТЗ 50
	Threshold  float64 // порог z-score, по ТЗ 2.0
	Workers    int     // кол-во воркер-горутин
	BufferSize int     // размер канала метрик
}

// NewEngine конструирует движок и запускает воркеры.
func NewEngine(cfg EngineConfig) *Engine {
	if cfg.WindowSize <= 0 {
		cfg.WindowSize = 50
	}
	if cfg.Threshold <= 0 {
		cfg.Threshold = 2.0
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 4
	}
	if cfg.BufferSize <= 0 {
		cfg.BufferSize = 8192
	}

	e := &Engine{
		metricsCh:  make(chan models.Metric, cfg.BufferSize),
		resultsCh:  make(chan models.AnalysisResult, 256),
		windowSize: cfg.WindowSize,
		threshold:  cfg.Threshold,
		workers:    cfg.Workers,
		windows:    make(map[string]*RollingWindow),
		lastRes:    make(map[string]models.AnalysisResult),
	}

	for i := 0; i < e.workers; i++ {
		e.wg.Add(1)
		go func(id int) {
			defer e.wg.Done()
			e.worker(id)
		}(i)
	}

	return e
}

// Submit кладёт метрику в канал. Не блокирует при переполнении
// при полном буфере метрика отбрасывается
func (e *Engine) Submit(m models.Metric) bool {
	select {
	case e.metricsCh <- m:
		return true
	default:
		return false
	}
}

// worker - горутина читающая метрики из общего канала
func (e *Engine) worker(id int) {
	for m := range e.metricsCh {
		start := time.Now()
		res := e.process(m)
		if e.latencyObs != nil {
			e.latencyObs(time.Since(start).Seconds())
		}

		select {
		case e.resultsCh <- res:
		default: // подписчики медленные — не блокируем воркер
		}
	}
	log.Printf("[analytics] worker %d stopped", id)
}

// process - ядро расчётов для одной метрики
func (e *Engine) process(m models.Metric) models.AnalysisResult {
	e.mu.Lock()
	w, ok := e.windows[m.DeviceID]
	if !ok {
		w = NewRollingWindow(e.windowSize)
		e.windows[m.DeviceID] = w
	}
	e.mu.Unlock()

	w.Push(m.CPU, m.RPS)

	avgCPU, avgRPS := w.Avg()
	_, stddev := w.Stats()
	z := w.ZScoreLast()
	isAnomaly := z > e.threshold || z < -e.threshold

	res := models.AnalysisResult{
		DeviceID:      m.DeviceID,
		Samples:       w.Len(),
		RollingAvgCPU: avgCPU,
		RollingAvgRPS: avgRPS,
		PredictedRPS:  avgRPS, // прогноз следующего окна = среднее по окну
		StdDevCPU:     stddev,
		ZScore:        z,
		IsAnomaly:     isAnomaly,
		Threshold:     e.threshold,
		LastUpdated:   time.Now().UTC(),
	}

	e.mu.Lock()
	prev, hadPrev := e.lastRes[m.DeviceID]
	e.lastRes[m.DeviceID] = res
	e.mu.Unlock()

	if e.sampleTotal != nil {
		e.sampleTotal()
	}
	if isAnomaly && (!hadPrev || !prev.IsAnomaly) {
		// считаем только новые аномалии
		// чтоб счётчик не раздувался на длинных всплесках
		if e.anomalyTotal != nil {
			e.anomalyTotal(m.DeviceID)
		}
	}
	return res
}

// Snapshot - текущее состояние аналитики по всем устройствам
func (e *Engine) Snapshot() []models.AnalysisResult {
	e.mu.RLock()
	defer e.mu.RUnlock()

	out := make([]models.AnalysisResult, 0, len(e.lastRes))
	for _, r := range e.lastRes {
		out = append(out, r)
	}
	return out
}

// Get - состояние по конкретному устройству
func (e *Engine) Get(deviceID string) (models.AnalysisResult, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	r, ok := e.lastRes[deviceID]
	return r, ok
}

// Devices - количество известных устройств
func (e *Engine) Devices() int {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return len(e.windows)
}

// Results - канал результатов для горутин-подписчиков (логи, алерты)
func (e *Engine) Results() <-chan models.AnalysisResult {
	return e.resultsCh
}

// Close - мягкая остановка воркеров
func (e *Engine) Close() {
	e.closeOnce.Do(func() {
		close(e.metricsCh)
		go func() {
			e.wg.Wait()        // ждём всех воркеров
			close(e.resultsCh) // закрываем канал результатов
		}()
	})
}

// SetHooks - регистрация функций-хуков для Prometheus-метрик
// чтоб analytics не зависел напрямую от пакета metrics
func (e *Engine) SetHooks(anomaly func(string), sample func(), latency func(float64)) {
	e.anomalyTotal = anomaly
	e.sampleTotal = sample
	e.latencyObs = latency
}
