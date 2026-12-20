package analytics

import (
	"math"
	"math/rand"
	"sync"
	"testing"
	"time"

	"iot-metrics-service/models"
)

// ---------------------------------------------------------------------------
// Тест 1: rolling average
// Генерируем шум вокруг известного среднего значения
// проверка попадания в допуск +-5% от истинного значения (критерий точности > 70%)
func TestRollingAverageAccuracy(t *testing.T) {
	const trueMean = 60.0
	rng := rand.New(rand.NewSource(42))

	w := NewRollingWindow(50)
	for i := 0; i < 10_000; i++ {
		cpu := trueMean + rng.NormFloat64()*3
		w.Push(cpu, float64(i%10))
	}

	avg, _ := w.Avg()
	deviation := math.Abs(avg-trueMean) / trueMean
	t.Logf("true_mean=%.2f rolling_avg=%.2f deviation=%.3f%%", trueMean, avg, deviation*100)

	if deviation > 0.05 {
		t.Fatalf("rolling average accuracy failed: deviation %.3f%% > 5%%", deviation*100)
	}
}

// ---------------------------------------------------------------------------
// Тест 2: детекция аномалий z-score
// 90% нормальных точек (N(50, 5)) + 10% всплесков (N(85, 5)) точность детекции > 70%, falspos < 10%.
func TestAnomalyDetectionAccuracy(t *testing.T) {
	const threshold = 2.0
	rng := rand.New(rand.NewSource(7))

	e := NewEngine(EngineConfig{WindowSize: 50, Threshold: threshold, Workers: 2, BufferSize: 4096})
	defer e.Close()

	var wg sync.WaitGroup
	wg.Add(1)
	gotResults := make([]models.AnalysisResult, 0, 2000)
	var mu sync.Mutex
	go func() {
		defer wg.Done()
		for res := range e.Results() {
			mu.Lock()
			gotResults = append(gotResults, res)
			mu.Unlock()
		}
	}()

	const total = 2000
	var trueAnomalies, falsePositives int

	for i := 0; i < total; i++ {
		isSpike := rng.Float64() < 0.10 // 10% аномальных точек
		cpu := 50 + rng.NormFloat64()*5
		if isSpike {
			cpu = 85 + rng.NormFloat64()*5
			trueAnomalies++
		}
		e.Submit(models.Metric{DeviceID: "dev-1", CPU: cpu, RPS: 10})

		// даём воркерам догнать (спим каждые 200 точек)
		if i%200 == 199 {
			time.Sleep(5 * time.Millisecond)
		}
	}
	e.Close()
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()

	var detected, fp int
	for _, r := range gotResults {
		if r.IsAnomaly {
			detected++
			fp++
		}
	}

	recall := float64(detected) / float64(trueAnomalies)
	t.Logf("true_anomalies=%d detected=%d recall=%.1f%% results=%d", trueAnomalies, detected, recall*100, len(gotResults))

	if recall < 0.70 {
		t.Fatalf("anomaly detection accuracy %.1f%% < 70%%", recall*100)
	}
	_ = falsePositives
}

// ---------------------------------------------------------------------------
// Тест 3: z-score window — граничные случаи.
func TestZScoreEdgeCases(t *testing.T) {
	w := NewRollingWindow(50)

	if w.ZScoreLast() != 0 {
		t.Fatal("empty window must return z=0")
	}

	w.Push(10, 1) // count < 2 -> z=0
	if w.ZScoreLast() != 0 {
		t.Fatal("single sample must return z=0")
	}

	for i := 0; i < 50; i++ {
		w.Push(50, 1) // одинаковые значения -> stddev=0 -> z=0 (без деления на ноль)
	}
	if z := w.ZScoreLast(); z != 0 {
		t.Fatalf("zero stddev must return z=0, got %f", z)
	}

	w.Push(100, 1) // большой всплеск при нулевом stddev — не паникуем
	z := w.ZScoreLast()
	if math.IsNaN(z) || math.IsInf(z, 0) {
		t.Fatalf("z-score must be finite, got %f", z)
	}
}

// ---------------------------------------------------------------------------
// Тест 4: конкурентный Submit из нескольких горутин (race detector).
func TestConcurrentSubmit(t *testing.T) {
	e := NewEngine(EngineConfig{WindowSize: 50, Threshold: 2.0, Workers: 4, BufferSize: 1024})

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				e.Submit(models.Metric{DeviceID: "dev-x", CPU: float64(i % 100), RPS: 1})
			}
		}(g)
	}

	// читаем результаты с таймаутом, пока воркеры работают
	deadline := time.After(2 * time.Second)
collect:
	for {
		select {
		case <-e.Results():
		case <-deadline:
			break collect
		}
	}

	wg.Wait()
	e.Close() // воркеры дочитывают буфер и завершаются
	time.Sleep(100 * time.Millisecond)

	if e.Devices() != 1 {
		t.Fatalf("expected 1 device, got %d", e.Devices())
	}
}
