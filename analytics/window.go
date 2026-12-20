package analytics

import (
	"math"
	"sync"
)

// RollingWindow - кольцевой буфер фиксированного размера с онлайн-статистикой
//
// Хранит пары (cpu, rps) и поддерживает rolling average по каждому полю
// стандартное отклонение z-score для последней точки
type RollingWindow struct {
	mu     sync.Mutex
	size   int
	cpu    []float64
	rps    []float64
	head   int // индекс следующей записи
	count  int // сколько элементов реально заполнено
	sumCPU float64
	sumRPS float64
}

// NewRollingWindow - создаёт окно заданного размера (ТЗ = 50 событий)
func NewRollingWindow(size int) *RollingWindow {
	if size <= 0 {
		size = 50
	}
	return &RollingWindow{
		size: size,
		cpu:  make([]float64, size),
		rps:  make([]float64, size),
	}
}

// Push добавляет точку. Если окно заполнено вытесняет самую старую запись
func (w *RollingWindow) Push(cpu, rps float64) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.count == w.size {
		// вытесняем старейший элемент
		w.sumCPU -= w.cpu[w.head]
		w.sumRPS -= w.rps[w.head]
	} else {
		w.count++
	}
	w.cpu[w.head] = cpu
	w.rps[w.head] = rps
	w.sumCPU += cpu
	w.sumRPS += rps
	w.head = (w.head + 1) % w.size
}

// Avg возвращает скользящее среднее по окну.
func (w *RollingWindow) Avg() (avgCPU, avgRPS float64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.count == 0 {
		return 0, 0
	}
	return w.sumCPU / float64(w.count), w.sumRPS / float64(w.count)
}

// Stats возвращает среднее и стандартное отклонение CPU по окну.
func (w *RollingWindow) Stats() (mean, stddev float64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.count == 0 {
		return 0, 0
	}
	mean = w.sumCPU / float64(w.count)

	var sq float64
	for i := 0; i < w.count; i++ {
		d := w.cpu[i] - mean
		sq += d * d
	}
	return mean, math.Sqrt(sq / float64(w.count))
}

// ZScoreLast вычисляет z-score последней добавленной точки
// Если stddev == 0 z-score считается равным 0 чтобы не делить на ноль.
func (w *RollingWindow) ZScoreLast() float64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.count < 2 {
		return 0
	}
	mean := w.sumCPU / float64(w.count)

	var sq float64
	for i := 0; i < w.count; i++ {
		d := w.cpu[i] - mean
		sq += d * d
	}
	stddev := math.Sqrt(sq / float64(w.count))
	if stddev == 0 {
		return 0
	}

	lastIdx := (w.head - 1 + w.size) % w.size
	return (w.cpu[lastIdx] - mean) / stddev
}

// Len - число заполненных ячеек
func (w *RollingWindow) Len() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.count
}
