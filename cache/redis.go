package cache

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/redis/go-redis/v9"

	"iot-metrics-service/models"
)

// Redis - слой кэширования результатов аналитики
//
// Ключи:  metrics:{device_id}:latest   -> AnalysisResult (TTL 5 мин)
//
//	metrics:{device_id}:history  -> список последних N точек (LPUSH + LTRIM)
//
// если Redis недоступен - сервис переходит в degraded-режим (работает in-memory, кэш пропускается)
type Redis struct {
	client   *redis.Client
	ttl      time.Duration
	historyN int64

	// счётчики для Prometheus
	hits, misses, errors func()
}

// New создание клиента и проверка соединения
func New(addr, password string, ttl time.Duration, historyN int64) *Redis {
	r := &Redis{
		client: redis.NewClient(&redis.Options{
			Addr:         addr,
			Password:     password,
			DB:           0,
			DialTimeout:  2 * time.Second,
			ReadTimeout:  1 * time.Second,
			WriteTimeout: 1 * time.Second,
			PoolSize:     50,
			MinIdleConns: 10,
		}),
		ttl:      ttl,
		historyN: historyN,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := r.client.Ping(ctx).Err(); err != nil {
		log.Printf("[cache] redis ping failed (degraded mode): %v", err)
	} else {
		log.Printf("[cache] redis connected: %s", addr)
	}
	return r
}

// SetHooks регистрирует счётчики hits, misses, errors для Prometheus
func (r *Redis) SetHooks(hits, misses, errors func()) {
	r.hits, r.misses, r.errors = hits, misses, errors
}

// Healthy - проверка состояния Redis
func (r *Redis) Healthy(ctx context.Context) bool {
	return r.client.Ping(ctx).Err() == nil
}

// CacheResult пишет результат аналитики в кэш и обновляет историю устройства
func (r *Redis) CacheResult(ctx context.Context, res models.AnalysisResult) error {
	payload, err := json.Marshal(res)
	if err != nil {
		return err
	}
	key := "metrics:" + res.DeviceID + ":latest"

	pipe := r.client.Pipeline()
	pipe.Set(ctx, key, payload, r.ttl)
	pipe.LPush(ctx, "metrics:"+res.DeviceID+":history", payload)
	pipe.LTrim(ctx, "metrics:"+res.DeviceID+":history", 0, r.historyN-1)
	if _, err := pipe.Exec(ctx); err != nil {
		r.bumpErrors()
		return err
	}
	return nil
}

// GetCached - чтение последнего результата из кэша
func (r *Redis) GetCached(ctx context.Context, deviceID string) (*models.AnalysisResult, bool) {
	key := "metrics:" + deviceID + ":latest"
	val, err := r.client.Get(ctx, key).Result()
	if err == redis.Nil {
		r.bumpMisses()
		return nil, false
	} else if err != nil {
		r.bumpErrors()
		return nil, false
	}

	var res models.AnalysisResult
	if err := json.Unmarshal([]byte(val), &res); err != nil {
		r.bumpErrors()
		return nil, false
	}
	r.bumpHits()
	return &res, true
}

// History - последние N точек устройства из кэша
func (r *Redis) History(ctx context.Context, deviceID string, n int64) ([]models.AnalysisResult, error) {
	vals, err := r.client.LRange(ctx, "metrics:"+deviceID+":history", 0, n-1).Result()
	if err != nil {
		r.bumpErrors()
		return nil, err
	}
	out := make([]models.AnalysisResult, 0, len(vals))
	for _, v := range vals {
		var res models.AnalysisResult
		if json.Unmarshal([]byte(v), &res) == nil {
			out = append(out, res)
		}
	}
	return out, nil
}

func (r *Redis) bumpHits() {
	if r.hits != nil {
		r.hits()
	}
}
func (r *Redis) bumpMisses() {
	if r.misses != nil {
		r.misses()
	}
}
func (r *Redis) bumpErrors() {
	if r.errors != nil {
		r.errors()
	}
}

// Close закрывает пул соединений.
func (r *Redis) Close() error { return r.client.Close() }
