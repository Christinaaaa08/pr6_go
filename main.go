package main

import (
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/http"
	"runtime"
	"time"
)

type Metrics struct {
	Time       string  `json:"time"`
	Goroutines int     `json:"goroutines"`
	AllocMB    float64 `json:"alloc_mb"`
}

func collectMetrics() Metrics {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return Metrics{
		Time:       time.Now().Format(time.RFC3339),
		Goroutines: runtime.NumGoroutine(),
		AllocMB:    math.Round(float64(m.Alloc)/1024/1024*100) / 100,
	}
}

func metricsStreamHandler(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming unsupported", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	client := r.RemoteAddr
	log.Printf("[SSE] Клієнт підключився: %s", client)

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	send := func() bool {
		payload, err := json.Marshal(collectMetrics())
		if err != nil {
			log.Printf("[SSE] Помилка серіалізації: %v", err)
			return false
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", payload); err != nil {
			return false
		}
		flusher.Flush()
		return true
	}

	if !send() {
		return
	}
	for {
		select {
		case <-r.Context().Done():
			log.Printf("[SSE] Клієнт від'єднався: %s (таймер зупинено)", client)
			return
		case <-ticker.C:
			if !send() {
				log.Printf("[SSE] Помилка запису для %s, завершення потоку", client)
				return
			}
		}
	}
}

func main() {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/metrics/stream", metricsStreamHandler)

	log.Println("=== Real-Time Operations Gateway ===")
	log.Println("[СЕРВЕР] SSE-потік метрик: http://localhost:8080/api/v1/metrics/stream")
	log.Fatal(http.ListenAndServe(":8080", mux))
}
