// Package server は HTTP のハンドラーをまとめる。
package server

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"training-pfe/dora-metrics-service/internal/dora"
	"training-pfe/dora-metrics-service/internal/ingest"
)

const (
	maxEventBytes = 1 << 20
	defaultDays   = 30
	maxDays       = 365
)

// Ingester は、受け取ったイベントを記録する。
type Ingester interface {
	Ingest(ctx context.Context, e cloudevents.Event) error
}

// HelloResponse は GET /hello の応答。
type HelloResponse struct {
	Service string `json:"service"`
	Message string `json:"message"`
}

// NewHandler は、サービスのすべてのエンドポイントを登録したハンドラーを返す。
func NewHandler(service string, store *dora.Store, runs *dora.PipelineRunStore, ingester Ingester, logger *slog.Logger) http.Handler {
	registry := prometheus.NewRegistry()
	registry.MustRegister(newCollector(store, runs, time.Now))

	mux := http.NewServeMux()
	mux.HandleFunc("GET /hello", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, HelloResponse{Service: service, Message: "Hello, World"})
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "UP"})
	})
	mux.HandleFunc("POST /events", receiveEvent(ingester, logger))
	mux.HandleFunc("GET /deployments", func(w http.ResponseWriter, _ *http.Request) {
		deployments := store.All()
		if deployments == nil {
			deployments = []dora.Deployment{}
		}
		writeJSON(w, http.StatusOK, deployments)
	})
	mux.HandleFunc("GET /dora", func(w http.ResponseWriter, r *http.Request) {
		if days, ok := parseDays(w, r); ok {
			writeJSON(w, http.StatusOK, dora.Summarize(store.All(), time.Now(), days))
		}
	})
	mux.HandleFunc("GET /pipelines", func(w http.ResponseWriter, r *http.Request) {
		if days, ok := parseDays(w, r); ok {
			writeJSON(w, http.StatusOK, dora.SummarizePipelines(runs.All(), time.Now(), days))
		}
	})
	mux.Handle("GET /metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	return mux
}

// parseDays は、集計の期間(クエリの days)を読む。正しくないときは、エラーを返して false にする。
func parseDays(w http.ResponseWriter, r *http.Request) (int, bool) {
	v := r.URL.Query().Get("days")
	if v == "" {
		return defaultDays, true
	}
	days, err := strconv.Atoi(v)
	if err != nil || days < 1 || days > maxDays {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "days must be between 1 and 365"})
		return 0, false
	}
	return days, true
}

// receiveEvent は、CloudEvents(HTTP の structured モードと binary モード)を受け取る。
func receiveEvent(ingester Ingester, logger *slog.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, maxEventBytes)
		e, err := cloudevents.NewEventFromHTTPRequest(r)
		if err == nil {
			err = e.Validate()
		}
		if err != nil {
			logger.Warn("not a valid CloudEvent", "error", err)
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "not a valid CloudEvent"})
			return
		}
		switch err := ingester.Ingest(r.Context(), *e); {
		case errors.Is(err, ingest.ErrInvalidEvent):
			logger.Warn("invalid event", "id", e.ID(), "type", e.Type(), "error", err)
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		case err != nil:
			logger.Error("failed to record event", "id", e.ID(), "type", e.Type(), "error", err)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to record event"})
		default:
			w.WriteHeader(http.StatusAccepted)
		}
	}
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
