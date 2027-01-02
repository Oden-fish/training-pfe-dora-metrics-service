// Command dora-metrics-service は、CloudEvents / CDEvents を受け取り、DORA メトリクスを集計するサービス。
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"training-pfe/dora-metrics-service/internal/cdevents"
	"training-pfe/dora-metrics-service/internal/dora"
	"training-pfe/dora-metrics-service/internal/image"
	"training-pfe/dora-metrics-service/internal/ingest"
	"training-pfe/dora-metrics-service/internal/server"
)

const (
	serviceName = "dora-metrics-service"
	defaultPort = "8085"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(logger); err != nil {
		logger.Error("server stopped with error", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	port := os.Getenv("PORT")
	if port == "" {
		port = defaultPort
	}

	// デプロイの記録を保存するファイル。空のときは、メモリにだけ保存する(終了すると消える)
	store, err := dora.OpenStore(os.Getenv("DORA_DATA_FILE"))
	if err != nil {
		return err
	}
	// CI の実行の記録を保存するファイル。空のときは、同じくメモリにだけ保存する
	runs, err := dora.OpenPipelineRunStore(os.Getenv("DORA_PIPELINE_RUNS_FILE"))
	if err != nil {
		return err
	}
	ingester := &ingest.Ingester{
		ImagePrefix: os.Getenv("DORA_IMAGE_PREFIX"),
		Store:       store,
		Runs:        runs,
		CommitTimes: image.Registry{Insecure: os.Getenv("DORA_REGISTRY_INSECURE") == "true"},
		Logger:      logger,
	}
	// 記録したものを CDEvents にして送る先(Knative Eventing の Broker など)。空のときは送らない
	if sink := os.Getenv("DORA_EVENTS_SINK"); sink != "" {
		publisher, err := cdevents.NewPublisher(sink)
		if err != nil {
			return err
		}
		ingester.Publisher = publisher
	}

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           server.NewHandler(serviceName, store, runs, ingester, logger),
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		logger.Info("listening", "service", serviceName, "addr", srv.Addr)
		errCh <- srv.ListenAndServe()
	}()

	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		logger.Info("shutting down")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return srv.Shutdown(shutdownCtx)
}
