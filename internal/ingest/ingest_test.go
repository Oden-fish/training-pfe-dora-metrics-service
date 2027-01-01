package ingest_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"

	"training-pfe/dora-metrics-service/internal/dora"
	"training-pfe/dora-metrics-service/internal/ingest"
)

type commitTimesFunc func(image string) (*time.Time, error)

func (f commitTimesFunc) CommittedAt(_ context.Context, image string) (*time.Time, error) {
	return f(image)
}

func newEvent(t *testing.T, eventType string, data any) cloudevents.Event {
	t.Helper()
	e := cloudevents.NewEvent()
	e.SetID("1")
	e.SetSource("/test")
	e.SetType(eventType)
	e.SetTime(time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC))
	if err := e.SetData(cloudevents.ApplicationJSON, data); err != nil {
		t.Fatalf("SetData: %v", err)
	}
	return e
}

// レジストリから読めなくてもデプロイは記録する。既製のイメージは数えず、変わっていないイメージは問い合わせない。
func TestIngest(t *testing.T) {
	store, err := dora.OpenStore("")
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	lookups := 0
	ingester := &ingest.Ingester{
		ImagePrefix: "localhost:5000/team/loan-",
		Store:       store,
		CommitTimes: commitTimesFunc(func(string) (*time.Time, error) {
			lookups++
			return nil, errors.New("registry is down")
		}),
		Logger: slog.New(slog.DiscardHandler),
	}

	argocd := newEvent(t, ingest.TypeApplicationDeployed, map[string]any{
		"application": "app", "environment": "dev",
		"images": []string{"localhost:5000/team/loan-portal:v1@sha256:abc", "localhost:5000/other:v1", "postgres:19"},
	})
	cdevent := newEvent(t, "dev.cdevents.service.deployed.0.3.0", map[string]any{
		"context": map[string]any{"timestamp": "2027-01-03T00:00:00Z"},
		"subject": map[string]any{"id": "loan-portal", "content": map[string]any{
			"environment": map[string]any{"id": "dev"}, "artifactId": "localhost:5000/team/loan-portal:v2",
		}},
	})
	for _, e := range []cloudevents.Event{argocd, argocd, cdevent, newEvent(t, "com.example.other", nil)} {
		if err := ingester.Ingest(t.Context(), e); err != nil {
			t.Fatalf("Ingest(%s): %v", e.Type(), err)
		}
	}

	got := store.All()
	if len(got) != 2 || got[0].Service != "loan-portal" || !got[0].Baseline || got[1].Baseline || got[1].DeployedAt.Day() != 3 {
		t.Errorf("deployments = %+v", got)
	}
	if lookups != 2 {
		t.Errorf("lookups = %d, want 2", lookups)
	}

	// 切り替えの直後: 終了中の古い Pod のイメージ(v2)も入っている。新しい v3 だけを 1 回記録する
	rolling := newEvent(t, ingest.TypeApplicationDeployed, map[string]any{
		"application": "app", "environment": "dev",
		"images": []string{"localhost:5000/team/loan-portal:v3", "localhost:5000/team/loan-portal:v2"},
	})
	if err := ingester.Ingest(t.Context(), rolling); err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	if got := store.All(); len(got) != 3 || got[2].Image != "localhost:5000/team/loan-portal:v3" {
		t.Errorf("after a rolling update: deployments = %+v", got)
	}

	invalid := newEvent(t, "dev.cdevents.service.deployed.0.3.0", map[string]any{"subject": map[string]any{"id": "x"}})
	if err := ingester.Ingest(t.Context(), invalid); !errors.Is(err, ingest.ErrInvalidEvent) {
		t.Errorf("invalid event: error = %v, want ErrInvalidEvent", err)
	}
}
