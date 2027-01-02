package ingest_test

import (
	"context"
	"errors"
	"log/slog"
	"slices"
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

type recorder struct {
	events []cloudevents.Event
	err    error
}

func (r *recorder) Publish(_ context.Context, e cloudevents.Event) error {
	r.events = append(r.events, e)
	return r.err
}

// 新しく記録したものだけを CDEvents にして送る。送れなくても、記録は残り、エラーにしない。
func TestPublish(t *testing.T) {
	store, err := dora.OpenStore("")
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	runs, err := dora.OpenPipelineRunStore("")
	if err != nil {
		t.Fatalf("OpenPipelineRunStore: %v", err)
	}
	published := &recorder{err: errors.New("broker is down")}
	ingester := &ingest.Ingester{
		Store:       store,
		Runs:        runs,
		CommitTimes: commitTimesFunc(func(string) (*time.Time, error) { return nil, nil }),
		Publisher:   published,
		Logger:      slog.New(slog.DiscardHandler),
	}

	deployed := func(tag string) cloudevents.Event {
		return newEvent(t, ingest.TypeApplicationDeployed, map[string]any{"environment": "dev", "images": []string{"localhost:5000/team/app:" + tag}})
	}
	pipelineRun := func(eventType, name, reason string) cloudevents.Event {
		return newEvent(t, eventType, map[string]any{"pipelineRun": map[string]any{
			"metadata": map[string]any{"name": name, "namespace": "ci", "labels": map[string]string{"tekton.dev/pipeline": "ci"}},
			"status": map[string]any{
				"startTime": "2027-01-02T00:00:00Z", "completionTime": "2027-01-02T00:02:00Z",
				"conditions": []map[string]string{{"type": "Succeeded", "reason": reason}},
			},
		}})
	}
	for _, e := range []cloudevents.Event{
		deployed("v1"), // 初めて見たバージョン: 送らない
		deployed("v2"),
		deployed("v2"), // 同じ通知がもう一度届いた: 送らない
		newEvent(t, "dev.cdevents.service.deployed.0.3.0", map[string]any{ // CDEvents で受け取ったもの: 送り直さない
			"context": map[string]any{"timestamp": "2027-01-03T00:00:00Z"},
			"subject": map[string]any{"id": "app", "content": map[string]any{
				"environment": map[string]any{"id": "dev"}, "artifactId": "pkg:oci/app?repository_url=localhost:5000%2Fteam%2Fapp&tag=v3",
			}},
		}),
		pipelineRun(ingest.TypePipelineRunFailed, "run-1", "Failed"),
		pipelineRun(ingest.TypePipelineRunFailed, "run-1", "Failed"),
		pipelineRun(ingest.TypePipelineRunFailed, "run-2", "Cancelled"),
	} {
		if err := ingester.Ingest(t.Context(), e); err != nil {
			t.Fatalf("Ingest(%s): %v", e.Type(), err)
		}
	}

	var types []string
	for _, e := range published.events {
		types = append(types, e.Type())
	}
	want := []string{"dev.cdevents.service.deployed.0.3.0", "dev.cdevents.pipelinerun.finished.0.3.0", "dev.cdevents.pipelinerun.finished.0.3.0"}
	if !slices.Equal(types, want) {
		t.Errorf("published = %v, want %v", types, want)
	}
	if got := store.All(); len(got) != 3 || got[2].Image != "localhost:5000/team/app:v3" {
		t.Errorf("deployments = %+v", got)
	}
	if got := runs.All(); len(got) != 2 || got[0].Outcome != dora.OutcomeFailure || got[1].Outcome != dora.OutcomeCancel || got[0].Repository != "ci" {
		t.Errorf("pipeline runs = %+v", got)
	}
}
