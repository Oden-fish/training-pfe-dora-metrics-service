package server_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"training-pfe/dora-metrics-service/internal/dora"
	"training-pfe/dora-metrics-service/internal/ingest"
	"training-pfe/dora-metrics-service/internal/server"
)

// commitTimes は、タグの名前からコミットの時刻を返す模擬。
type commitTimes map[string]time.Time

func (c commitTimes) CommittedAt(_ context.Context, image string) (*time.Time, error) {
	_, tag, _ := strings.Cut(image, ":")
	if t, ok := c[tag]; ok {
		return &t, nil
	}
	return nil, nil
}

func newHandler(t *testing.T) http.Handler {
	t.Helper()
	store, err := dora.OpenStore(filepath.Join(t.TempDir(), "deployments.jsonl"))
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	runs, err := dora.OpenPipelineRunStore("")
	if err != nil {
		t.Fatalf("OpenPipelineRunStore: %v", err)
	}
	logger := slog.New(slog.DiscardHandler)
	return server.NewHandler("test-service", store, runs, &ingest.Ingester{
		ImagePrefix: "registry.example.com/team/loan-",
		Store:       store,
		Runs:        runs,
		CommitTimes: commitTimes{"v2": time.Now().Add(-90 * time.Minute)},
		Logger:      logger,
	}, logger)
}

// Argo CD の通知を 2 回受け取ると、2 回目のイメージだけがデプロイとして集計される。
func TestEventsBecomeMetrics(t *testing.T) {
	handler := newHandler(t)
	now := time.Now().UTC().Format(time.RFC3339)
	for _, tag := range []string{"v1", "v2", "v2"} {
		body := `{"specversion":"1.0","id":"` + tag + `","source":"/argocd","type":"com.example.argocd.application.deployed.v1",
			"time":"` + now + `","datacontenttype":"application/json",
			"data":{"application":"app","environment":"dev","images":["registry.example.com/team/loan-portal:` + tag + `","postgres:19"]}}`
		req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/cloudevents+json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("POST /events: status = %d, body = %s", rec.Code, rec.Body)
		}
	}

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/dora?days=7", nil))
	var summaries []dora.Summary
	if err := json.NewDecoder(rec.Body).Decode(&summaries); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(summaries) != 2 || summaries[1].Service != "loan-portal" || summaries[1].Deployments != 1 || summaries[1].MedianLeadTimeSeconds == nil {
		t.Fatalf("summaries = %+v", summaries)
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if want := `dora_deployments{environment="dev",service="loan-portal",window="7d"} 1`; !strings.Contains(rec.Body.String(), want) {
		t.Errorf("metrics do not contain %q:\n%s", want, rec.Body)
	}
}

// Tekton の PipelineRun のイベント(binary モード)が、CI の集計とメトリクスになる。
func TestPipelineRuns(t *testing.T) {
	handler := newHandler(t)
	finished := time.Now().UTC().Truncate(time.Second)
	body := `{"pipelineRun":{"metadata":{"name":"loan-x-1","namespace":"ci","labels":{"app.kubernetes.io/name":"loan-x","tekton.dev/pipeline":"ci"}},
		"status":{"startTime":"` + finished.Add(-3*time.Minute).Format(time.RFC3339) + `","completionTime":"` + finished.Format(time.RFC3339) + `"}}}`
	req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(body))
	for k, v := range map[string]string{"Content-Type": "application/json", "Ce-Specversion": "1.0", "Ce-Id": "1", "Ce-Source": "/tekton", "Ce-Type": ingest.TypePipelineRunSuccessful} {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("POST /events: status = %d, body = %s", rec.Code, rec.Body)
	}

	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/pipelines?days=7", nil))
	if want := `[{"repository":"loan-x","days":7,"runs":1,"failures":0,"successRate":1,"medianDurationSeconds":180}]`; strings.TrimSpace(rec.Body.String()) != want {
		t.Errorf("GET /pipelines = %s, want %s", rec.Body, want)
	}
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for _, want := range []string{
		`ci_pipeline_runs{outcome="success",repository="loan-x",window="7d"} 1`,
		`ci_pipeline_runs{outcome="failure",repository="loan-x",window="7d"} 0`,
		`ci_pipeline_duration_median_seconds{repository="loan-x",window="7d"} 180`,
	} {
		if !strings.Contains(rec.Body.String(), want) {
			t.Errorf("metrics do not contain %q:\n%s", want, rec.Body)
		}
	}
}

func TestBadRequests(t *testing.T) {
	handler := newHandler(t)
	tests := []struct{ name, method, path, contentType, body string }{
		{"not a CloudEvent", http.MethodPost, "/events", "application/json", `{}`},
		{"no environment", http.MethodPost, "/events", "application/cloudevents+json",
			`{"specversion":"1.0","id":"1","source":"/a","type":"com.example.argocd.application.deployed.v1","data":{"images":[]}}`},
		{"days is not a number", http.MethodGet, "/dora?days=x", "", ""},
		{"no completion time", http.MethodPost, "/events", "application/cloudevents+json",
			`{"specversion":"1.0","id":"1","source":"/a","type":"dev.tekton.event.pipelinerun.failed.v1","data":{"pipelineRun":{"metadata":{"name":"x"}}}}`},
		{"days of pipelines is zero", http.MethodGet, "/pipelines?days=0", "", ""},
		{"days is too large", http.MethodGet, "/dora?days=1000", "", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(tt.method, tt.path, strings.NewReader(tt.body))
			req.Header.Set("Content-Type", tt.contentType)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Errorf("status = %d, want %d", rec.Code, http.StatusBadRequest)
			}
		})
	}
}

func TestHello(t *testing.T) {
	srv := httptest.NewServer(newHandler(t))
	t.Cleanup(srv.Close)

	res, err := http.Get(srv.URL + "/hello")
	if err != nil {
		t.Fatalf("GET /hello: %v", err)
	}
	t.Cleanup(func() { _ = res.Body.Close() })

	if res.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", res.StatusCode, http.StatusOK)
	}
	if got := res.Header.Get("Content-Type"); got != "application/json" {
		t.Errorf("Content-Type = %q, want %q", got, "application/json")
	}

	var body server.HelloResponse
	if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	want := server.HelloResponse{Service: "test-service", Message: "Hello, World"}
	if body != want {
		t.Errorf("body = %+v, want %+v", body, want)
	}
}

func TestRoutes(t *testing.T) {
	handler := newHandler(t)

	tests := []struct {
		name   string
		method string
		path   string
		want   int
	}{
		{"health", http.MethodGet, "/healthz", http.StatusOK},
		{"unknown path", http.MethodGet, "/unknown", http.StatusNotFound},
		{"wrong method", http.MethodPost, "/hello", http.StatusMethodNotAllowed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(tt.method, tt.path, nil))
			if rec.Code != tt.want {
				t.Errorf("%s %s: status = %d, want %d", tt.method, tt.path, rec.Code, tt.want)
			}
		})
	}
}
