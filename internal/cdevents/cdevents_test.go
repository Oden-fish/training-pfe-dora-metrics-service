package cdevents_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"

	"training-pfe/dora-metrics-service/internal/cdevents"
	"training-pfe/dora-metrics-service/internal/dora"
)

// 送り先(Broker)が一時的に受け取れなくても、やり直して届ける。
func TestPublishServiceDeployed(t *testing.T) {
	attempts := 0
	received := make(chan *cloudevents.Event, 1)
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts++
		if attempts == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		e, err := cloudevents.NewEventFromHTTPRequest(r)
		if err != nil {
			t.Errorf("read event: %v", err)
		}
		received <- e
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(sink.Close)

	publisher, err := cdevents.NewPublisher(sink.URL)
	if err != nil {
		t.Fatalf("NewPublisher: %v", err)
	}
	deployedAt := time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)
	e, err := cdevents.ServiceDeployed("argocd-1", dora.Deployment{
		Environment: "dev", Service: "app", Image: "localhost:5000/team/app:v1", DeployedAt: deployedAt,
	})
	if err != nil {
		t.Fatalf("ServiceDeployed: %v", err)
	}
	if err := publisher.Publish(t.Context(), *e); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	got := <-received
	var data struct {
		Subject struct {
			ID      string `json:"id"`
			Content struct {
				Environment struct {
					ID string `json:"id"`
				} `json:"environment"`
				ArtifactID string `json:"artifactId"`
			} `json:"content"`
		} `json:"subject"`
	}
	if err := json.Unmarshal(got.Data(), &data); err != nil {
		t.Fatalf("decode data: %v", err)
	}
	if got.Type() != "dev.cdevents.service.deployed.0.3.0" || got.ID() != "argocd-1/app" || !got.Time().Equal(deployedAt) {
		t.Errorf("event = %s", got)
	}
	if data.Subject.ID != "app" || data.Subject.Content.Environment.ID != "dev" ||
		cdevents.PURLToImage(data.Subject.Content.ArtifactID) != "localhost:5000/team/app:v1" {
		t.Errorf("data = %+v", data)
	}
}

func TestPipelineRunFinished(t *testing.T) {
	e, err := cdevents.PipelineRunFinished("tekton-1", dora.PipelineRun{
		ID: "ci/app-1", Pipeline: "ci", Repository: "app", Outcome: dora.OutcomeFailure,
		StartedAt: time.Unix(0, 0), FinishedAt: time.Unix(60, 0),
	})
	if err != nil {
		t.Fatalf("PipelineRunFinished: %v", err)
	}
	if e.Type() != "dev.cdevents.pipelinerun.finished.0.3.0" || e.Subject() != "ci/app-1" {
		t.Errorf("event = %s", e)
	}
}

func TestPURL(t *testing.T) {
	for _, image := range []string{
		"docker.io/team/app:v1",
		"localhost:5000/app",
		"localhost:5000/team/app:v1@sha256:0123456789abcdef",
	} {
		purl := cdevents.ImageToPURL(image)
		if got := cdevents.PURLToImage(purl); got != image {
			t.Errorf("PURLToImage(%s) = %s, want %s", purl, got, image)
		}
	}
	for _, other := range []string{"registry.example.com/team/app:v1", "pkg:npm/app@1.0.0"} {
		if got := cdevents.PURLToImage(other); got != other {
			t.Errorf("PURLToImage(%s) = %s, want unchanged", other, got)
		}
	}
}
