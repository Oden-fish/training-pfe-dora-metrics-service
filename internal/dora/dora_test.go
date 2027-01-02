package dora_test

import (
	"path/filepath"
	"testing"
	"time"

	"training-pfe/dora-metrics-service/internal/dora"
)

var now = time.Date(2027, 1, 31, 12, 0, 0, 0, time.UTC)

func ago(d time.Duration) time.Time { return now.Add(-d) }

func committed(d time.Duration) *time.Time {
	t := ago(d)
	return &t
}

func TestSummarize(t *testing.T) {
	const hour = time.Hour
	deployments := []dora.Deployment{
		{Environment: "dev", Service: "a", DeployedAt: ago(100 * hour), CommittedAt: committed(900 * hour), Baseline: true},
		{Environment: "dev", Service: "a", DeployedAt: ago(10 * hour), CommittedAt: committed(12 * hour)},                  // 2 時間
		{Environment: "dev", Service: "a", DeployedAt: ago(8 * hour), CommittedAt: committed(12 * hour)},                   // 4 時間
		{Environment: "dev", Service: "b", DeployedAt: ago(6 * hour), CommittedAt: committed(15 * hour)},                   // 9 時間
		{Environment: "dev", Service: "b", DeployedAt: ago(5 * hour), CommittedAt: committed(500 * hour), Rollback: true},  // 頻度だけ
		{Environment: "dev", Service: "b", DeployedAt: ago(4 * hour)},                                                      // 時刻が不明
		{Environment: "dev", Service: "b", DeployedAt: ago(24 * 8 * hour), CommittedAt: committed(24 * 8 * hour)},          // 期間の外
		{Environment: "production", Service: "a", DeployedAt: ago(hour), CommittedAt: committed(9 * hour), Baseline: true}, // 0 回
	}
	got := dora.Summarize(deployments, now, 7)

	type row struct {
		environment, service string
		deployments, samples int
		median               time.Duration
	}
	want := []row{
		{"dev", "", 5, 3, 4 * hour},
		{"dev", "a", 2, 2, 3 * hour},
		{"dev", "b", 3, 1, 9 * hour},
		{"production", "", 0, 0, 0},
		{"production", "a", 0, 0, 0},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d summaries, want %d: %+v", len(got), len(want), got)
	}
	for i, w := range want {
		g := row{got[i].Environment, got[i].Service, got[i].Deployments, got[i].LeadTimeSamples, 0}
		if m := got[i].MedianLeadTimeSeconds; m != nil {
			g.median = time.Duration(*m * float64(time.Second))
		}
		if g != w {
			t.Errorf("summary %d = %+v, want %+v", i, g, w)
		}
	}
}

func TestStoreAddAndReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "deployments.jsonl")
	store, err := dora.OpenStore(path)
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	steps := []struct {
		image                     string
		committedAt               *time.Time
		added, baseline, rollback bool
	}{
		{"a:1", committed(3 * time.Hour), true, true, false},
		{"a:1", committed(3 * time.Hour), false, false, false}, // 同じイメージは記録しない
		{"a:2", committed(2 * time.Hour), true, false, false},
		{"a:1", committed(3 * time.Hour), true, false, true}, // 前のバージョンに戻した
	}
	for i, s := range steps {
		d, added, err := store.Add(dora.Deployment{Environment: "dev", Service: "a", Image: s.image, DeployedAt: now, CommittedAt: s.committedAt})
		if err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
		if added != s.added || d.Baseline != s.baseline || d.Rollback != s.rollback {
			t.Errorf("step %d: added = %v, deployment = %+v, want %+v", i, added, d, s)
		}
	}

	reopened, err := dora.OpenStore(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if got := len(reopened.All()); got != 3 {
		t.Errorf("reopened store has %d deployments, want 3", got)
	}
	if !reopened.Deployed("dev", "a", "a:1") || reopened.Deployed("production", "a", "a:1") {
		t.Error("Deployed does not return the last image of the environment")
	}
}

// 取り消した実行と期間の外の実行は数えない。所要時間は、成功した実行の中央値。
func TestSummarizePipelines(t *testing.T) {
	now := time.Date(2027, 1, 10, 0, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "pipelineruns.jsonl")
	store, err := dora.OpenPipelineRunStore(path)
	if err != nil {
		t.Fatalf("OpenPipelineRunStore: %v", err)
	}
	add := func(id, repository string, outcome dora.Outcome, finished time.Time, duration time.Duration) {
		t.Helper()
		r := dora.PipelineRun{ID: id, Repository: repository, Outcome: outcome, StartedAt: finished.Add(-duration), FinishedAt: finished}
		if added, err := store.Add(r); err != nil || !added {
			t.Fatalf("Add(%s) = %v, %v", id, added, err)
		}
		if added, err := store.Add(r); err != nil || added {
			t.Fatalf("second Add(%s) = %v, %v", id, added, err)
		}
	}
	add("1", "a", dora.OutcomeSuccess, now.Add(-time.Hour), 2*time.Minute)
	add("2", "a", dora.OutcomeSuccess, now.Add(-time.Hour), 4*time.Minute)
	add("3", "a", dora.OutcomeFailure, now.Add(-time.Hour), time.Hour)
	add("4", "a", dora.OutcomeCancel, now.Add(-time.Hour), time.Hour)
	add("5", "b", dora.OutcomeSuccess, now.AddDate(0, 0, -8), time.Minute)

	reopened, err := dora.OpenPipelineRunStore(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	got := dora.SummarizePipelines(reopened.All(), now, 7)
	if len(got) != 2 {
		t.Fatalf("summaries = %+v", got)
	}
	a, b := got[0], got[1]
	if a.Runs != 3 || a.Failures != 1 || *a.SuccessRate != 2.0/3 || *a.MedianDurationSeconds != 180 {
		t.Errorf("a = %+v", a)
	}
	if b.Repository != "b" || b.Runs != 0 || b.SuccessRate != nil || b.MedianDurationSeconds != nil {
		t.Errorf("b = %+v", b)
	}
}
