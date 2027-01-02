package server

import (
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"training-pfe/dora-metrics-service/internal/dora"
)

// windows は、Prometheus に出す集計の期間(日数)。
var windows = []int{1, 7, 30}

// collector は、Prometheus が読みに来るたびに、記録から DORA メトリクスと CI の結果を集計する。
type collector struct {
	store *dora.Store
	runs  *dora.PipelineRunStore
	now   func() time.Time

	deployments      *prometheus.Desc
	leadTime         *prometheus.Desc
	pipelineRuns     *prometheus.Desc
	pipelineDuration *prometheus.Desc
}

func newCollector(store *dora.Store, runs *dora.PipelineRunStore, now func() time.Time) *collector {
	labels := []string{"environment", "service", "window"}
	return &collector{
		store: store,
		runs:  runs,
		now:   now,
		deployments: prometheus.NewDesc("dora_deployments",
			"Number of deployments in the window.", labels, nil),
		leadTime: prometheus.NewDesc("dora_lead_time_median_seconds",
			"Median time from commit to deployment in the window.", labels, nil),
		pipelineRuns: prometheus.NewDesc("ci_pipeline_runs",
			"Number of finished CI pipeline runs in the window.", []string{"repository", "outcome", "window"}, nil),
		pipelineDuration: prometheus.NewDesc("ci_pipeline_duration_median_seconds",
			"Median duration of successful CI pipeline runs in the window.", []string{"repository", "window"}, nil),
	}
}

// Describe は prometheus.Collector の実装。
func (c *collector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.deployments
	ch <- c.leadTime
	ch <- c.pipelineRuns
	ch <- c.pipelineDuration
}

// Collect は prometheus.Collector の実装。環境全体の値は、service を all にする。
func (c *collector) Collect(ch chan<- prometheus.Metric) {
	deployments := c.store.All()
	runs := c.runs.All()
	now := c.now()
	for _, days := range windows {
		window := fmt.Sprintf("%dd", days)
		for _, s := range dora.Summarize(deployments, now, days) {
			service := s.Service
			if service == "" {
				service = "all"
			}
			ch <- prometheus.MustNewConstMetric(c.deployments, prometheus.GaugeValue, float64(s.Deployments), s.Environment, service, window)
			if s.MedianLeadTimeSeconds != nil {
				ch <- prometheus.MustNewConstMetric(c.leadTime, prometheus.GaugeValue, *s.MedianLeadTimeSeconds, s.Environment, service, window)
			}
		}
		for _, s := range dora.SummarizePipelines(runs, now, days) {
			for outcome, n := range map[dora.Outcome]int{dora.OutcomeSuccess: s.Runs - s.Failures, dora.OutcomeFailure: s.Failures} {
				ch <- prometheus.MustNewConstMetric(c.pipelineRuns, prometheus.GaugeValue, float64(n), s.Repository, string(outcome), window)
			}
			if s.MedianDurationSeconds != nil {
				ch <- prometheus.MustNewConstMetric(c.pipelineDuration, prometheus.GaugeValue, *s.MedianDurationSeconds, s.Repository, window)
			}
		}
	}
}
