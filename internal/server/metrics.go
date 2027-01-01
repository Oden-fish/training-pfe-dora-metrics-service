package server

import (
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"training-pfe/dora-metrics-service/internal/dora"
)

// windows は、Prometheus に出す集計の期間(日数)。
var windows = []int{1, 7, 30}

// collector は、Prometheus が読みに来るたびに、記録から DORA メトリクスを集計する。
type collector struct {
	store *dora.Store
	now   func() time.Time

	deployments *prometheus.Desc
	leadTime    *prometheus.Desc
}

func newCollector(store *dora.Store, now func() time.Time) *collector {
	labels := []string{"environment", "service", "window"}
	return &collector{
		store: store,
		now:   now,
		deployments: prometheus.NewDesc("dora_deployments",
			"Number of deployments in the window.", labels, nil),
		leadTime: prometheus.NewDesc("dora_lead_time_median_seconds",
			"Median time from commit to deployment in the window.", labels, nil),
	}
}

// Describe は prometheus.Collector の実装。
func (c *collector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.deployments
	ch <- c.leadTime
}

// Collect は prometheus.Collector の実装。環境全体の値は、service を all にする。
func (c *collector) Collect(ch chan<- prometheus.Metric) {
	deployments := c.store.All()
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
	}
}
