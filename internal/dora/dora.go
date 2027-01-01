// Package dora は、デプロイの記録と、DORA メトリクス(デプロイの頻度、変更のリードタイム)の集計をまとめる。
package dora

import (
	"slices"
	"strings"
	"time"
)

// Deployment は、あるサービスの新しいバージョンが、ある環境に出たことの記録。
type Deployment struct {
	Environment string    `json:"environment"`
	Service     string    `json:"service"`
	Image       string    `json:"image"`
	DeployedAt  time.Time `json:"deployedAt"`
	// CommittedAt は、このバージョンのコミットの時刻。分からないときは nil
	CommittedAt *time.Time `json:"committedAt,omitempty"`
	// Baseline は、このサービスが初めて見たバージョン。いつ出たのかが分からないので、集計に入れない
	Baseline bool `json:"baseline,omitempty"`
	// Rollback は、前より古いコミットに戻したデプロイ。頻度には入れるが、リードタイムには入れない
	Rollback bool `json:"rollback,omitempty"`
}

// LeadTime は、コミットからデプロイまでの時間(変更のリードタイム)を返す。リードタイムに数えないときは false。
func (d Deployment) LeadTime() (time.Duration, bool) {
	if d.Baseline || d.Rollback || d.CommittedAt == nil || d.DeployedAt.Before(*d.CommittedAt) {
		return 0, false
	}
	return d.DeployedAt.Sub(*d.CommittedAt), true
}

// Summary は、ある環境の、ある期間の DORA メトリクス。
type Summary struct {
	Environment string `json:"environment"`
	// Service が空のときは、その環境のすべてのサービス
	Service     string `json:"service,omitempty"`
	Days        int    `json:"days"`
	Deployments int    `json:"deployments"`
	// DeploymentsPerDay は、1 日あたりのデプロイの回数(デプロイの頻度)
	DeploymentsPerDay float64 `json:"deploymentsPerDay"`
	// LeadTimeSamples は、リードタイムを計算できたデプロイの数
	LeadTimeSamples int `json:"leadTimeSamples"`
	// MedianLeadTimeSeconds は、変更のリードタイムの中央値。計算できるデプロイが無いときは nil
	MedianLeadTimeSeconds *float64 `json:"medianLeadTimeSeconds"`
}

// Summarize は、now までの days 日間のデプロイを、環境ごと、さらにサービスごとに集計する。
// 期間の中にデプロイが無い環境とサービスも、0 回として返す。
func Summarize(deployments []Deployment, now time.Time, days int) []Summary {
	type key struct{ environment, service string }
	since := now.AddDate(0, 0, -days)
	counts := map[key]int{}
	leadTimes := map[key][]time.Duration{}
	for _, d := range deployments {
		for _, k := range []key{{d.Environment, ""}, {d.Environment, d.Service}} {
			counts[k] += 0
			if d.Baseline || d.DeployedAt.Before(since) || d.DeployedAt.After(now) {
				continue
			}
			counts[k]++
			if leadTime, ok := d.LeadTime(); ok {
				leadTimes[k] = append(leadTimes[k], leadTime)
			}
		}
	}

	summaries := make([]Summary, 0, len(counts))
	for k, count := range counts {
		s := Summary{
			Environment:       k.environment,
			Service:           k.service,
			Days:              days,
			Deployments:       count,
			DeploymentsPerDay: float64(count) / float64(days),
			LeadTimeSamples:   len(leadTimes[k]),
		}
		if len(leadTimes[k]) > 0 {
			m := median(leadTimes[k]).Seconds()
			s.MedianLeadTimeSeconds = &m
		}
		summaries = append(summaries, s)
	}
	slices.SortFunc(summaries, func(a, b Summary) int {
		if a.Environment != b.Environment {
			return strings.Compare(a.Environment, b.Environment)
		}
		return strings.Compare(a.Service, b.Service)
	})
	return summaries
}

// median は中央値を返す。極端に長い 1 件に引きずられないように、平均ではなく中央値を使う。
func median(values []time.Duration) time.Duration {
	sorted := slices.Sorted(slices.Values(values))
	mid := len(sorted) / 2
	if len(sorted)%2 == 1 {
		return sorted[mid]
	}
	return (sorted[mid-1] + sorted[mid]) / 2
}
