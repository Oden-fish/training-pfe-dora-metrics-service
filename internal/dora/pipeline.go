package dora

import (
	"slices"
	"strings"
	"sync"
	"time"
)

// Outcome は、CI の実行の結果。値は CDEvents の pipelinerun.finished の outcome と同じ。
type Outcome string

// CI の実行の結果。
const (
	OutcomeSuccess Outcome = "success"
	OutcomeFailure Outcome = "failure"
	OutcomeCancel  Outcome = "cancel"
)

// PipelineRun は、終わった CI の実行の記録。
type PipelineRun struct {
	// ID は、実行を区別する値(<名前空間>/<PipelineRun の名前>)
	ID       string `json:"id"`
	Pipeline string `json:"pipeline"`
	// Repository は、CI の対象のリポジトリ
	Repository string    `json:"repository"`
	Outcome    Outcome   `json:"outcome"`
	StartedAt  time.Time `json:"startedAt"`
	FinishedAt time.Time `json:"finishedAt"`
}

// PipelineRunStore は、CI の実行の記録を保存する。
type PipelineRunStore struct {
	path string

	mu   sync.RWMutex
	runs []PipelineRun
}

// OpenPipelineRunStore は、ファイルから記録を読む。path が空のときは、メモリにだけ保存する。
func OpenPipelineRunStore(path string) (*PipelineRunStore, error) {
	runs, err := readLines[PipelineRun](path)
	if err != nil {
		return nil, err
	}
	return &PipelineRunStore{path: path, runs: runs}, nil
}

// All は、すべての記録を、受け取った順に返す。
func (s *PipelineRunStore) All() []PipelineRun {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Clone(s.runs)
}

// Add は、CI の実行を記録する。同じ実行が記録済みのときは、記録せずに false を返す
// (Tekton も Broker も、同じイベントを 2 回以上届けることがある)。
func (s *PipelineRunStore) Add(r PipelineRun) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if slices.ContainsFunc(s.runs, func(known PipelineRun) bool { return known.ID == r.ID }) {
		return false, nil
	}
	if err := appendLine(s.path, r); err != nil {
		return false, err
	}
	s.runs = append(s.runs, r)
	return true, nil
}

// PipelineSummary は、あるリポジトリの、ある期間の CI の集計。取り消した実行は数えない。
type PipelineSummary struct {
	Repository string `json:"repository"`
	Days       int    `json:"days"`
	Runs       int    `json:"runs"`
	Failures   int    `json:"failures"`
	// SuccessRate は、成功した割合(0〜1)。実行が無いときは nil
	SuccessRate *float64 `json:"successRate"`
	// MedianDurationSeconds は、成功した実行の所要時間の中央値。成功した実行が無いときは nil
	MedianDurationSeconds *float64 `json:"medianDurationSeconds"`
}

// SummarizePipelines は、now までの days 日間に終わった CI の実行を、リポジトリごとに集計する。
// 期間の中に実行が無いリポジトリも、0 回として返す。
func SummarizePipelines(runs []PipelineRun, now time.Time, days int) []PipelineSummary {
	since := now.AddDate(0, 0, -days)
	byRepository := map[string]*PipelineSummary{}
	durations := map[string][]time.Duration{}
	for _, r := range runs {
		s, ok := byRepository[r.Repository]
		if !ok {
			s = &PipelineSummary{Repository: r.Repository, Days: days}
			byRepository[r.Repository] = s
		}
		if r.Outcome == OutcomeCancel || r.FinishedAt.Before(since) || r.FinishedAt.After(now) {
			continue
		}
		s.Runs++
		if r.Outcome == OutcomeSuccess {
			durations[r.Repository] = append(durations[r.Repository], r.FinishedAt.Sub(r.StartedAt))
		} else {
			s.Failures++
		}
	}

	summaries := make([]PipelineSummary, 0, len(byRepository))
	for repository, s := range byRepository {
		if s.Runs > 0 {
			rate := float64(s.Runs-s.Failures) / float64(s.Runs)
			s.SuccessRate = &rate
		}
		if d := durations[repository]; len(d) > 0 {
			m := median(d).Seconds()
			s.MedianDurationSeconds = &m
		}
		summaries = append(summaries, *s)
	}
	slices.SortFunc(summaries, func(a, b PipelineSummary) int { return strings.Compare(a.Repository, b.Repository) })
	return summaries
}
