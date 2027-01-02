package dora

import (
	"slices"
	"sync"
)

// Store は、デプロイの記録を保存する。
type Store struct {
	path string

	mu          sync.RWMutex
	deployments []Deployment
}

// OpenStore は、ファイルから記録を読む。path が空のときは、メモリにだけ保存する。
func OpenStore(path string) (*Store, error) {
	deployments, err := readLines[Deployment](path)
	if err != nil {
		return nil, err
	}
	return &Store{path: path, deployments: deployments}, nil
}

// All は、すべての記録を、受け取った順に返す。
func (s *Store) All() []Deployment {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Clone(s.deployments)
}

// Deployed は、今動いているはずのイメージ(最後に記録したもの)かどうかを返す。
func (s *Store) Deployed(environment, service, image string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	last := s.last(environment, service)
	return last != nil && last.Image == image
}

// Add は、デプロイを記録する。最後に記録したイメージと同じときは、記録せずに false を返す
// (設定だけを変えた同期や、同じ通知が 2 回届いたとき)。
func (s *Store) Add(d Deployment) (Deployment, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	last := s.last(d.Environment, d.Service)
	if last != nil && last.Image == d.Image {
		return Deployment{}, false, nil
	}
	d.Baseline = last == nil
	d.Rollback = last != nil && last.CommittedAt != nil && d.CommittedAt != nil && d.CommittedAt.Before(*last.CommittedAt)
	if err := appendLine(s.path, d); err != nil {
		return Deployment{}, false, err
	}
	s.deployments = append(s.deployments, d)
	return d, true, nil
}

func (s *Store) last(environment, service string) *Deployment {
	for i := len(s.deployments) - 1; i >= 0; i-- {
		if d := &s.deployments[i]; d.Environment == environment && d.Service == service {
			return d
		}
	}
	return nil
}
