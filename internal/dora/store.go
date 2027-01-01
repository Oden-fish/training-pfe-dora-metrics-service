package dora

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"slices"
	"sync"
)

// Store は、デプロイの記録を保存する。1 行に 1 件の JSON(JSON Lines)をファイルに追記し、起動のときに読み直す。
// ファイルに書くのは 1 つのプロセスだけとする(Pod は 1 台)。
type Store struct {
	path string

	mu          sync.RWMutex
	deployments []Deployment
}

// OpenStore は、ファイルから記録を読む。path が空のときは、メモリにだけ保存する。
func OpenStore(path string) (*Store, error) {
	s := &Store{path: path}
	if path == "" {
		return s, nil
	}
	f, err := os.Open(path) //nolint:gosec // パスは、運用する人が環境変数 DORA_DATA_FILE で決めたもの(利用者の入力ではない)
	if errors.Is(err, fs.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return nil, fmt.Errorf("open deployments: %w", err)
	}
	defer func() { _ = f.Close() }()

	scanner := bufio.NewScanner(f)
	for line := 1; scanner.Scan(); line++ {
		var d Deployment
		if err := json.Unmarshal(scanner.Bytes(), &d); err != nil {
			return nil, fmt.Errorf("read %s line %d: %w", path, line, err)
		}
		s.deployments = append(s.deployments, d)
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("read deployments: %w", err)
	}
	return s, nil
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
	if err := s.append(d); err != nil {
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

func (s *Store) append(d Deployment) error {
	if s.path == "" {
		return nil
	}
	line, err := json.Marshal(d)
	if err != nil {
		return fmt.Errorf("encode deployment: %w", err)
	}
	f, err := os.OpenFile(s.path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("open deployments: %w", err)
	}
	if _, err := f.Write(append(line, '\n')); err != nil {
		_ = f.Close()
		return fmt.Errorf("write deployment: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("write deployment: %w", err)
	}
	return nil
}
