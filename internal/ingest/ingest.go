// Package ingest は、CloudEvents を受け取り、CDEvents の service.deployed に変換して、デプロイとして記録する。
package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"path"
	"slices"
	"strings"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"

	"training-pfe/dora-metrics-service/internal/dora"
)

const (
	// TypeApplicationDeployed は、Argo CD の Application の同期が終わり、正常に動いていることを表すイベント。
	// Argo CD の通知の機能(training-pfe-workshop の cluster/dora/)が送る。
	TypeApplicationDeployed = "com.example.argocd.application.deployed.v1"
	// typeServiceDeployedPrefix は、CDEvents の service.deployed(この後にバージョンが付く)。
	typeServiceDeployedPrefix = "dev.cdevents.service.deployed."
)

// ErrInvalidEvent は、読めないイベントを受け取ったことを表す。
var ErrInvalidEvent = errors.New("invalid event")

// ApplicationDeployed は、TypeApplicationDeployed のデータ。
type ApplicationDeployed struct {
	Application string `json:"application"`
	Environment string `json:"environment"`
	// Images は、Application で動いているすべてのイメージ
	Images []string `json:"images"`
}

// ServiceDeployed は、CDEvents の service.deployed のうち、このサービスで使う部分。
// https://github.com/cdevents/spec/blob/main/continuous-deployment.md
type ServiceDeployed struct {
	Context struct {
		Timestamp time.Time `json:"timestamp"`
	} `json:"context"`
	Subject struct {
		// ID はサービスの名前
		ID      string `json:"id"`
		Content struct {
			Environment struct {
				ID string `json:"id"`
			} `json:"environment"`
			// ArtifactID はイメージ
			ArtifactID string `json:"artifactId"`
		} `json:"content"`
	} `json:"subject"`
}

// CommitTimes は、イメージの元になったコミットの時刻を返す。分からないときは nil。
type CommitTimes interface {
	CommittedAt(ctx context.Context, image string) (*time.Time, error)
}

// Ingester は、イベントを受け取って記録する。
type Ingester struct {
	// ImagePrefix で始まるイメージだけを、自分たちのサービスとして扱う(DB などの既製のイメージを除くため)
	ImagePrefix string
	Store       *dora.Store
	CommitTimes CommitTimes
	Logger      *slog.Logger
}

// Ingest は、1 件のイベントを処理する。ほかの種類のイベントは無視する。
func (i *Ingester) Ingest(ctx context.Context, e cloudevents.Event) error {
	deployed, err := i.toServiceDeployed(e)
	if err != nil {
		return err
	}
	for _, d := range deployed {
		if err := i.record(ctx, d); err != nil {
			return err
		}
	}
	return nil
}

// toServiceDeployed は、受け取った CloudEvents を、サービスごとの CDEvents に変換する。
func (i *Ingester) toServiceDeployed(e cloudevents.Event) ([]ServiceDeployed, error) {
	switch {
	case strings.HasPrefix(e.Type(), typeServiceDeployedPrefix):
		var d ServiceDeployed
		if err := json.Unmarshal(e.Data(), &d); err != nil {
			return nil, fmt.Errorf("%w: decode data: %w", ErrInvalidEvent, err)
		}
		if d.Subject.ID == "" || d.Subject.Content.Environment.ID == "" || d.Subject.Content.ArtifactID == "" || d.Context.Timestamp.IsZero() {
			return nil, fmt.Errorf("%w: subject.id, environment.id, artifactId and timestamp are required", ErrInvalidEvent)
		}
		return []ServiceDeployed{d}, nil

	case e.Type() == TypeApplicationDeployed:
		var a ApplicationDeployed
		if err := json.Unmarshal(e.Data(), &a); err != nil {
			return nil, fmt.Errorf("%w: decode data: %w", ErrInvalidEvent, err)
		}
		if a.Environment == "" || e.Time().IsZero() {
			return nil, fmt.Errorf("%w: environment and time are required", ErrInvalidEvent)
		}
		var deployed []ServiceDeployed
		for _, image := range i.newImages(a) {
			var d ServiceDeployed
			d.Context.Timestamp = e.Time()
			d.Subject.ID = serviceName(image)
			d.Subject.Content.Environment.ID = a.Environment
			d.Subject.Content.ArtifactID = image
			deployed = append(deployed, d)
		}
		return deployed, nil

	default:
		return nil, nil
	}
}

// newImages は、自分たちのサービスのイメージのうち、まだ記録していないものを、サービスごとに 1 つだけ返す。
//
// 切り替えの直後は、終了中の古い Pod のイメージも Images に入っている。最後に記録したイメージを除くと、新しいほうが残る。
// それでも 2 つ以上残るときは、どれが新しいのかを決められないので、記録しない。
func (i *Ingester) newImages(a ApplicationDeployed) []string {
	candidates := map[string][]string{}
	for _, image := range a.Images {
		if service := serviceName(image); strings.HasPrefix(image, i.ImagePrefix) && !i.Store.Deployed(a.Environment, service, image) {
			candidates[service] = append(candidates[service], image)
		}
	}
	var images []string
	for _, service := range slices.Sorted(maps.Keys(candidates)) {
		if c := candidates[service]; len(c) == 1 {
			images = append(images, c[0])
		} else {
			i.Logger.Warn("cannot tell which image is new", "environment", a.Environment, "service", service, "images", c)
		}
	}
	return images
}

func (i *Ingester) record(ctx context.Context, s ServiceDeployed) error {
	d := dora.Deployment{
		Environment: s.Subject.Content.Environment.ID,
		Service:     s.Subject.ID,
		Image:       s.Subject.Content.ArtifactID,
		DeployedAt:  s.Context.Timestamp,
	}
	// 変わっていないサービスのために、レジストリに問い合わせない
	if i.Store.Deployed(d.Environment, d.Service, d.Image) {
		return nil
	}
	committedAt, err := i.CommitTimes.CommittedAt(ctx, d.Image)
	if err != nil {
		// コミットの時刻が分からなくても、デプロイの頻度は数えられる
		i.Logger.Warn("commit time is unknown", "image", d.Image, "error", err)
	}
	d.CommittedAt = committedAt

	d, added, err := i.Store.Add(d)
	if err != nil {
		return err
	}
	if added {
		i.Logger.Info("deployment recorded", "environment", d.Environment, "service", d.Service, "image", d.Image,
			"committedAt", d.CommittedAt, "baseline", d.Baseline, "rollback", d.Rollback)
	}
	return nil
}

// serviceName は、イメージの名前の最後の部分(タグと digest を除く)を返す。
func serviceName(image string) string {
	image, _, _ = strings.Cut(image, "@")
	base, _, _ := strings.Cut(path.Base(image), ":")
	return base
}
