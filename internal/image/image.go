// Package image は、コンテナイメージの情報をレジストリから読む。
package image

import (
	"context"
	"fmt"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/v1/remote"
)

// CommittedAtLabel は、イメージの元になったコミットの時刻(RFC 3339)を入れるラベル。各サービスの make image が付ける。
const CommittedAtLabel = "platform.example.com/committed-at"

// Registry は、レジストリからイメージの情報を読む。
type Registry struct {
	// Insecure が true のときは、HTTP のレジストリも使う(クラスターの中の検証用のレジストリなど)
	Insecure bool
}

// CommittedAt は、イメージのラベルから、コミットの時刻を読む。ラベルが無いときは nil を返す。
func (r Registry) CommittedAt(ctx context.Context, image string) (*time.Time, error) {
	var options []name.Option
	if r.Insecure {
		options = append(options, name.Insecure)
	}
	ref, err := name.ParseReference(image, options...)
	if err != nil {
		return nil, fmt.Errorf("parse image: %w", err)
	}
	// 認証の情報は ~/.docker/config.json(DOCKER_CONFIG)から読む。無ければ、認証なしで読む
	img, err := remote.Image(ref, remote.WithContext(ctx), remote.WithAuthFromKeychain(authn.DefaultKeychain))
	if err != nil {
		return nil, fmt.Errorf("get image: %w", err)
	}
	config, err := img.ConfigFile()
	if err != nil {
		return nil, fmt.Errorf("get image config: %w", err)
	}
	value, ok := config.Config.Labels[CommittedAtLabel]
	if !ok {
		return nil, nil
	}
	t, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return nil, fmt.Errorf("parse label %s: %w", CommittedAtLabel, err)
	}
	return &t, nil
}
