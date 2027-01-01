package image_test

import (
	"io"
	"log"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"

	"training-pfe/dora-metrics-service/internal/image"
)

// メモリ上のレジストリに push したイメージから、ラベルを読む。
func TestCommittedAt(t *testing.T) {
	srv := httptest.NewServer(registry.New(registry.Logger(log.New(io.Discard, "", 0))))
	t.Cleanup(srv.Close)
	repo := strings.TrimPrefix(srv.URL, "http://") + "/team/loan-portal-service"

	push := func(tag string, labels map[string]string) string {
		t.Helper()
		img, err := mutate.Config(empty.Image, v1.Config{Labels: labels})
		if err != nil {
			t.Fatalf("create image: %v", err)
		}
		ref, err := name.ParseReference(repo + ":" + tag)
		if err != nil {
			t.Fatalf("parse reference: %v", err)
		}
		if err := remote.Write(ref, img, remote.WithContext(t.Context())); err != nil {
			t.Fatalf("push: %v", err)
		}
		return ref.String()
	}

	reg := image.Registry{}
	got, err := reg.CommittedAt(t.Context(), push("ok", map[string]string{image.CommittedAtLabel: "2027-01-01T09:00:00+09:00"}))
	if err != nil || got == nil || got.UTC().Hour() != 0 {
		t.Errorf("with label: got %v, %v", got, err)
	}
	if got, err := reg.CommittedAt(t.Context(), push("none", nil)); err != nil || got != nil {
		t.Errorf("without label: got %v, %v, want nil, nil", got, err)
	}
	if _, err := reg.CommittedAt(t.Context(), push("bad", map[string]string{image.CommittedAtLabel: "yesterday"})); err == nil {
		t.Error("bad label: want an error")
	}
	if _, err := reg.CommittedAt(t.Context(), repo+":missing"); err == nil {
		t.Error("missing image: want an error")
	}
}
