// Package cdevents は、記録したデプロイと CI の実行を CDEvents(https://cdevents.dev/)にして、Broker などに送る。
//
// Argo CD や Tekton のイベントは、製品ごとに形が違う。CDEvents にそろえておくと、受け取る側は製品の違いを知らなくてよい。
package cdevents

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/cdevents/sdk-go/pkg/api"
	cdeventsv05 "github.com/cdevents/sdk-go/pkg/api/v05"
	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/package-url/packageurl-go"

	"training-pfe/dora-metrics-service/internal/dora"
)

// source は、このサービスが送るイベントの送り元(CloudEvents の source)。
const source = "/dora-metrics-service"

// ServiceDeployed は、デプロイの記録を CDEvents の service.deployed にする。
// id は、元になったイベントの ID。1 つの元のイベントから複数のサービスの分ができるので、サービスの名前を足して区別する。
func ServiceDeployed(id string, d dora.Deployment) (*cloudevents.Event, error) {
	e, err := cdeventsv05.NewServiceDeployedEvent()
	if err != nil {
		return nil, fmt.Errorf("new service.deployed: %w", err)
	}
	e.SetId(id + "/" + d.Service)
	e.SetSource(source)
	e.SetTimestamp(d.DeployedAt)
	e.SetSubjectId(d.Service)
	e.SetSubjectEnvironment(&api.Reference{Id: d.Environment})
	e.SetSubjectArtifactId(ImageToPURL(d.Image))
	return asCloudEvent(e)
}

// PipelineRunFinished は、CI の実行の記録を CDEvents の pipelinerun.finished にする。id は、元になったイベントの ID。
func PipelineRunFinished(id string, r dora.PipelineRun) (*cloudevents.Event, error) {
	e, err := cdeventsv05.NewPipelineRunFinishedEvent()
	if err != nil {
		return nil, fmt.Errorf("new pipelinerun.finished: %w", err)
	}
	e.SetId(id)
	e.SetSource(source)
	e.SetTimestamp(r.FinishedAt)
	e.SetSubjectId(r.ID)
	e.SetSubjectPipelineName(r.Pipeline)
	e.SetSubjectOutcome(string(r.Outcome))
	// CDEvents に決まった項目が無いもの
	if err := e.SetCustomData(cloudevents.ApplicationJSON, map[string]string{
		"repository": r.Repository,
		"startedAt":  r.StartedAt.Format(time.RFC3339),
	}); err != nil {
		return nil, fmt.Errorf("set custom data: %w", err)
	}
	return asCloudEvent(e)
}

// asCloudEvent は、CDEvents の仕様(JSON Schema)に合っているかを確かめてから、CloudEvents にする。
func asCloudEvent(e api.CDEventReader) (*cloudevents.Event, error) {
	ce, err := api.AsCloudEvent(e)
	if err != nil {
		return nil, fmt.Errorf("encode as CloudEvent: %w", err)
	}
	ce.SetTime(e.GetTimestamp())
	return ce, nil
}

// ImageToPURL は、イメージの名前を Package URL にする(CDEvents の artifactId の形式)。
// 例: docker.io/team/app:v1 → pkg:oci/app?repository_url=docker.io%2Fteam%2Fapp&tag=v1
func ImageToPURL(image string) string {
	repository, digest, _ := strings.Cut(image, "@")
	tag := ""
	if i := strings.LastIndex(repository, ":"); i > strings.LastIndex(repository, "/") {
		repository, tag = repository[:i], repository[i+1:]
	}
	qualifiers := map[string]string{"repository_url": repository}
	if tag != "" {
		qualifiers["tag"] = tag
	}
	name := repository[strings.LastIndex(repository, "/")+1:]
	return packageurl.NewPackageURL(packageurl.TypeOCI, "", name, digest, packageurl.QualifiersFromMap(qualifiers), "").ToString()
}

// PURLToImage は、ImageToPURL の逆。イメージの Package URL でないときは、そのまま返す。
func PURLToImage(artifactID string) string {
	p, err := packageurl.FromString(artifactID)
	if err != nil || p.Type != packageurl.TypeOCI {
		return artifactID
	}
	qualifiers := p.Qualifiers.Map()
	image := qualifiers["repository_url"]
	if image == "" {
		return artifactID
	}
	if tag := qualifiers["tag"]; tag != "" {
		image += ":" + tag
	}
	if p.Version != "" {
		image += "@" + p.Version
	}
	return image
}

// Publisher は、イベントを HTTP で送る。
type Publisher struct {
	client cloudevents.Client
	sink   string
}

// NewPublisher は、sink(Broker などの URL)に送る Publisher を作る。
func NewPublisher(sink string) (*Publisher, error) {
	client, err := cloudevents.NewClientHTTP()
	if err != nil {
		return nil, fmt.Errorf("new CloudEvents client: %w", err)
	}
	return &Publisher{client: client, sink: sink}, nil
}

// Publish は、1 件のイベントを送る。送れないときは、間隔を空けて 3 回までやり直す。
func (p *Publisher) Publish(ctx context.Context, e cloudevents.Event) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ctx = cloudevents.ContextWithTarget(ctx, p.sink)
	ctx = cloudevents.ContextWithRetriesExponentialBackoff(ctx, 200*time.Millisecond, 3)
	if result := p.client.Send(ctx, e); !cloudevents.IsACK(result) {
		return fmt.Errorf("send %s: %w", e.Type(), result)
	}
	return nil
}
