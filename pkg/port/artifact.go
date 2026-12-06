package port

import (
	"context"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"io"
	"net/http"
)

type ArtifactPublisher interface {
	PublishArtifact(context.Context, p.ArtifactPublication) (p.ArtifactPublicationStatus, error)
}

// ArtifactGateway receives only already authorized publications. Implementations
// do not infer ownership from a URL, path, native session or selected agent.
type ArtifactGateway interface {
	Publish(context.Context, p.ArtifactPublication, p.Task) (p.ArtifactPublicationStatus, error)
	PublicHandler() http.Handler
	PublicPath() string
}

type ArtifactTransport interface {
	Upload(context.Context, p.Artifact, io.Reader, string) (string, error)
	Send(context.Context, p.Task, p.Artifact, string, string, string) (string, error)
}

type ArtifactRejected struct{ Code string }

func (e *ArtifactRejected) Error() string { return e.Code }
