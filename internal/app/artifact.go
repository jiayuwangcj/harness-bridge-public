package app

import (
	"context"
	"github.com/jiayuwangcj/harness-bridge-public/internal/artifact"
	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/drivers"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	"path/filepath"
)

func artifactGateway(ctx context.Context, c Config) (port.ArtifactGateway, func(), error) {
	if c.ArtifactGateway == nil {
		return nil, func() {}, nil
	}
	if err := state(c); err != nil {
		return nil, func() {}, err
	}
	key, err := ReadSecret(c.ArtifactGateway.SigningKeyFile)
	if err != nil {
		return nil, func() {}, err
	}
	db, err := drivers.SQLite(ctx, filepath.Join(c.StateDir, "artifact-gateway.sqlite"))
	if err != nil {
		return nil, func() {}, err
	}
	close := func() { db.Close() }
	store, err := artifact.Open(ctx, db, filepath.Join(c.StateDir, "published-artifacts"))
	if err != nil {
		close()
		return nil, func() {}, err
	}
	gateway, err := artifact.NewGateway(ctx, store, key, *c.ArtifactGateway)
	if err != nil {
		close()
		return nil, func() {}, err
	}
	return gateway, close, nil
}
