//go:build !linux

package authorization

import (
	"context"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func (s *Service) Serve(context.Context) error { return p.ErrUnsupported }
