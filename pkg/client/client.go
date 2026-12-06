// Package client implements the same TaskClient port for remote frontends and
// delegated node callers. Credentials belong to this transport, not to providers.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/transport/tlsclient"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type Client struct {
	base  string
	token string
	http  *http.Client
}

func New(base, token string, caFiles ...string) (*Client, error) {
	u, err := url.Parse(base)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Scheme != "http" && u.Scheme != "https" {
		return nil, p.ErrInvalid
	}
	ca := ""
	if len(caFiles) > 0 {
		ca = caFiles[0]
	}
	httpClient, e := tlsclient.New(ca, 25*time.Second)
	if e != nil {
		return nil, e
	}
	return &Client{base: strings.TrimRight(base, "/"), token: token, http: httpClient}, nil
}

var remoteErrors = map[int]error{429: p.ErrQueueFull, 400: p.ErrInvalid, 403: p.ErrForbidden, 404: p.ErrNotFound, 409: p.ErrConflict, 422: p.ErrUnsupported, 503: p.ErrUnavailable}

func (c *Client) call(ctx context.Context, method, path string, input, output any) error {
	return c.callBounded(ctx, method, path, input, output, p.MaxPayload*4)
}

func (c *Client) callBounded(ctx context.Context, method, path string, input, output any, maxBytes int64) error {
	var body io.Reader
	if input != nil {
		b, err := json.Marshal(input)
		if err != nil {
			return p.ErrInvalid
		}
		body = bytes.NewReader(b)
	}
	r, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return p.ErrInvalid
	}
	r.Header.Set("Authorization", "Bearer "+c.token)
	r.Header.Set("Content-Type", "application/json")
	response, err := c.http.Do(r)
	if err != nil {
		return p.ErrUnavailable
	}
	defer response.Body.Close()
	if response.StatusCode >= 300 {
		if mapped, ok := remoteErrors[response.StatusCode]; ok {
			return mapped
		}
		return fmt.Errorf("remote request failed: status %d", response.StatusCode)
	}
	if output == nil {
		return nil
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, maxBytes)).Decode(output); err != nil {
		return p.ErrUnavailable
	}
	return nil
}
func (c *Client) Submit(ctx context.Context, r p.Request) (p.Task, error) {
	var t p.Task
	err := c.call(ctx, "POST", "/v1/tasks", r, &t)
	return t, err
}
func (c *Client) Manage(ctx context.Context, op p.AgentOperation, _ string) (p.AgentResponse, error) {
	var out p.AgentResponse
	e := c.call(ctx, "POST", "/v1/agent", op, &out)
	return out, e
}
func (c *Client) Get(ctx context.Context, id string) (p.Task, error) {
	var t p.Task
	err := c.call(ctx, "GET", "/v1/tasks/"+url.PathEscape(id), nil, &t)
	return t, err
}
func (c *Client) Control(ctx context.Context, id string, control p.Control) (p.ControlReceipt, error) {
	var receipt p.ControlReceipt
	err := c.call(ctx, "POST", "/v1/tasks/"+url.PathEscape(id)+"/controls", control, &receipt)
	return receipt, err
}
func (c *Client) Deliveries(ctx context.Context) ([]p.Delivery, error) {
	var result []p.Delivery
	err := c.call(ctx, "GET", "/v1/deliveries", nil, &result)
	return result, err
}
func (c *Client) AckDelivery(ctx context.Context, id string) error {
	return c.call(ctx, "POST", "/v1/deliveries/"+url.PathEscape(id)+"/ack", struct{}{}, nil)
}
func (c *Client) Events(ctx context.Context, id string, after int64) ([]p.Event, error) {
	var result []p.Event
	// The repository returns at most 1000 individually bounded events. Long
	// tasks can exceed the ordinary single-response bound before a frontend
	// reconnects, so size this read to the existing event-page contract.
	err := c.callBounded(ctx, "GET", fmt.Sprintf("/v1/tasks/%s/events?after=%d", url.PathEscape(id), after), nil, &result, 1000*(p.MaxPayload+1)+2)
	if err == nil && len(result) > 1000 {
		err = p.ErrUnavailable
	}
	return result, err
}

var _ port.TaskClient = (*Client)(nil)
var _ port.DeliveryQueue = (*Client)(nil)
var _ port.TaskEventReader = (*Client)(nil)

func (c *Client) InspectCluster(ctx context.Context, op p.ClusterOperation) (p.ClusterSnapshot, error) {
	var out p.ClusterSnapshot
	err := c.call(ctx, "POST", "/v1/cluster/status", op, &out)
	if err == nil && (out.Version != p.ClusterVersion || out.TakenAt.IsZero() || out.HeartbeatWindowSeconds != 20 || out.Nodes == nil || out.Pools == nil || out.Frontends == nil || out.Tasks == nil || out.Active == nil || out.Recent == nil) {
		err = p.ErrUnavailable
	}
	return out, err
}

var _ port.ClusterInspector = (*Client)(nil)

func (c *Client) PublishArtifact(ctx context.Context, op p.ArtifactPublication) (p.ArtifactPublicationStatus, error) {
	var out p.ArtifactPublicationStatus
	err := c.call(ctx, "POST", "/v1/artifacts", op, &out)
	if err == nil && (out.Version != p.ArtifactVersion || out.ID != op.Page.Artifact.ID || out.Offset < 0 || out.Offset > op.Page.Artifact.Size || out.Complete && out.Offset != op.Page.Artifact.Size) {
		err = p.ErrUnavailable
	}
	return out, err
}

var _ port.ArtifactPublisher = (*Client)(nil)
