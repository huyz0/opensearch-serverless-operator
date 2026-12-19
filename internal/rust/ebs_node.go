package rust

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

// nodeClient makes the calls storage mode EBS needs of a node: its drain
// (which, on a node holding copies, evacuates them) and the cluster's health.
// Only HTTPNode and the tests' fake implement it.
type nodeClient interface {
	// Drain reads a node's drain, and starts it when start is set and the
	// node is not draining yet.
	Drain(ctx context.Context, baseURL string, admin *adminCredentials, start bool) (DrainState, error)
	// Health is the cluster's health status: green, yellow or red.
	Health(ctx context.Context, baseURL string, admin *adminCredentials) (string, error)
}

// DrainState is what a node says of its drain.
type DrainState struct {
	// Drained is whether the node has finished: evacuated, where it holds
	// copies, and settled.
	Drained bool `json:"drained"`
	// State is what a node without copies says: ready while it is not
	// draining, else draining.
	State string `json:"state,omitempty"`
	// Phase is what a node with copies says of its evacuation: idle before
	// it starts, then barrier, evacuating, reconciling, drained or stopped.
	Phase string `json:"phase,omitempty"`
	// Evacuates is whether the node holds copies to evacuate.
	Evacuates bool `json:"evacuates"`
	// Waiting counts the shards an evacuation waits on, by reason.
	Waiting map[string]int `json:"waiting,omitempty"`
}

// HTTPNode is the node client used in a cluster: no proxy, no redirects,
// the settings client's 10 s bound.
type HTTPNode struct {
	Client *http.Client
}

func (h HTTPNode) client() *http.Client {
	if h.Client != nil {
		return h.Client
	}
	return settingsHTTP
}

func (h HTTPNode) call(ctx context.Context, method, url string, admin *adminCredentials, into any) error {
	req, err := http.NewRequestWithContext(ctx, method, url, nil)
	if err != nil {
		return err
	}
	if admin != nil {
		req.SetBasicAuth(admin.user, admin.password)
	}
	resp, err := h.client().Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s %s answered %d: %s", method, url, resp.StatusCode, bytes.TrimSpace(body[:min(len(body), 512)]))
	}
	return json.Unmarshal(body, into)
}

// Drain reads GET /_serverless/drain first: a POST to a node already
// draining answers "already" rather than its status. It POSTs only when
// asked to start and the node is not draining, as after a restart, since
// the node does not keep a drain across one. A node that evacuates nothing
// answers a POST only once it has settled; a POST that times out has still
// started the drain, and the next read sees it.
func (h HTTPNode) Drain(ctx context.Context, baseURL string, admin *adminCredentials, start bool) (DrainState, error) {
	var state DrainState
	if err := h.call(ctx, http.MethodGet, baseURL+"/_serverless/drain", admin, &state); err != nil {
		return DrainState{}, err
	}
	if state.Drained || state.Started() || !start {
		return state, nil
	}
	if err := h.call(ctx, http.MethodPost, baseURL+"/_serverless/drain", admin, &state); err != nil {
		var timeout net.Error
		if errors.As(err, &timeout) && timeout.Timeout() {
			return DrainState{State: "draining"}, nil
		}
		return DrainState{}, err
	}
	if !state.Drained && !state.Started() {
		state.State = "draining"
	}
	return state, nil
}

// Health reads GET _cluster/health's status.
func (h HTTPNode) Health(ctx context.Context, baseURL string, admin *adminCredentials) (string, error) {
	var health struct {
		Status string `json:"status"`
	}
	if err := h.call(ctx, http.MethodGet, baseURL+"/_cluster/health", admin, &health); err != nil {
		return "", err
	}
	return health.Status, nil
}

// podURL is a node Pod's own HTTP address, or "" before it has an IP.
func podURL(pod *corev1.Pod) string {
	if pod.Status.PodIP == "" {
		return ""
	}
	return "http://" + net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(httpPort))
}

// Started is whether the node has begun draining: a node without copies
// says state draining, one with copies names a phase past idle.
func (s DrainState) Started() bool {
	if s.Phase != "" {
		return s.Phase != "idle"
	}
	return s.State == "draining"
}

// WaitingFor lists what the evacuation waits on, as "reason count" by
// reason name, or "".
func (s DrainState) WaitingFor() string {
	reasons := make([]string, 0, len(s.Waiting))
	for reason, count := range s.Waiting {
		reasons = append(reasons, reason+" "+strconv.Itoa(count))
	}
	sort.Strings(reasons)
	return strings.Join(reasons, ", ")
}
