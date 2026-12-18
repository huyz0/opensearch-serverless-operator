package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestDrainPOST(t *testing.T) {
	for _, status := range []int{http.StatusOK, http.StatusServiceUnavailable} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.Path != "/_serverless/drain" {
				t.Errorf("wrong drain request: %s %s", r.Method, r.URL.Path)
			}
			if _, _, ok := r.BasicAuth(); ok {
				t.Error("credentials sent without security")
			}
			w.WriteHeader(status)
		}))
		err := drain(context.Background(), server.Client(), server.URL+"/_serverless/drain", credentials{})
		server.Close()
		if (status == http.StatusOK) != (err == nil) {
			t.Fatalf("unexpected drain result for %d: %v", status, err)
		}
	}
}

// A node with security answers 401 without the admin credentials.
func guarded(t *testing.T, method, path string) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != method || r.URL.Path != path {
			t.Errorf("wrong request: %s %s", r.Method, r.URL.Path)
		}
		if user, password, ok := r.BasicAuth(); !ok || user != "admin" || password != "s3cret" {
			w.WriteHeader(http.StatusUnauthorized)
		}
	}))
}

func TestReadyAndDrainCarryTheAdminCredentials(t *testing.T) {
	creds := credentials{user: "admin", password: "s3cret"}
	server := guarded(t, http.MethodGet, "/_serverless/ready")
	defer server.Close()
	if err := ready(context.Background(), server.Client(), server.URL+"/_serverless/ready", creds); err != nil {
		t.Fatalf("ready with credentials: %v", err)
	}
	if err := ready(context.Background(), server.Client(), server.URL+"/_serverless/ready", credentials{}); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("ready without credentials: %v", err)
	}
	drainServer := guarded(t, http.MethodPost, "/_serverless/drain")
	defer drainServer.Close()
	if err := drain(context.Background(), drainServer.Client(), drainServer.URL+"/_serverless/drain", creds); err != nil {
		t.Fatalf("drain with credentials: %v", err)
	}
}

func TestFromEnvironment(t *testing.T) {
	t.Setenv("SECURITY_ADMIN_USER", "u")
	t.Setenv("SECURITY_ADMIN_PASSWORD", "p")
	if got := fromEnvironment(); got.user != "u" || got.password != "p" {
		t.Fatalf("got %+v", got)
	}
}

// run dispatches each command to its own route and method, and refuses an
// unknown command without a request, so a mistyped probe cannot drain.
func TestRunDispatchesByCommand(t *testing.T) {
	var got []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = append(got, r.Method+" "+r.URL.Path)
	}))
	defer server.Close()
	cases := []struct {
		args []string
		want string
	}{
		{nil, "POST /_serverless/drain"},
		{[]string{"drain"}, "POST /_serverless/drain"},
		{[]string{"ready"}, "GET /_serverless/ready"},
		{[]string{"live"}, "GET /_serverless/ready"},
		{[]string{"readyz"}, ""},
		{[]string{"--ready"}, ""},
		{[]string{"ready", "extra"}, ""},
	}
	for _, c := range cases {
		got = nil
		err := run(server.URL, c.args, server.Client(), credentials{})
		if c.want == "" {
			if err == nil || len(got) != 0 {
				t.Errorf("%q: want refusal without a request, got %v, %v", c.args, err, got)
			}
			continue
		}
		if err != nil || len(got) != 1 || got[0] != c.want {
			t.Errorf("%q: want %s, got %v, %v", c.args, c.want, err, got)
		}
	}
}

// live passes on any answer, a 503 while the node boots or drains and a 401
// included, and fails only when the node does not answer in time.
func TestLivePassesOnAnyAnswerAndFailsOnSilence(t *testing.T) {
	for _, status := range []int{http.StatusOK, http.StatusServiceUnavailable, http.StatusUnauthorized, http.StatusTooManyRequests} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(status) }))
		err := live(context.Background(), server.Client(), server.URL+"/_serverless/ready", credentials{})
		server.Close()
		if err != nil {
			t.Fatalf("live on %d: %v", status, err)
		}
	}
	hung := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-hung }))
	defer server.Close()
	defer close(hung)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := live(ctx, server.Client(), server.URL+"/_serverless/ready", credentials{}); err == nil {
		t.Fatal("live passed on a node that never answered")
	}
	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	url := closed.URL
	closed.Close()
	if err := live(context.Background(), http.DefaultClient, url+"/_serverless/ready", credentials{}); err == nil {
		t.Fatal("live passed with nothing listening")
	}
}
