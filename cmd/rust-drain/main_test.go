package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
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
