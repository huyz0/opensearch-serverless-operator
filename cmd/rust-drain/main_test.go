package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestDrainPOST(t *testing.T) {
	for _, status := range []int{http.StatusOK, http.StatusServiceUnavailable} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.Path != "/_serverless/drain" {
				t.Errorf("wrong drain request: %s %s", r.Method, r.URL.Path)
			}
			w.WriteHeader(status)
		}))
		err := drain(context.Background(), server.Client(), server.URL+"/_serverless/drain")
		server.Close()
		if (status == http.StatusOK) != (err == nil) {
			t.Fatalf("unexpected drain result for %d: %v", status, err)
		}
	}
}
