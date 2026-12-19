package rust

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

// drainServer answers GET /_serverless/drain with the bodies a node sends,
// in turn, and counts POSTs.
type drainServer struct {
	mu     sync.Mutex
	gets   []string
	post   string
	posted int
}

func (s *drainServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	if r.Method == http.MethodPost {
		s.posted++
		_, _ = w.Write([]byte(s.post))
		return
	}
	body := s.gets[0]
	if len(s.gets) > 1 {
		s.gets = s.gets[1:]
	}
	_, _ = w.Write([]byte(body))
}

// The bodies below are what the feature/ebs-mode node answers: a node that
// holds copies reports its evacuation's phase and a waiting map, one that
// holds none reports state.
func TestHTTPNodeStartsAnIdleEvacuationAndReadsItsProgress(t *testing.T) {
	srv := &drainServer{
		gets: []string{`{"drained":false,"evacuates":true,"phase":"idle","held":0,"released":0,"waiting":{},"started_at":0,"last_progress_at":0}`},
		post: `{"drained":false,"evacuates":true,"phase":"barrier","held":3,"released":0,"waiting":{"stale":1,"moving":2},"started_at":1,"last_progress_at":0}`,
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()
	state, err := HTTPNode{}.Drain(context.Background(), ts.URL, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	if srv.posted != 1 || state.Drained || !state.Started() {
		t.Fatalf("an idle holder is asked to start once and is then draining: posted %d, %+v", srv.posted, state)
	}
	if got := state.WaitingFor(); got != "moving 2, stale 1" {
		t.Fatalf("waiting = %q", got)
	}
}

func TestHTTPNodeDoesNotRestartAnEvacuationUnderWay(t *testing.T) {
	for _, body := range []string{
		`{"drained":false,"evacuates":true,"phase":"evacuating","held":2,"released":1,"waiting":{},"started_at":1,"last_progress_at":2}`,
		`{"drained":false,"state":"draining","evacuates":false}`,
	} {
		srv := &drainServer{gets: []string{body}}
		ts := httptest.NewServer(srv)
		state, err := HTTPNode{}.Drain(context.Background(), ts.URL, nil, true)
		ts.Close()
		if err != nil {
			t.Fatal(err)
		}
		if srv.posted != 0 || !state.Started() || state.Drained {
			t.Fatalf("%s: posted %d, %+v", body, srv.posted, state)
		}
	}
}

func TestHTTPNodeReadsDrained(t *testing.T) {
	for _, body := range []string{
		`{"drained":true,"evacuates":true,"phase":"drained","held":0,"released":4,"waiting":{},"started_at":1,"last_progress_at":2}`,
		`{"drained":true,"state":"draining","evacuates":false}`,
	} {
		srv := &drainServer{gets: []string{body}}
		ts := httptest.NewServer(srv)
		state, err := HTTPNode{}.Drain(context.Background(), ts.URL, nil, true)
		ts.Close()
		if err != nil || !state.Drained || srv.posted != 0 {
			t.Fatalf("%s: posted %d, %+v, %v", body, srv.posted, state, err)
		}
	}
}

func TestHTTPNodeStartsANodeWithoutCopies(t *testing.T) {
	srv := &drainServer{
		gets: []string{`{"drained":false,"state":"ready","evacuates":false}`},
		post: `{"drained":true,"took_millis":15000}`,
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()
	state, err := HTTPNode{}.Drain(context.Background(), ts.URL, nil, true)
	if err != nil || srv.posted != 1 || !state.Drained {
		t.Fatalf("posted %d, %+v, %v", srv.posted, state, err)
	}
	// Only reading never starts it.
	srv.gets = []string{`{"drained":false,"state":"ready","evacuates":false}`}
	if state, err = (HTTPNode{}).Drain(context.Background(), ts.URL, nil, false); err != nil || srv.posted != 1 || state.Started() {
		t.Fatalf("read only: posted %d, %+v, %v", srv.posted, state, err)
	}
}
