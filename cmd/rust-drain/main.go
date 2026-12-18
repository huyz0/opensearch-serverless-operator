// Command rust-drain calls the Rust node's local lifecycle routes: with no
// argument or "drain" it drains the node on Pod shutdown; with "ready" it is
// the readiness probe; with "live" it is the startup and liveness probe,
// passing on any answer; with "copy <source> <directory>" it copies plugin
// files out of a plugin image; anything else fails without calling the
// node. When SECURITY_ADMIN_USER is set, every call sends it and
// SECURITY_ADMIN_PASSWORD as basic auth, because the node's security plugin
// guards these routes too.
package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"time"

	"github.com/huyz0/opensearch-serverless-operator/internal/rust/lifecycle"
)

const base = "http://127.0.0.1:9200"

// credentials are the admin user and password from the environment, or
// empty when the node runs without security.
type credentials struct{ user, password string }

func fromEnvironment() credentials {
	return credentials{user: os.Getenv(lifecycle.EnvUser), password: os.Getenv(lifecycle.EnvPassword)}
}

func call(ctx context.Context, client *http.Client, method, endpoint string, creds credentials) error {
	status, err := send(ctx, client, method, endpoint, creds)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return fmt.Errorf("unexpected %s status %d", endpointPath(endpoint), status)
	}
	return nil
}

func endpointPath(endpoint string) string {
	if u, err := url.Parse(endpoint); err == nil {
		return u.Path
	}
	return endpoint
}

// send makes the request and returns the status, reading at most 4 KiB of
// the body and never printing it.
func send(ctx context.Context, client *http.Client, method, endpoint string, creds credentials) (int, error) {
	request, err := http.NewRequestWithContext(ctx, method, endpoint, nil)
	if err != nil {
		return 0, err
	}
	if creds.user != "" {
		request.SetBasicAuth(creds.user, creds.password)
	}
	response, err := client.Do(request)
	if err != nil {
		return 0, err
	}
	defer func() { _ = response.Body.Close() }()
	// Keep response handling bounded. Do not emit potentially sensitive bodies.
	if _, err := io.Copy(io.Discard, io.LimitReader(response.Body, 4096)); err != nil {
		return 0, err
	}
	return response.StatusCode, nil
}

func drain(ctx context.Context, client *http.Client, endpoint string, creds credentials) error {
	return call(ctx, client, http.MethodPost, endpoint, creds)
}

func ready(ctx context.Context, client *http.Client, endpoint string, creds credentials) error {
	return call(ctx, client, http.MethodGet, endpoint, creds)
}

// live passes when the node answers at all: a 503 while it boots or drains,
// or a 429 under load, still shows a working listener.
func live(ctx context.Context, client *http.Client, endpoint string, creds credentials) error {
	_, err := send(ctx, client, http.MethodGet, endpoint, creds)
	return err
}

// run dispatches on the command. An unknown one fails before any request,
// so a mistyped probe command can never drain the node.
func run(endpoint string, args []string, client *http.Client, creds credentials) error {
	command := lifecycle.Drain
	if len(args) > 0 {
		command = args[0]
	}
	switch {
	case command == lifecycle.Copy && len(args) == 3:
		return copyTree(args[1], args[2])
	case len(args) > 1:
		return fmt.Errorf("unexpected arguments %q", args[1:])
	case command == lifecycle.Ready:
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		return ready(ctx, client, endpoint+"/_serverless/ready", creds)
	case command == lifecycle.Live:
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		return live(ctx, client, endpoint+"/_serverless/ready", creds)
	case command == lifecycle.Drain:
		ctx, cancel := context.WithTimeout(context.Background(), 65*time.Second)
		defer cancel()
		return drain(ctx, client, endpoint+"/_serverless/drain", creds)
	default:
		return fmt.Errorf("unknown command %q", command)
	}
}

func main() {
	client := &http.Client{Transport: &http.Transport{},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	if err := run(base, os.Args[1:], client, fromEnvironment()); err != nil {
		fmt.Fprintln(os.Stderr, "Rust node lifecycle call failed:", err)
		os.Exit(1)
	}
}
