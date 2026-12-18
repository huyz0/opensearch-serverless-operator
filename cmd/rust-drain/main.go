// Command rust-drain calls the Rust node's local lifecycle routes: with no
// argument it drains the node on Pod shutdown; with "ready" it is the
// readiness probe. When SECURITY_ADMIN_USER and SECURITY_ADMIN_PASSWORD are
// set, both calls carry them, because the node's security plugin guards
// these routes too.
package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"
)

const base = "http://127.0.0.1:9200"

// credentials are the admin user and password from the environment, or
// empty when the node runs without security.
type credentials struct{ user, password string }

func fromEnvironment() credentials {
	return credentials{user: os.Getenv("SECURITY_ADMIN_USER"), password: os.Getenv("SECURITY_ADMIN_PASSWORD")}
}

func call(ctx context.Context, client *http.Client, method, endpoint string, creds credentials) error {
	request, err := http.NewRequestWithContext(ctx, method, endpoint, nil)
	if err != nil {
		return err
	}
	if creds.user != "" {
		request.SetBasicAuth(creds.user, creds.password)
	}
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	// Keep response handling bounded. Do not emit potentially sensitive bodies.
	if _, err := io.Copy(io.Discard, io.LimitReader(response.Body, 4096)); err != nil {
		return err
	}
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected %s status %d", request.URL.Path, response.StatusCode)
	}
	return nil
}

func drain(ctx context.Context, client *http.Client, endpoint string, creds credentials) error {
	return call(ctx, client, http.MethodPost, endpoint, creds)
}

func ready(ctx context.Context, client *http.Client, endpoint string, creds credentials) error {
	return call(ctx, client, http.MethodGet, endpoint, creds)
}

func run(args []string, client *http.Client, creds credentials) error {
	if len(args) > 0 && args[0] == "ready" {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		return ready(ctx, client, base+"/_serverless/ready", creds)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 65*time.Second)
	defer cancel()
	return drain(ctx, client, base+"/_serverless/drain", creds)
}

func main() {
	client := &http.Client{Transport: &http.Transport{},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	if err := run(os.Args[1:], client, fromEnvironment()); err != nil {
		fmt.Fprintln(os.Stderr, "Rust node lifecycle call failed:", err)
		os.Exit(1)
	}
}
