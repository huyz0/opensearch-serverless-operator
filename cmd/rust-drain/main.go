// Command rust-drain invokes the Rust node's local drain hook on Pod shutdown.
package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"
)

func drain(ctx context.Context, client *http.Client, endpoint string) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
	if err != nil {
		return err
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
		return fmt.Errorf("unexpected drain status %d", response.StatusCode)
	}
	return nil
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 65*time.Second)
	defer cancel()
	client := &http.Client{Transport: &http.Transport{},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	if err := drain(ctx, client, "http://127.0.0.1:9200/_serverless/drain"); err != nil {
		fmt.Fprintln(os.Stderr, "Rust node drain failed:", err)
		os.Exit(1)
	}
}
