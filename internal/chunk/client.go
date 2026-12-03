package chunk

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"time"
)

// HTTP is the client used for chunk transfers.
var HTTP = &http.Client{Timeout: 30 * time.Second}

// Put writes one shard.
func Put(ctx context.Context, baseURL, id string, data []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, baseURL+"/chunks/"+id, bytes.NewReader(data))
	if err != nil {
		return err
	}
	resp, err := HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("put %s: %s %s", id, resp.Status, bytes.TrimSpace(body))
	}
	return nil
}

// Get reads one shard.
func Get(ctx context.Context, baseURL, id string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/chunks/"+id, nil)
	if err != nil {
		return nil, err
	}
	resp, err := HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("get %s: %s", id, resp.Status)
	}
	return io.ReadAll(resp.Body)
}
