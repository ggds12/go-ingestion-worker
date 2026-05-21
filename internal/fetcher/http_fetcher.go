package fetcher

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

type HTTPFetcher struct {
	baseURL string
	client  *http.Client
}

func New(baseURL string, timeout time.Duration) *HTTPFetcher {
	return &HTTPFetcher{
		baseURL: baseURL,
		client:  &http.Client{Timeout: timeout},
	}
}

func (f *HTTPFetcher) FetchAll(ctx context.Context, endpoint string) ([]map[string]any, error) {
	var all []map[string]any

	for page := 1; ; page++ {
		url := fmt.Sprintf("%s%s?page=%d&limit=100", f.baseURL, endpoint, page)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return nil, fmt.Errorf("build request page %d: %w", page, err)
		}

		resp, err := f.client.Do(req)
		if err != nil {
			return nil, fmt.Errorf("fetch page %d: %w", page, err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("fetch page %d: unexpected status %d", page, resp.StatusCode)
		}

		var records []map[string]any
		if err := json.NewDecoder(resp.Body).Decode(&records); err != nil {
			return nil, fmt.Errorf("decode page %d: %w", page, err)
		}

		if len(records) == 0 {
			break
		}
		all = append(all, records...)
	}

	return all, nil
}
