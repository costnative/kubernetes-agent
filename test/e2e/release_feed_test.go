package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// latestRelease returns the chart version the release feed at url names, or "" when there is no
// release yet, which GitHub answers with 404. Any other answer, or a feed without a version, is an
// error, so an outage never reads as "nothing published".
func latestRelease(ctx context.Context, url string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		return "", nil
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("GET %s answered %s", url, resp.Status)
	}
	var feed struct {
		Version string `json:"version"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&feed); err != nil {
		return "", fmt.Errorf("decode %s: %w", url, err)
	}
	if feed.Version == "" {
		return "", fmt.Errorf("%s names no version", url)
	}
	return feed.Version, nil
}

func TestLatestRelease(t *testing.T) {
	cases := []struct {
		name    string
		status  int
		body    string
		want    string
		wantErr bool
	}{
		{name: "a release", status: http.StatusOK, body: `{"version":"0.1.3","app_version":"0.1.3"}`, want: "0.1.3"},
		{name: "no release yet", status: http.StatusNotFound, body: "Not Found"},
		{name: "an outage", status: http.StatusInternalServerError, wantErr: true},
		{name: "a refusal", status: http.StatusForbidden, wantErr: true},
		{name: "a page that is no feed", status: http.StatusOK, body: "<html>", wantErr: true},
		{name: "a feed without a version", status: http.StatusOK, body: `{"app_version":"0.1.3"}`, wantErr: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			mux := http.NewServeMux()
			mux.Handle("/latest", http.RedirectHandler("/tagged", http.StatusFound))
			mux.HandleFunc("/tagged", func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(c.status)
				_, _ = w.Write([]byte(c.body))
			})
			server := httptest.NewServer(mux)
			defer server.Close()
			got, err := latestRelease(t.Context(), server.URL+"/latest")
			if got != c.want || (err != nil) != c.wantErr {
				t.Errorf("latestRelease = %q, %v; want %q, error %v", got, err, c.want, c.wantErr)
			}
		})
	}

	t.Run("nothing listening", func(t *testing.T) {
		server := httptest.NewServer(http.NotFoundHandler())
		server.Close()
		if got, err := latestRelease(t.Context(), server.URL); err == nil {
			t.Errorf("latestRelease = %q, nil; want an error", got)
		}
	})
}
