package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"

	mq "github.com/VictoriaMetrics/metricsql"
)

type lensConfig struct {
	URL, Username, Password string
	ControlPlanes           []string
	Pods                    podIndex
	ValidUntil              int64
}

var labelValues = regexp.MustCompile(`^/api/v1/label/([a-zA-Z_][a-zA-Z0-9_]*)/values$`)

func runLens() {
	client := &http.Client{Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	server := &http.Server{
		Addr:              ":8428",
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      35 * time.Second,
		IdleTimeout:       time.Minute,
		MaxHeaderBytes:    32 << 10,
	}
	inflight := make(chan struct{}, requestLimit)
	server.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case inflight <- struct{}{}:
			defer func() { <-inflight }()
		default:
			http.Error(w, "too many requests", http.StatusTooManyRequests)
			return
		}
		// A projected Secret follows credential rotation and control-plane rollouts.
		data, err := os.ReadFile("/var/run/lens/config.json")
		var cfg lensConfig
		if err != nil || json.Unmarshal(data, &cfg) != nil || cfg.ValidUntil <= time.Now().Unix() {
			http.Error(w, "Lens configuration unavailable", http.StatusServiceUnavailable)
			return
		}
		cfg.serve(client, w, r)
	})
	log.Fatal(server.ListenAndServe())
}

func (cfg *lensConfig) serve(client *http.Client, w http.ResponseWriter, r *http.Request) {
	// Only the tenant Kubernetes API proxy should reach this pod, including
	// when virtual NetworkPolicy sync is disabled. Never trust forwarded headers.
	peer, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil || !slices.Contains(cfg.ControlPlanes, peer) {
		http.Error(w, "use the Kubernetes service proxy", http.StatusForbidden)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
	if len(r.URL.RawQuery) > 64<<10 || r.ParseForm() != nil {
		http.Error(w, "invalid request", http.StatusBadRequest)
		return
	}
	path := r.URL.Path
	label := ""
	params := url.Values{}
	for _, key := range []string{"start", "end", "time", "step", "timeout", "limit"} {
		if value := r.Form.Get(key); value != "" {
			params.Set(key, value)
		}
	}
	switch {
	case path == "/api/v1/query" || path == "/api/v1/query_range":
		query, err := cfg.Pods.query(r.Form.Get("query"))
		if err != nil {
			http.Error(w, "invalid metrics query", http.StatusBadRequest)
			return
		}
		params.Set("query", query)
	case path == "/api/v1/series" || path == "/api/v1/labels" || labelValues.MatchString(path):
		// Fetch distinct physical pod names instead of all matching time series.
		if path == "/api/v1/label/namespace/values" || path == "/api/v1/label/pod/values" {
			label = labelValues.FindStringSubmatch(path)[1]
			path = "/api/v1/label/pod/values"
		}
		if err := cfg.Pods.matches(params, r.Form["match[]"]); err != nil {
			http.Error(w, "invalid series selector", http.StatusBadRequest)
			return
		}
	default:
		http.NotFound(w, r)
		return
	}
	resp, err := cfg.request(r.Context(), client, path, params)
	if err != nil {
		http.Error(w, "metrics gateway unavailable", http.StatusBadGateway)
		return
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		http.Error(w, "metrics gateway rejected request", resp.StatusCode)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if path == "/api/v1/series" || label != "" {
		if err := cfg.Pods.series(w, resp.Body, label); err != nil {
			http.Error(w, "invalid series response", http.StatusBadGateway)
		}
		return
	}
	_, _ = io.Copy(w, resp.Body)
}

func (cfg *lensConfig) request(ctx context.Context, client *http.Client, path string, params url.Values) (*http.Response, error) {
	// The host resolves the gateway. Only allow the exact API paths selected by serve.
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.URL+path, strings.NewReader(params.Encode())) // #nosec G704 -- The caller supplies no host or arbitrary path.
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.SetBasicAuth(cfg.Username, cfg.Password)
	return client.Do(req) // #nosec G704 -- Fixed gateway and redirects disabled.
}

func (pods podIndex) matches(params url.Values, selectors []string) error {
	if len(selectors) > 64 {
		return errors.New("too many selectors")
	}
	if len(selectors) == 0 {
		selectors = []string{`{pod!=""}`}
	}
	for _, s := range selectors {
		e, err := mq.Parse(s)
		if err != nil {
			return err
		}
		m, ok := e.(*mq.MetricExpr)
		if !ok {
			return errors.New("expected a metric selector")
		}
		if _, err = pods.selector(m); err != nil {
			return err
		}
		params.Add("match[]", string(m.AppendString(nil)))
	}
	return nil
}

func (pods podIndex) series(w io.Writer, r io.Reader, label string) error {
	index := make(map[string]podIdentity, len(pods))
	for _, p := range pods {
		index[p.Host] = p
	}
	decoder := json.NewDecoder(io.LimitReader(r, 16<<20))
	if label != "" {
		var result struct{ Data []string }
		if err := decoder.Decode(&result); err != nil {
			return err
		}
		values := []string{}
		for _, host := range result.Data {
			p, ok := index[host]
			if !ok {
				continue
			}
			value := p.Pod
			if label == "namespace" {
				value = p.Namespace
			}
			values = append(values, value)
		}
		slices.Sort(values)
		return json.NewEncoder(w).Encode(object{"status": "success", "data": slices.Compact(values)})
	}
	var result struct{ Data []map[string]string }
	if err := decoder.Decode(&result); err != nil {
		return err
	}
	series := []map[string]string{}
	for _, row := range result.Data {
		if p, ok := index[row["pod"]]; ok {
			row["pod"], row["namespace"] = p.Pod, p.Namespace
			series = append(series, row)
		}
	}
	return json.NewEncoder(w).Encode(object{"status": "success", "data": series})
}
