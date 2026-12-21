package main

import (
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"slices"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic/fake"
)

type authUser struct {
	Limit    int    `json:"max_concurrent_requests"`
	Username string `json:"username"`
	Routes   []struct {
		Prefix  string   `json:"url_prefix"`
		Paths   []string `json:"src_paths"`
		Headers []string `json:"headers"`
	} `json:"url_map"`
}

func (u authUser) allows(path string) bool {
	for _, route := range u.Routes {
		for _, pattern := range route.Paths {
			if regexp.MustCompile("^(" + pattern + ")$").MatchString(path) {
				return true
			}
		}
	}
	return false
}

func TestSignalMatrix(t *testing.T) {
	for mask := range 16 {
		t.Run(fmt.Sprintf("%04b", mask), func(t *testing.T) {
			hr := exampleRelease()
			config := object{}
			for i, k := range []string{"metrics", "logs", "traces", "traceIngest"} {
				if mask&(1<<i) != 0 {
					config[k] = true
				}
			}
			if err := unstructured.SetNestedMap(hr.Object, config, "spec", "values", "plugins", pluginName, "config"); err != nil {
				t.Fatal(err)
			}
			o := options(hr)
			write := mask&12 == 12
			if o.any() != (mask&7 != 0) || o.traceIngest != write {
				t.Fatal("unexpected opt-in")
			}
			data, writer := workloadData("demo", "http://test", o, credentials{read: "read", write: "write"})
			if (writer != nil) != write {
				t.Fatal("unexpected writer credentials")
			}
			b, err := authConfig([]tenant{{name: "demo", signals: o, releaseUID: "demo", cred: credentials{read: "read", write: "write"}}})
			if err != nil {
				t.Fatal(err)
			}
			var cfg struct{ Users []authUser }
			if err := json.Unmarshal(b, &cfg); err != nil {
				t.Fatal(err)
			}
			var readUser, writeUser authUser
			for _, u := range cfg.Users {
				if u.Limit != 8 {
					t.Errorf("unexpected request limit: %d", u.Limit)
				}
				switch u.Username {
				case "demo":
					readUser = u
				case "otlp_demo":
					writeUser = u
				default:
					t.Fatal("unexpected user")
				}
			}
			if (readUser.Username != "") != o.any() || readUser.allows(tracePath) || writeUser.allows(tracePath) != write {
				t.Fatal("incorrect writer access")
			}
			for i, check := range []struct{ key, path string }{
				{"url", "/api/v1/query"}, {"logs-url", "/select/logsql/query"}, {"traces-url", "/select/jaeger/api/services"},
			} {
				want := mask&(1<<i) != 0
				if (data[check.key] != "") != want || readUser.allows(check.path) != want || writeUser.allows(check.path) {
					t.Fatalf("unexpected access to %s", check.path)
				}
			}
		})
	}
}

func TestOptOut(t *testing.T) {
	hr := exampleRelease()
	host := fake.NewSimpleDynamicClient(runtime.NewScheme(), hr)
	set := func(v object) credentials {
		t.Helper()
		if err := unstructured.SetNestedMap(hr.Object, v, "spec", "values", "plugins", pluginName, "config"); err != nil {
			t.Fatal(err)
		}
		c, err := registration(t.Context(), host, hr, options(hr))
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	first := set(object{"traces": true, "traceIngest": true})
	second := set(object{"traces": true})
	if first.write == "" || first.write == first.read || second.write != "" || first.read != second.read {
		t.Fatal("trace writer lifecycle")
	}
	set(object{"logs": "true", "traceIngest": true})
	if options(hr).any() {
		t.Fatal("invalid settings enabled access")
	}
}

func TestBackendScopes(t *testing.T) {
	var inputs []tenant
	for _, name := range []string{"a", "b"} {
		inputs = append(inputs, tenant{
			name: name, releaseUID: name, cred: credentials{read: "read", write: "write"},
			logs: true, traces: true, traceIngest: true,
		})
	}
	b, err := authConfig(inputs)
	if err != nil {
		t.Fatal(err)
	}
	var cfg struct{ Users []authUser }
	if err := json.Unmarshal(b, &cfg); err != nil {
		t.Fatal(err)
	}
	if len(cfg.Users) != 4 || traceHeaders("a") == traceHeaders("b") {
		t.Fatal("expected two independent readers and writers")
	}
	for _, user := range cfg.Users {
		name := user.Username[len(user.Username)-1:]
		headers := traceHeaders(name)
		for _, route := range user.Routes {
			u, err := url.Parse(route.Prefix)
			if err != nil {
				t.Fatal(err)
			}
			switch u.Hostname() {
			case "vlselect-logs":
				if u.Query().Get("extra_stream_filters") != `{"kubernetes.pod_namespace":"vcluster-tenant-`+name+`"}` ||
					!slices.Equal(route.Headers, []string{"AccountID: 0", "ProjectID: 0"}) {
					t.Fatal("logs not confined to host stream")
				}
			case "vtsingle-traces":
				if !slices.Equal(route.Headers, headers[:]) {
					t.Fatal("trace header mismatch")
				}
			default:
				t.Fatal("unexpected backend")
			}
		}
	}
}

func TestTraceCollision(t *testing.T) {
	a := tenant{name: "a", releaseUID: "same", traces: true}
	b := a
	b.name = "b"
	t.Chdir(t.TempDir())
	const path = "config.json"
	if err := writeAuth(path, []tenant{a}); err != nil {
		t.Fatal(err)
	}
	if err := writeAuth(path, []tenant{a, b}); err == nil {
		t.Fatal("reused a trace scope")
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != `{"users":[]}` {
		t.Fatalf("stale config after collision: %v", err)
	}
}

func TestReadRoutes(t *testing.T) {
	b, err := authConfig([]tenant{
		{metrics: true, name: "a", cred: credentials{read: "test-a"}},
		{metrics: true, name: "b", cred: credentials{read: "test-b"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var cfg struct{ Users []authUser }
	if err = json.Unmarshal(b, &cfg); err != nil || len(cfg.Users) != 2 {
		t.Fatal("invalid config", err)
	}
	for _, u := range cfg.Users {
		want := "http://vmselect-metrics:8481/select/0/prometheus/?extra_label=host_tenant=" +
			u.Username + "&extra_filters=&extra_filters[]="
		if len(u.Routes) != 1 || u.Routes[0].Prefix != want {
			t.Fatal("missing compulsory filter")
		}
		if len(u.Routes[0].Paths) != 1 {
			t.Fatal("unexpected extra routes")
		}

		for _, path := range []string{"/api/v1/query", "/api/v1/query_range", "/api/v1/labels", "/api/v1/series", "/api/v1/label/__name__/values"} {
			if !u.allows(path) {
				t.Fatalf("missing %s", path)
			}
		}
		for _, path := range []string{
			"/api/v1/write", "/api/v1/import", "/api/v1/export", "/api/v1/status/tsdb",
			"/select/multitenant/prometheus/api/v1/query", "/admin/tenants", "/api/v1/rules", "/-/reload",
		} {
			if u.allows(path) {
				t.Fatalf("unexpected %s", path)
			}
		}
	}
}
