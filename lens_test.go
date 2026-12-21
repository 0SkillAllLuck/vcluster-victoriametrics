package main

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"

	mq "github.com/VictoriaMetrics/metricsql"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
)

func testPods() podIndex {
	return podIndex{
		{"orders-x-blue-x-ci", "blue", "orders"},
		{"orders-x-green-x-ci", "green", "orders"},
		{"truncated-02583d44a9", "dev-x-stage", "long-x-name"},
	}
}

func TestLensQueries(t *testing.T) {
	for _, tt := range []struct {
		q    string
		want []string
	}{
		{`sum by (namespace,pod) (rate(container_cpu_usage_seconds_total{namespace="blue",pod=~"orders.*",container!="POD"}[5m]))`, []string{"orders-x-blue-x-ci"}},
		{`kube_pod_info{namespace!="blue",pod="orders"}`, []string{"orders-x-green-x-ci"}},
		{`kube_pod_info{namespace=~"blue|green",pod!~"foo.*"}`, []string{"orders-x-blue-x-ci", "orders-x-green-x-ci"}},
		{`kube_pod_info{pod="long-x-name"}`, []string{"truncated-02583d44a9"}},
		{`kube_pod_info{namespace="missing"}`, nil},
		{`sum(a{namespace="blue"}) / sum(b{namespace="green"})`, []string{"orders-x-blue-x-ci", "orders-x-green-x-ci"}},
	} {
		t.Run(tt.q, func(t *testing.T) {
			q, err := testPods().query(tt.q)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = mq.Parse(q); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
			for _, p := range testPods() {
				if strings.Contains(q, p.Host) != slices.Contains(tt.want, p.Host) {
					t.Errorf("unexpected selection: %s", q)
				}
			}
			if strings.Contains(tt.q, "rate(") && (!strings.Contains(q, "label_map(rate(container_cpu") || !strings.Contains(q, `container!="POD"`)) {
				t.Errorf("changed sample selection: %s", q)
			}
			if len(tt.want) == 0 && !strings.Contains(q, "a^") {
				t.Errorf("unmatched selector broadened: %s", q)
			}
		})
	}
}

func TestLensProxy(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, pass, ok := r.BasicAuth()
		if !ok || user != "ci" || pass != "test" || r.Header.Get("Cookie") != "" {
			t.Error("unexpected upstream identity")
		}
		if err := r.ParseForm(); err != nil || r.Form.Has("extra_label") {
			t.Error("unwanted parameter")
		}
		switch r.URL.Path {
		case "/api/v1/query_range":
			if !strings.Contains(r.Form.Get("query"), "orders-x-blue-x-ci") || r.Form.Get("step") != "30" {
				t.Error("missing query parameters")
			}
			_, _ = io.WriteString(w, `{"status":"success","data":{}}`)
		case "/api/v1/label/pod/values":
			_, _ = io.WriteString(w, `{"status":"success","data":["orders-x-blue-x-ci","orders-x-green-x-ci","other"]}`)
		case "/api/v1/series":
			if !strings.Contains(r.Form.Get("match[]"), "orders-x-blue-x-ci") {
				t.Error("missing series filter")
			}
			_, _ = io.WriteString(w, `{"status":"success","data":[{"namespace":"vcluster-tenant-ci","pod":"orders-x-blue-x-ci"},{"pod":"orders-x-green-x-ci"},{"pod":"other"}]}`)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
		}
	}))
	defer upstream.Close()
	cfg := lensConfig{URL: upstream.URL, Username: "ci", Password: "test", Pods: testPods(), ControlPlanes: []string{"192.0.2.1"}}
	for _, tt := range []struct {
		path string
		code int
		want string
	}{
		{"query_range?step=30&extra_label=untrusted", 200, `"success"`},
		{"series", 200, `"namespace":"blue","pod":"orders"`},
		{"label/namespace/values", 200, `["blue","green"]`},
		{"label/pod/values", 200, `["orders"]`},
		{"series?match%5B%5D=%7B", 400, ""},
		{"write", 404, ""},
		{"../select/logsql/query", 404, ""},
	} {
		form := url.Values{"query": {`kube_pod_info{namespace="blue"}`}}
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/v1/"+tt.path, strings.NewReader(form.Encode()))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		r.Header.Set("Cookie", "ignored")
		r.Header.Set("Authorization", "Bearer ignored")
		w := httptest.NewRecorder()
		cfg.serve(upstream.Client(), w, r)
		if w.Code != tt.code || !strings.Contains(w.Body.String(), tt.want) {
			t.Errorf("%s got %d %s", tt.path, w.Code, w.Body.String())
		}
	}
	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/query?query=up", nil)
	r.RemoteAddr = "192.0.2.42:9999"
	r.Header.Set("X-Forwarded-For", "192.0.2.1")
	w := httptest.NewRecorder()
	cfg.serve(upstream.Client(), w, r)
	if w.Code != http.StatusForbidden {
		t.Errorf("direct request: %d", w.Code)
	}
}

func TestLensResources(t *testing.T) {
	ctx := t.Context()
	hr := exampleRelease()
	for _, tt := range []struct {
		metrics, lens any
		want          bool
	}{
		{false, true, false}, {true, "true", false}, {true, false, false}, {true, true, true},
	} {
		if err := unstructured.SetNestedMap(hr.Object, object{"metrics": tt.metrics, "lens": tt.lens}, "spec", "values", "plugins", pluginName, "config"); err != nil {
			t.Fatal(err)
		}
		if options(hr).lens != tt.want {
			t.Fatal(tt)
		}
	}
	var objects []runtime.Object
	for _, p := range testPods() {
		pod := lensObject("Pod", p.Host)
		pod.SetNamespace(hr.GetNamespace())
		pod.SetLabels(map[string]string{"vcluster.loft.sh/managed-by": hr.GetName()})
		pod.SetAnnotations(map[string]string{"vcluster.loft.sh/object-name": p.Pod, "vcluster.loft.sh/object-namespace": p.Namespace})
		objects = append(objects, pod)
	}
	cp := lensObject("Pod", "syncer")
	cp.SetNamespace(hr.GetNamespace())
	cp.SetLabels(map[string]string{"app": "vcluster", "release": hr.GetName()})
	cp.Object["status"] = object{"podIP": "192.0.2.1"}
	host := virtualClient(append(objects, cp)...)
	vc := virtualClient()
	sync := func(pass string) error {
		return syncLens(ctx, host, vc, hr.GetNamespace(), "image:test", "http://192.0.2.2:8427", pass)
	}
	if err := sync("first"); err != nil {
		t.Fatal(err)
	}
	svc, err := vc.Resource(services).Namespace(lensNS).Get(ctx, lensService, metav1.GetOptions{})
	if err != nil || svc.GetLabels()["app.kubernetes.io/name"] != "vmsingle" {
		t.Fatalf("service discovery: %v", err)
	}
	if err = sync("second"); err != nil {
		t.Fatal(err)
	}
	sec, err := vc.Resource(secrets).Namespace(lensNS).Get(ctx, lensName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	encoded, _, _ := unstructured.NestedString(sec.Object, "data", "config.json")
	data, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatal(err)
	}
	var cfg lensConfig
	if json.Unmarshal(data, &cfg) != nil || cfg.Password != "second" || len(cfg.Pods) != 3 || !slices.Equal(cfg.ControlPlanes, []string{"192.0.2.1"}) {
		t.Fatal("incorrect mapping or credential refresh")
	}
	if _, err = lensRoot(ctx, vc, false); err != nil {
		t.Fatal(err)
	}
	if _, err = vc.Resource(services).Namespace(lensNS).Get(ctx, lensService, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatal("service left on opt-out")
	}
}

func TestLensServiceConflict(t *testing.T) {
	ctx := t.Context()
	existing := lensObject("Service", lensService)
	existing.SetLabels(nil)
	vc := virtualClient(existing)
	if _, err := lensRoot(ctx, vc, true); err == nil {
		t.Fatal("adopted an existing Service")
	}
	if _, err := lensRoot(ctx, vc, false); err != nil {
		t.Fatal(err)
	}
	if _, err := vc.Resource(services).Namespace(lensNS).Get(ctx, lensService, metav1.GetOptions{}); err != nil {
		t.Fatalf("unmanaged Service was removed: %v", err)
	}
}

func TestLensDisabled(t *testing.T) {
	ctx := t.Context()
	vc := virtualClient()
	if _, err := lensRoot(ctx, vc, false); err != nil {
		t.Fatal(err)
	}
	for _, a := range vc.Actions() {
		if a.GetVerb() != "get" {
			t.Fatalf("unexpected %s without opt-in", a.GetVerb())
		}
	}
	if options(exampleRelease()).lens {
		t.Fatal("metrics enabled Lens implicitly")
	}
}

func TestLensIgnoresForeignPods(t *testing.T) {
	hr := exampleRelease()
	pod := lensObject("Pod", "other")
	pod.SetNamespace(hr.GetNamespace())
	pod.SetLabels(map[string]string{"app": "vcluster", "release": hr.GetName(), "vcluster.loft.sh/managed-by": "other"})
	pod.Object["status"] = object{"podIP": "192.0.2.4"}
	if _, err := lensSnapshot(t.Context(), virtualClient(pod), hr.GetNamespace(), "http://192.0.2.2:8427", "test"); err == nil {
		t.Fatal("accepted a workload as the control plane")
	}
}
