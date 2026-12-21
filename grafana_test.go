package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic/fake"
	ktesting "k8s.io/client-go/testing"
)

func TestAdminRetention(t *testing.T) {
	for _, tt := range []struct {
		name, role, orgs             string
		serverAdmin, remove, wantErr bool
	}{
		{name: "editor", role: "Editor", orgs: `[{"orgId":2,"role":"Admin"},{"orgId":1,"role":"Editor"}]`, remove: true},
		{name: "viewer", role: "Viewer", orgs: `[{"orgId":1,"role":"Viewer"}]`, remove: true},
		{name: "platform admin", role: "Admin"},
		{name: "server admin", role: "Editor", serverAdmin: true},
		{name: "promoted after listing", role: "Editor", orgs: `[{"orgId":1,"role":"Admin"}]`},
		{name: "already removed", role: "Editor", orgs: `[{"orgId":2,"role":"Editor"}]`},
		{name: "role lookup failed", role: "Editor", wantErr: true},
		{name: "missing role", role: "Editor", orgs: `[{"orgId":1}]`, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			removed := false
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var result string
				switch r.Method + " " + r.URL.Path {
				case "GET /orgs/1/users":
					result = fmt.Sprintf(`[{"userId":3,"login":"bob","role":%q},{"userId":4,"login":"other","role":"Editor"}]`, tt.role)
				case "GET /users/3":
					result = fmt.Sprintf(`{"id":3,"login":"bob","isGrafanaAdmin":%t}`, tt.serverAdmin)
				case "GET /users/3/orgs":
					if tt.orgs == "" {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					result = tt.orgs
				case "DELETE /orgs/1/users/3":
					removed = true
				default:
					t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
				}
				if _, err := io.WriteString(w, result); err != nil {
					t.Error(err)
				}
			}))
			g := grafana{base: srv.URL}
			err := g.restrictPlatform(t.Context(), map[string]bool{"bob": true})
			srv.Close()
			if (err != nil) != tt.wantErr || removed != tt.remove {
				t.Fatalf("removed=%t, err=%v, want removed=%t, error=%t", removed, err, tt.remove, tt.wantErr)
			}
		})
	}
}

// This test changes real memberships. Point it only at disposable Grafana instances.
func TestGrafanaIntegration(t *testing.T) {
	port := os.Getenv("TEST_GRAFANA_PORT")
	if port == "" {
		t.Skip("requires a disposable Grafana")
	}
	g := grafana{base: "http://127.0.0.1:" + port + "/api", user: "admin", password: os.Getenv("TEST_GRAFANA_PASSWORD")}
	ctx := t.Context()
	a := tenant{metrics: true, name: "a", cred: credentials{read: "test-a"}, version: "123", users: []string{"demo-one", "demo-two"}}
	b := tenant{metrics: true, name: "b", cred: credentials{read: "test-b"}, version: "124", users: []string{"demo-one"}}
	sync := func(ts ...tenant) {
		t.Helper()
		if err := g.sync(ctx, discovery{tenants: ts, named: map[string]bool{"demo-one": true, "demo-two": true}}, true); err != nil {
			t.Fatal(err)
		}
	}
	check := func(login string, want ...string) {
		t.Helper()
		var user account
		if err := g.request(ctx, 0, "GET", "/users/lookup?loginOrEmail="+login, nil, &user); err != nil {
			t.Fatal(err)
		}
		var orgs []struct{ Name, Role string }
		if err := g.request(ctx, 0, "GET", fmt.Sprintf("/users/%d/orgs", user.ID), nil, &orgs); err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, o := range orgs {
			got = append(got, o.Name+" "+o.Role)
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Fatalf("%s got %v, want %v", login, got, want)
		}
	}
	sync(a, b)
	if os.Getenv("TEST_SIGNALS") == "true" {
		assertSources := sourceCheck(t, g)
		a.signals = signals{logs: true}
		sync(a, b)
		assertSources("tenant-victorialogs")
		a.signals = signals{traces: true}
		sync(a, b)
		assertSources("tenant-victoriatraces")
		a.signals = signals{metrics: true, logs: true, traces: true}
		sync(a, b)
		assertSources("tenant-victorialogs", "tenant-victoriametrics", "tenant-victoriatraces")
	}
	if err := g.request(ctx, 0, "POST", "/orgs/1/users", object{"loginOrEmail": "demo-one", "role": "Editor"}, nil); err != nil {
		t.Fatal(err)
	}
	sync(a, b)
	check("demo-one", "vCluster / a Editor", "vCluster / b Editor")
	check("demo-two", "vCluster / a Editor")
	a.users = []string{"demo-two"}
	sync(a, b)
	check("demo-one", "vCluster / b Editor")
	sync(a)
	check("demo-one")
	check("demo-two", "vCluster / a Editor")
}

func sourceCheck(t *testing.T, g grafana) func(...string) {
	t.Helper()
	ctx := t.Context()
	ids, err := g.managedOrgs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	id := ids["a"]
	if id <= 1 {
		t.Fatal("tenant organization missing")
	}
	return func(want ...string) {
		t.Helper()
		var sources []struct{ UID string }
		if err := g.request(ctx, id, "GET", "/datasources", nil, &sources); err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, s := range sources {
			got = append(got, s.UID)
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
}

func TestCleanupSurvivesUnrelatedErrors(t *testing.T) {
	for _, failure := range []string{"invalid org", "platform unavailable"} {
		t.Run(failure, func(t *testing.T) {
			revoked, formerRemoved := false, false
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var result string
				switch r.Method + " " + r.URL.Path {
				case "GET /orgs":
					result = `[{"id":2,"name":"vCluster / gone"},{"id":3,"name":"vCluster / unavailable"}]`
				case "GET /orgs/1/users":
					if failure == "platform unavailable" {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					result = "[]"
				case "POST /orgs":
					result = `{"orgId":1}`
				case "GET /orgs/2/users":
					result = `[{"userId":3,"login":"former","role":"Editor"}]`
				case "DELETE /orgs/2/users/3":
					revoked = true
				case "GET /orgs/3/users":
					result = `[{"userId":4,"login":"current","role":"Editor"},{"userId":5,"login":"former","role":"Editor"}]`
				case "DELETE /orgs/3/users/5":
					formerRemoved = true
				case "DELETE /orgs/3/users/4":
					t.Error("removed a current member")
				case "GET /users/lookup", "POST /orgs/3/users":
					t.Error("granted access without registration")
				default:
					http.NotFound(w, r)
					return
				}
				if _, err := io.WriteString(w, result); err != nil {
					t.Error(err)
				}
			}))
			g := grafana{base: srv.URL}
			state := discovery{tenants: []tenant{{name: "unavailable", users: []string{"current", "new-user"}}}}
			if failure == "invalid org" {
				state.tenants = append(state.tenants, tenant{name: "new", metrics: true})
			}
			err := g.sync(t.Context(), state, true)
			srv.Close()
			if !formerRemoved {
				t.Error("former editor retained access to pending org")
			}
			if err == nil || !revoked {
				t.Errorf("error=%v revoked=%v", err, revoked)
			}
		})
	}
}

func TestRevokeFailureAllowsOnlyCleanup(t *testing.T) {
	const metrics = "/datasources/uid/" + datasourceUID
	cleaned := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var response string
		switch r.Method + " " + r.URL.Path {
		case "GET /orgs/2/users":
			response = `[{"login":"former","role":"Editor","userId":4}]`
		case "DELETE /orgs/2/users/4":
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		case "GET /datasources":
			response = `[{"uid":"tenant-victoriametrics"},{"uid":"tenant-victoriatraces"}]`
		case "GET " + metrics:
			response = `{"jsonData":{"managedBy":"vcluster-victoriametrics"}}`
		case "DELETE " + metrics:
			cleaned = true
		case "GET /datasources/uid/tenant-victoriatraces":
			response = `{"jsonData":{}}`

		default:
			t.Errorf("unexpected request after revocation failure: %s %s", r.Method, r.URL.Path)
			return
		}
		if _, err := io.WriteString(w, response); err != nil {
			t.Error(err)
		}
	}))
	g := grafana{base: srv.URL}
	err := g.reconcileOrg(t.Context(), 2, tenant{name: "a", metrics: true, logs: true}, true)
	srv.Close()
	if err == nil || !cleaned {
		t.Errorf("revocation error=%v, removed managed datasource=%v", err, cleaned)
	}
}

func TestProvisionFailureStillRemovesPlatform(t *testing.T) {
	removed := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var result string
		switch r.Method + " " + r.URL.Path {
		case "GET /orgs":
			result = `[{"id":2,"name":"vCluster / a"}]`
		case "GET /orgs/1/users", "GET /orgs/2/users":
			result = `[{"login":"bob","userId":3,"role":"Editor"}]`
		case "GET /users/3":
			result = `{"login":"bob","id":3}`
		case "GET /users/3/orgs":
			result = `[{"orgId":1,"role":"Editor"}]`
		case "DELETE /orgs/1/users/3":
			removed = true
		case "GET /datasources/uid/tenant-victorialogs":
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			http.NotFound(w, r)
			return
		}
		if _, err := io.WriteString(w, result); err != nil {
			t.Error(err)
		}
	}))
	g := grafana{base: srv.URL}
	err := g.sync(t.Context(), discovery{
		named:   map[string]bool{"bob": true},
		tenants: []tenant{{name: "a", users: []string{"bob"}, logs: true}},
	}, true)
	srv.Close()
	if err == nil || !removed {
		t.Errorf("provision error=%v, removed platform=%v", err, removed)
	}
}

func TestManagedOrgsPagination(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var rows []org
		switch r.URL.Query().Get("page") {
		case "0":
			rows = make([]org, 1000)
			rows[0] = org{ID: 2, Name: orgPrefix + "first"}
		case "1":
			rows = []org{{ID: 1002, Name: orgPrefix + "last"}}
		default:
			t.Errorf("unexpected request %s", r.URL)
			http.NotFound(w, r)
			return
		}
		if err := json.NewEncoder(w).Encode(rows); err != nil {
			t.Error(err)
		}
	}))
	defer srv.Close()
	g := grafana{base: srv.URL}
	ids, err := g.managedOrgs(t.Context())
	if err != nil || len(ids) != 2 || ids["first"] != 2 || ids["last"] != 1002 {
		t.Fatalf("orgs=%v error=%v", ids, err)
	}
}

func TestGatewayFailureStillRevokesAccess(t *testing.T) {
	for _, readFailure := range []bool{false, true} {
		t.Run(fmt.Sprintf("secretReadFailure=%t", readFailure), func(t *testing.T) {
			hr := exampleRelease()
			host := fake.NewSimpleDynamicClient(runtime.NewScheme(), hr)
			if _, err := registration(t.Context(), host, hr, options(hr)); err != nil {
				t.Fatal(err)
			}
			if readFailure {
				host.PrependReactor("get", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
					return true, nil, errors.New("unavailable")
				})
			}
			platformRemoved, tenantRemoved := false, false
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var result string
				switch r.Method + " " + r.URL.Path {
				case "GET /orgs/1/users":
					result = `[{"login":"bob","userId":3,"role":"Editor"}]`
				case "GET /users/3":
					result = `{"login":"bob","id":3}`
				case "GET /users/3/orgs":
					result = `[{"orgId":1,"role":"Editor"}]`
				case "DELETE /orgs/1/users/3":
					platformRemoved = true
				case "GET /orgs":
					result = `[{"id":2,"name":"vCluster / team-a"}]`
				case "GET /orgs/2/users":
					result = `[{"login":"former","userId":4,"role":"Editor"},{"login":"bob","userId":3,"role":"Editor"}]`
				case "DELETE /orgs/2/users/4":
					tenantRemoved = true
				default:
					t.Errorf("unexpected request without gateway config: %s %s", r.Method, r.URL.Path)
				}
				if _, err := io.WriteString(w, result); err != nil {
					t.Error(err)
				}
			}))
			g := grafana{base: srv.URL}
			err := reconcileHost(t.Context(), host, g, filepath.Join(t.TempDir(), "missing", "config.json"))
			srv.Close()
			if !errors.Is(err, os.ErrNotExist) || !platformRemoved || !tenantRemoved {
				t.Fatalf("gateway error=%v, removed platform=%v, removed tenant=%v", err, platformRemoved, tenantRemoved)
			}
		})
	}
}

func TestDashboardConflictDoesNotBlockGrant(t *testing.T) {
	granted := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body string
		switch r.Method + " " + r.URL.Path {
		case "GET /orgs/2/users":
			body = `[{"login":"bob","userId":3,"role":"Viewer"},{"login":"former","userId":4,"role":"Editor"}]`
		case "DELETE /orgs/2/users/4", "HEAD /dashboards/uid/vcluster-workloads":
			http.NotFound(w, r)
			return
		case "GET /datasources":
			body = `[]`
		case "GET /datasources/uid/tenant-victoriametrics":
			http.NotFound(w, r)
			return
		case "POST /datasources":
		case "PATCH /orgs/2/users/3":
			granted = true
		case "POST /dashboards/db":
			w.WriteHeader(http.StatusPreconditionFailed)
			return
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		if _, err := io.WriteString(w, body); err != nil {
			t.Error(err)
		}
	}))
	g := grafana{base: srv.URL}
	err := g.reconcileOrg(t.Context(), 2, tenant{name: "test", users: []string{"bob"}, metrics: true}, true)
	srv.Close()
	if !granted || err == nil || !strings.Contains(err.Error(), "412") {
		t.Fatalf("grant=%v conflict=%v", granted, err)
	}
}

func TestManagedSourceDrift(t *testing.T) {
	for _, tt := range []struct {
		access, method string
		wantUpdate     bool
	}{
		{"proxy", http.MethodPost, false},
		{"direct", http.MethodPost, true},
		{"proxy", http.MethodGet, true},
	} {
		t.Run(tt.access+"/"+tt.method, func(t *testing.T) {
			updated := false
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.Method {
				case http.MethodGet:
					err := json.NewEncoder(w).Encode(object{
						"type": "prometheus", "access": tt.access, "isDefault": true,
						"url": "http://" + gateway + ":8427", "basicAuth": true, "basicAuthUser": "a",
						"secureJsonFields": object{"basicAuthPassword": true},
						"jsonData":         object{"registration": "1", "managedBy": pluginName, "httpMethod": tt.method},
					})
					if err != nil {
						t.Error(err)
					}
				case http.MethodPut:
					var ds struct {
						Access   string
						JSONData struct{ HTTPMethod string }
					}
					if err := json.NewDecoder(r.Body).Decode(&ds); err != nil {
						t.Error(err)
					}
					updated = ds.Access == "proxy" && ds.JSONData.HTTPMethod == http.MethodPost
				default:
					t.Errorf("unexpected %s", r.Method)
				}
			}))
			g := grafana{base: srv.URL}
			src := source{uid: datasourceUID, kind: "prometheus", enabled: true}
			err := g.syncSource(t.Context(), 2, tenant{name: "a", version: "1"}, src, true)
			srv.Close()
			if err != nil || updated != tt.wantUpdate {
				t.Fatalf("updated=%t error=%v", updated, err)
			}
		})
	}
}
