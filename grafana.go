package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	orgPrefix     = "vCluster / "
	datasourceUID = "tenant-victoriametrics"
)

type (
	grafana struct{ base, user, password string }
	object  = map[string]any
	member  struct {
		UserID      int
		Login, Role string
	}
)

type account struct {
	ID             int
	Login          string
	IsGrafanaAdmin bool
}
type org struct {
	ID   int
	Name string
}

var errNotFound = errors.New("grafana object not found")

const maxConcurrentOrgs = 4

func grafanaTransport() http.RoundTripper {
	if transport, ok := http.DefaultTransport.(*http.Transport); ok {
		tr := transport.Clone()
		tr.MaxIdleConnsPerHost = maxConcurrentOrgs
		return tr
	}
	return http.DefaultTransport
}

var grafanaClient = &http.Client{
	Transport:     grafanaTransport(),
	Timeout:       5 * time.Second,
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

func (g grafana) request(ctx context.Context, orgID int, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		data, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, g.base+path, body)
	if err != nil {
		return err
	}
	req.SetBasicAuth(g.user, g.password)
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if orgID > 0 {
		req.Header.Set("X-Grafana-Org-Id", strconv.Itoa(orgID))
	}
	res, err := grafanaClient.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		// Drain small responses for connection reuse, including expected 404s.
		_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 4<<10))
		_ = res.Body.Close()
	}()
	switch {
	case res.StatusCode == http.StatusNotFound:
		return fmt.Errorf("%s %s: %w", method, path, errNotFound)
	case res.StatusCode/100 != 2:
		return fmt.Errorf("grafana %s %s: %s", method, path, res.Status)
	case out != nil:
		return json.NewDecoder(res.Body).Decode(out)
	default:
		return nil
	}
}

func (g grafana) sync(ctx context.Context, state discovery, gatewayReady bool) error {
	// Platform access must not depend on a successful tenant provisioning pass.
	return errors.Join(g.restrictPlatform(ctx, state.named), g.syncTenants(ctx, state, gatewayReady))
}

func (g grafana) restrictPlatform(ctx context.Context, named map[string]bool) error {
	var platform []member
	if err := g.request(ctx, 0, http.MethodGet, "/orgs/1/users", nil, &platform); err != nil {
		return err
	}
	var errs []error
	for _, m := range platform {
		if m.Role == "Admin" || !named[m.Login] {
			continue
		}
		var user account
		id := strconv.Itoa(m.UserID)
		if err := g.request(ctx, 0, http.MethodGet, "/users/"+id, nil, &user); err != nil {
			errs = append(errs, err)
			continue
		}
		if user.ID != m.UserID || user.Login != m.Login {
			errs = append(errs, fmt.Errorf("platform user %d changed during reconciliation", m.UserID))
			continue
		}
		if user.IsGrafanaAdmin {
			continue
		}
		if err := g.removePlatformMember(ctx, id); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (g grafana) removePlatformMember(ctx context.Context, id string) error {
	// An editor may have been promoted since the bulk listing. Grafana has
	// no conditional DELETE, so keep the role check adjacent to the removal.
	var memberships []struct {
		OrgID int
		Role  string
	}
	if err := g.request(ctx, 0, http.MethodGet, "/users/"+id+"/orgs", nil, &memberships); err != nil {
		return err
	}
	for _, membership := range memberships {
		if membership.OrgID != 1 {
			continue
		}
		switch membership.Role {
		case "Admin":
			return nil
		case "Editor", "Viewer", "None":
			err := g.request(ctx, 0, http.MethodDelete, "/orgs/1/users/"+id, nil, nil)
			if errors.Is(err, errNotFound) {
				return nil
			}
			return err
		default:
			return fmt.Errorf("unrecognized platform role for user %s", id)
		}
	}
	return nil
}

func (g grafana) managedOrgs(ctx context.Context) (map[string]int, error) {
	const pageSize = 1000
	ids := make(map[string]int)
	// Grafana's organization search uses zero-based pages. Finish discovery
	// before making changes so a failed page cannot drive partial cleanup.
	for page := 0; ; page++ {
		var orgs []org
		path := fmt.Sprintf("/orgs?perpage=%d&page=%d", pageSize, page)
		if err := g.request(ctx, 0, http.MethodGet, path, nil, &orgs); err != nil {
			return nil, err
		}
		for _, o := range orgs {
			if name, ok := strings.CutPrefix(o.Name, orgPrefix); ok && validName.MatchString(name) && o.ID > 1 {
				ids[name] = o.ID
			}
		}
		if len(orgs) < pageSize {
			return ids, nil
		}
	}
}

func (g grafana) syncTenants(ctx context.Context, state discovery, gatewayReady bool) error {
	managedOrgs, err := g.managedOrgs(ctx)
	if err != nil {
		return err
	}
	// Keep prune, provisioning and grants ordered within an organization.
	var wg sync.WaitGroup
	slots := make(chan struct{}, maxConcurrentOrgs)
	errs := make([]error, len(state.tenants)+len(managedOrgs))
	next := 0
	schedule := func(id int, t tenant, provision bool) {
		i := next
		next++
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			errs[i] = ctx.Err()
			return
		}
		wg.Go(func() {
			defer func() { <-slots }()
			if err := g.reconcileOrg(ctx, id, t, provision); err != nil {
				errs[i] = fmt.Errorf("%s: %w", t.name, err)
			}
		})
	}
	for _, t := range state.tenants {
		id := managedOrgs[t.name]
		delete(managedOrgs, t.name)
		schedule(id, t, gatewayReady && t.any())
	}
	for name, id := range managedOrgs {
		schedule(id, tenant{name: name}, true)
	}
	wg.Wait()
	return errors.Join(errs[:next]...)
}

func (g grafana) pruneMembers(ctx context.Context, id int, wanted []string) (map[string]member, error) {
	path := fmt.Sprintf("/orgs/%d/users", id)
	var members []member
	if err := g.request(ctx, 0, http.MethodGet, path, nil, &members); err != nil {
		return nil, err
	}
	current := make(map[string]member, len(wanted))
	for _, login := range wanted {
		current[login] = member{}
	}
	var errs []error
	for _, m := range members {
		if _, keep := current[m.Login]; keep {
			current[m.Login] = m
			continue
		}
		if m.Role == "Admin" {
			continue
		}
		err := g.request(ctx, 0, http.MethodDelete, path+"/"+strconv.Itoa(m.UserID), nil, nil)
		if err != nil && !errors.Is(err, errNotFound) {
			errs = append(errs, err)
		}
	}
	return current, errors.Join(errs...)
}

func (g grafana) reconcileOrg(ctx context.Context, id int, t tenant, provision bool) error {
	if id == 0 {
		if !provision {
			return nil
		}
		var created struct{ OrgID int }
		if err := g.request(ctx, 0, http.MethodPost, "/orgs", object{"name": orgPrefix + t.name}, &created); err != nil {
			return err
		}
		id = created.OrgID
	}
	if id <= 1 {
		return fmt.Errorf("invalid Grafana tenant organization %d", id)
	}
	current, err := g.pruneMembers(ctx, id, t.users)
	if err != nil {
		// All managed datasources share the tenant credential. Until membership
		// is verified, even an existing datasource could expose a new signal.
		return errors.Join(err, g.provision(ctx, id, tenant{}))
	}
	if !provision {
		return nil
	}
	if err := g.provision(ctx, id, t); err != nil {
		return err
	}
	var errs []error
	for _, login := range t.users {
		if err := g.grant(ctx, id, login, current[login]); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", login, err))
		}
	}
	// Dashboard conflicts must not block membership changes.
	if t.metrics {
		errs = append(errs, g.seedDashboard(ctx, id))
	}
	return errors.Join(errs...)
}

// A login shared by several tenants must only be created once.
var createAccount sync.Mutex

func (g grafana) grant(ctx context.Context, id int, login string, m member) error {
	if m.Role == "Editor" || m.Role == "Admin" {
		return nil
	}
	path := fmt.Sprintf("/orgs/%d/users", id)
	if m.UserID == 0 {
		createAccount.Lock()
		defer createAccount.Unlock()
		var user account
		err := g.request(ctx, 0, http.MethodGet, "/users/lookup?loginOrEmail="+login, nil, &user)
		switch {
		case errors.Is(err, errNotFound):
			// Create the first membership directly in the tenant to avoid a platform grant.
			err = g.request(ctx, 0, http.MethodPost, "/admin/users", object{
				"login": login, "name": login, "email": login + "@vcluster.invalid",
				"password": rand.Text(), "OrgId": id,
			}, &user)
			if err != nil {
				return err
			}
			if user.ID <= 0 {
				return errors.New("invalid new Grafana user ID")
			}
			m.UserID = user.ID
		case err != nil:
			return err
		case user.Login != login || user.ID <= 0:
			return errors.New("grafana login mismatch")
		default:
			return g.request(ctx, 0, http.MethodPost, path, object{"loginOrEmail": login, "role": "Editor"}, nil)
		}
	}
	return g.request(ctx, 0, http.MethodPatch, path+"/"+strconv.Itoa(m.UserID), object{"role": "Editor"}, nil)
}

type source struct {
	uid, name, kind, suffix string
	enabled                 bool
}

func (g grafana) provision(ctx context.Context, id int, t tenant) error {
	sources := []source{
		{uid: datasourceUID, name: "VictoriaMetrics", kind: "prometheus", enabled: t.metrics},
		{uid: "tenant-victorialogs", name: "VictoriaLogs", kind: "victoriametrics-logs-datasource", enabled: t.logs},
		{uid: "tenant-victoriatraces", name: "VictoriaTraces", kind: "jaeger", suffix: "/select/jaeger", enabled: t.traces},
	}
	// A single list can rule out absent, disabled sources. The list omits
	// credential fields, so enabled sources still need their individual GET.
	var present map[string]bool
	enabled := 0
	for _, src := range sources {
		if src.enabled {
			enabled++
		}
	}
	if enabled <= 1 {
		var rows []struct{ UID string }
		if err := g.request(ctx, id, http.MethodGet, "/datasources", nil, &rows); err == nil && rows != nil && len(rows) < len(sources) {
			present = make(map[string]bool, len(rows))
			for _, row := range rows {
				present[row.UID] = true
			}
		}
	}
	first := true
	var errs []error
	for _, src := range sources {
		if !src.enabled && present != nil && !present[src.uid] {
			continue
		}
		if err := g.syncSource(ctx, id, t, src, first && src.enabled); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", src.name, err))
		}
		if src.enabled {
			first = false
		}
	}
	return errors.Join(errs...)
}

func (g grafana) seedDashboard(ctx context.Context, id int) error {
	err := g.request(ctx, id, http.MethodHead, "/dashboards/uid/vcluster-workloads", nil, nil)
	if !errors.Is(err, errNotFound) {
		return err
	}
	return g.request(ctx, id, http.MethodPost, "/dashboards/db", object{"dashboard": dashboard(), "overwrite": false}, nil)
}

func (g grafana) syncSource(ctx context.Context, id int, t tenant, src source, isDefault bool) error {
	path := "/datasources/uid/" + src.uid
	endpoint := "http://" + gateway + ":8427" + src.suffix
	var ds struct {
		URL, BasicAuthUser, Type, Access string
		BasicAuth, IsDefault             bool
		JSONData                         struct{ Registration, ManagedBy, HTTPMethod string }
		SecureJSONFields                 struct{ BasicAuthPassword bool }
	}
	err := g.request(ctx, id, http.MethodGet, path, nil, &ds)
	method, target := http.MethodPut, path
	switch {
	case errors.Is(err, errNotFound):
		if !src.enabled {
			return nil
		}
		method, target = http.MethodPost, "/datasources"
	case err != nil:
		return err
	case ds.JSONData.ManagedBy != pluginName:
		if !src.enabled {
			return nil
		}
		return errors.New("reserved UID belongs to an unmanaged datasource")
	case !src.enabled:
		return g.request(ctx, id, http.MethodDelete, path, nil, nil)
	default:
		methodMatches := src.kind != "prometheus" || ds.JSONData.HTTPMethod == http.MethodPost
		sourceMatches := ds.URL == endpoint && ds.Type == src.kind && ds.IsDefault == isDefault &&
			ds.Access == "proxy" && methodMatches
		credentialsMatch := ds.BasicAuth && ds.BasicAuthUser == t.name &&
			ds.SecureJSONFields.BasicAuthPassword && ds.JSONData.Registration == t.version
		if sourceMatches && credentialsMatch {
			return nil
		}
	}
	settings := object{"registration": t.version, "managedBy": pluginName}
	if src.kind == "prometheus" {
		settings["timeInterval"] = "30s"
		settings["httpMethod"] = http.MethodPost
	}
	return g.request(ctx, id, method, target, object{
		"name": src.name, "uid": src.uid, "type": src.kind, "access": "proxy",
		"url": endpoint, "isDefault": isDefault, "basicAuth": true, "basicAuthUser": t.name,
		"secureJsonData": object{"basicAuthPassword": t.cred.read}, "jsonData": settings,
	}, nil)
}

func dashboard() object {
	panels := []object{}
	for i, p := range []struct{ title, expr, unit string }{
		{"CPU by pod", `sum by (pod) (rate(container_cpu_usage_seconds_total{container!="",container!="POD"}[$__rate_interval]))`, "cores"},
		{"Working set by pod", `sum by (pod) (container_memory_working_set_bytes{container!="",container!="POD"})`, "bytes"},
		{"Container restarts", `sum by (pod) (kube_pod_container_status_restarts_total)`, "short"},
		{"Persistent volume usage", `max by (persistentvolumeclaim) (kubelet_volume_stats_used_bytes)`, "bytes"},
	} {
		panels = append(panels, object{
			"id": i + 1, "type": "timeseries", "title": p.title,
			"gridPos":     object{"x": 12 * (i % 2), "y": 9 * (i / 2), "w": 12, "h": 9},
			"datasource":  object{"type": "prometheus", "uid": datasourceUID},
			"targets":     []object{{"refId": "A", "expr": p.expr}},
			"fieldConfig": object{"defaults": object{"unit": p.unit}},
		})
	}
	return object{"uid": "vcluster-workloads", "title": "vCluster workloads", "schemaVersion": 39, "panels": panels}
}
