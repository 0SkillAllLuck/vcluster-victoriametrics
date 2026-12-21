package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/url"
	"os"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/dynamic"
)

type tenant struct {
	signals
	releaseUID string
	cred       credentials
	name       string
	users      []string
	version    string
}

type discovery struct {
	named   map[string]bool
	tenants []tenant
}

func discover(ctx context.Context, host dynamic.Interface) (discovery, error) {
	list, err := host.Resource(releases).List(ctx, metav1.ListOptions{LabelSelector: "app.kubernetes.io/part-of=vcluster"})
	if err != nil {
		return discovery{}, err
	}
	result := discovery{named: make(map[string]bool)}
	for _, hr := range list.Items {
		opts := options(&hr)
		if !isTenant(&hr) || !opts.any() {
			continue
		}

		// The host release determines who loses platform access. A valid
		// registration is required only for granting tenant access.
		users := logins(&hr)
		for _, login := range users {
			result.named[login] = true
		}
		sec, err := host.Resource(secrets).Namespace(hr.GetNamespace()).Get(ctx, secretName, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			// Keep declared members for revocations, but withhold routes and grants.
			log.Printf("%s: %v", hr.GetName(), secretError("get registration", err))
			result.tenants = append(result.tenants, tenant{name: hr.GetName(), users: users})
			continue
		}
		cred, err := ownedCredentials(&hr, sec)
		if err != nil {
			log.Printf("%s: %v", hr.GetName(), err)
			continue
		}
		result.tenants = append(result.tenants, tenant{
			name: hr.GetName(), users: users, signals: opts,
			cred: cred, version: sec.GetResourceVersion(), releaseUID: string(hr.GetUID()),
		})
	}
	return result, nil
}

const requestLimit = 8

const tracePath = "/insert/opentelemetry/v1/traces"

func writerLogin(name string) string { return "otlp_" + name }

// VictoriaTraces uses two uint32 headers. Never assign the default account.
// The host release UID survives password rotation and changes on recreation.
func traceHeaders(uid string) [2]string {
	sum := sha256.Sum256([]byte(uid))
	account := binary.BigEndian.Uint32(sum[:4])
	if account == 0 {
		account = 1
	}
	project := binary.BigEndian.Uint32(sum[4:8])
	return [2]string{fmt.Sprintf("AccountID: %d", account), fmt.Sprintf("ProjectID: %d", project)}
}

type gatewayRoute struct {
	Headers []string `json:"headers,omitempty"`
	Paths   []string `json:"src_paths"`
	Prefix  string   `json:"url_prefix"`
}
type gatewayUser struct {
	Limit    int            `json:"max_concurrent_requests"`
	Password string         `json:"password"`
	Routes   []gatewayRoute `json:"url_map"`
	Username string         `json:"username"`
}

func authConfig(tenants []tenant) ([]byte, error) {
	users := make([]gatewayUser, 0, len(tenants))
	traceOwners := map[[2]string]string{}
	for _, t := range tenants {
		if !t.any() {
			continue
		}
		routes := make([]gatewayRoute, 0, 3)
		if t.metrics {
			// Reserve both filter spellings on pre-1.158 backends.
			routes = append(routes, gatewayRoute{
				Paths:  []string{"/api/v1/(query|query_range|series|labels|label/[a-zA-Z_][a-zA-Z0-9_]*/values)"},
				Prefix: "http://vmselect-metrics:8481/select/0/prometheus/?extra_label=host_tenant=" + t.name + "&extra_filters=&extra_filters[]=",
			})
		}
		if t.logs {
			// Scope the immutable Kubernetes stream metadata, not message fields.
			filter := url.QueryEscape(`{"kubernetes.pod_namespace":"` + prefix + t.name + `"}`)
			routes = append(routes, gatewayRoute{
				Paths:   []string{"/select/logsql/(query|tail|stats_query|stats_query_range|hits|field_names|field_values|streams|stream_field_names|stream_field_values)"},
				Prefix:  "http://vlselect-logs:9471/?extra_stream_filters=" + filter,
				Headers: []string{"AccountID: 0", "ProjectID: 0"},
			})
		}
		if t.traces {
			headers := traceHeaders(t.releaseUID)
			if previous, exists := traceOwners[headers]; exists {
				return nil, fmt.Errorf("invalid trace scope for %s (already assigned to %s)", t.name, previous)
			}
			traceOwners[headers] = t.name
			routes = append(routes, gatewayRoute{
				Paths:   []string{"/select/jaeger/api/(services|services/[^/]+/operations|traces|traces/[0-9a-fA-F]{16,32}|dependencies)"},
				Prefix:  "http://vtsingle-traces:10428/",
				Headers: headers[:],
			})
			if t.traceIngest && t.cred.write != "" {
				users = append(users, gatewayUser{
					Username: writerLogin(t.name), Password: t.cred.write, Limit: requestLimit,
					Routes: []gatewayRoute{{Paths: []string{tracePath}, Prefix: "http://vtsingle-traces:10428/", Headers: headers[:]}},
				})
			}
		}
		users = append(users, gatewayUser{Username: t.name, Password: t.cred.read, Limit: requestLimit, Routes: routes})
	}
	return json.Marshal(object{"users": users})
}

func writeAuth(path string, tenants []tenant) error {
	b, configErr := authConfig(tenants)
	if configErr != nil {
		// Drop all routes on an ambiguous scope instead of leaving stale access active.
		b = []byte(`{"users":[]}`)
	}

	if err := os.WriteFile(path+".tmp", b, 0o600); err != nil {
		return errors.Join(configErr, err)
	}
	return errors.Join(configErr, os.Rename(path+".tmp", path))
}

func runHost(ctx context.Context, host dynamic.Interface) {
	g := grafana{base: "http://grafana/api", user: os.Getenv("GRAFANA_USER"), password: os.Getenv("GRAFANA_PASSWORD")}
	if g.user == "" || g.password == "" {
		log.Fatal("missing Grafana administrator credentials")
	}
	loop(ctx, func(ctx context.Context) error {
		return reconcileHost(ctx, host, g, "/auth/config.json")
	})
}

func reconcileHost(ctx context.Context, host dynamic.Interface, g grafana, path string) error {
	// Credential revocation must not depend on Grafana availability.
	state, err := discover(ctx, host)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	// A failed list authorizes no routes, but cannot prove an organization was deleted.
	writeErr := writeAuth(path, state.tenants)
	if err != nil {
		return errors.Join(fmt.Errorf("discover releases: %w", err), writeErr)
	}
	if writeErr != nil {
		writeErr = fmt.Errorf("write vmauth config: %w", writeErr)
	}
	return errors.Join(writeErr, g.sync(ctx, state, writeErr == nil))
}
