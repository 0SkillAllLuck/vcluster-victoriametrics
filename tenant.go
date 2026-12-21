package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"maps"
	"net"
	"regexp"
	"slices"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
)

const (
	pluginName   = "vcluster-victoriametrics"
	writerSecret = "victoriatraces-write"
	writerOptIn  = "0skillallluck.github.io/trace-ingest"
	prefix       = "vcluster-tenant-"
	gateway      = "tenant-metrics.observability-system.svc.cluster.local"
	secretName   = "victoriametrics-read"
	managed      = "0skillallluck.github.io/vcluster-victoriametrics"
	optIn        = "0skillallluck.github.io/observability-read"
)

var (
	releases      = schema.GroupVersionResource{Group: "helm.toolkit.fluxcd.io", Version: "v2", Resource: "helmreleases"}
	secrets       = schema.GroupVersionResource{Version: "v1", Resource: "secrets"}
	namespaces    = schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}
	validPassword = regexp.MustCompile("^[A-Z2-7]{26,128}$")
	validName     = regexp.MustCompile("^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")
)

type signals struct{ metrics, logs, traces, traceIngest, lens bool }

// Only literal true in the host release grants access. A missing or malformed flag fails closed.
func options(hr *unstructured.Unstructured) signals {
	enabled := func(key string) bool {
		value, _, _ := unstructured.NestedBool(hr.Object, "spec", "values", "plugins", pluginName, "config", key)
		return value
	}
	traces := enabled("traces")
	return signals{
		metrics:     enabled("metrics"),
		lens:        enabled("metrics") && enabled("lens"),
		logs:        enabled("logs"),
		traces:      traces,
		traceIngest: traces && enabled("traceIngest"),
	}
}

func (s signals) any() bool { return s.metrics || s.logs || s.traces }

func isTenant(hr *unstructured.Unstructured) bool {
	name := hr.GetName()
	image, _, _ := unstructured.NestedString(hr.Object, "spec", "values", "plugins", pluginName, "image")
	chart, _, _ := unstructured.NestedString(hr.Object, "spec", "chart", "spec", "chart")
	repo, _, _ := unstructured.NestedString(hr.Object, "spec", "chart", "spec", "sourceRef", "name")
	sourceNS, _, _ := unstructured.NestedString(hr.Object, "spec", "chart", "spec", "sourceRef", "namespace")
	return image != "" && validName.MatchString(name) && hr.GetNamespace() == prefix+name && hr.GetUID() != "" &&
		hr.GetDeletionTimestamp() == nil && hr.GetLabels()["app.kubernetes.io/part-of"] == "vcluster" &&
		chart == "vcluster" && repo == "vcluster" && sourceNS == "flux-system"
}

// The host release is authoritative. Virtual service accounts and exported
// kubeconfigs are never enumerated. Machine credentials have different names.
func logins(hr *unstructured.Unstructured) []string {
	rawEntries, _, _ := unstructured.NestedFieldNoCopy(hr.Object, "spec", "values", "exportKubeConfig", "additionalSecrets")
	entries, _ := rawEntries.([]any)
	users := make([]string, 0, len(entries))
	for _, raw := range entries {
		entry, _ := raw.(map[string]any)
		name, _, _ := unstructured.NestedString(entry, "serviceAccount", "name")
		ns, _, _ := unstructured.NestedString(entry, "serviceAccount", "namespace")
		eligible := ns == "kube-system" && name != "flux-reconciler" && validName.MatchString(name)
		contextName := hr.GetName() + "-" + name
		matchesExport := entry["name"] == "vc-"+contextName && entry["context"] == contextName
		if eligible && matchesExport {
			users = append(users, name)
		}
	}
	slices.Sort(users)
	return slices.Compact(users)
}

func encode(value string) string { return base64.StdEncoding.EncodeToString([]byte(value)) }

type credentials struct{ read, write string }

// An admission response can repeat the submitted Secret. Log only the status code.
func secretError(operation string, err error) error {
	if err == nil {
		return nil
	}
	if status, ok := errors.AsType[*apierrors.StatusError](err); ok {
		return fmt.Errorf("%s secret failed (HTTP %d)", operation, status.Status().Code)
	}
	return fmt.Errorf("%s secret failed", operation)
}

func registration(ctx context.Context, host dynamic.Interface, hr *unstructured.Unstructured, opts signals) (credentials, error) {
	client := host.Resource(secrets).Namespace(hr.GetNamespace())
	sec, err := client.Get(ctx, secretName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		if !opts.any() {
			return credentials{}, nil
		}
		data := object{"password": encode(rand.Text())}
		if opts.traceIngest {
			data["tracePassword"] = encode(rand.Text())
		}
		sec = &unstructured.Unstructured{Object: object{"apiVersion": "v1", "kind": "Secret", "data": data}}
		sec.SetName(secretName)
		sec.SetLabels(map[string]string{managed: "true"})
		sec.SetOwnerReferences([]metav1.OwnerReference{{
			APIVersion: hr.GetAPIVersion(), Kind: "HelmRelease", Name: hr.GetName(), UID: hr.GetUID(),
		}})
		sec, err = client.Create(ctx, sec, metav1.CreateOptions{})
	}
	if err != nil {
		return credentials{}, secretError("register host", err)
	}
	cred, err := ownedCredentials(hr, sec)
	if err != nil {
		return credentials{}, err
	}
	if !opts.any() {
		// Deleting the owned registration prevents old passwords from working after re-enrollment.
		return credentials{}, deleteSecret(ctx, client, sec)
	}
	if opts.traceIngest == (cred.write != "") {
		return cred, nil
	}
	if opts.traceIngest {
		cred.write = rand.Text()
		if err := unstructured.SetNestedField(sec.Object, encode(cred.write), "data", "tracePassword"); err != nil {
			return credentials{}, err
		}
	} else {
		cred.write = ""
		unstructured.RemoveNestedField(sec.Object, "data", "tracePassword")
	}
	if _, err = client.Update(ctx, sec, metav1.UpdateOptions{}); err != nil {
		return credentials{}, secretError("update host", err)
	}
	return cred, nil
}

func ownedCredentials(hr, sec *unstructured.Unstructured) (credentials, error) {
	owners := sec.GetOwnerReferences()
	raw, _, _ := unstructured.NestedString(sec.Object, "data", "password")
	pass, err := base64.StdEncoding.DecodeString(raw)
	owned := sec.GetLabels()[managed] == "true" && len(owners) == 1 && owners[0].UID == hr.GetUID()
	if !owned || sec.GetDeletionTimestamp() != nil || err != nil || !validPassword.Match(pass) {
		return credentials{}, errors.New("invalid or stale plugin registration")
	}
	cred := credentials{read: string(pass)}
	if raw, ok, _ := unstructured.NestedString(sec.Object, "data", "tracePassword"); ok {
		write, err := base64.StdEncoding.DecodeString(raw)
		if err != nil || !validPassword.Match(write) || string(write) == cred.read {
			return credentials{}, errors.New("invalid trace writer credential")
		}
		cred.write = string(write)
	}
	return cred, nil
}

func syncTenant(ctx context.Context, host, virtual dynamic.Interface, ns string) error {
	name, ok := strings.CutPrefix(ns, prefix)
	if !ok || !validName.MatchString(name) {
		return fmt.Errorf("invalid host namespace %q", ns)
	}
	hr, err := host.Resource(releases).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) || (err == nil && !isTenant(hr)) {
		_, cleanup := lensRoot(ctx, virtual, false)
		return errors.Join(errors.New("unrecognized host release"), cleanup, publish(ctx, virtual, nil, nil))
	}
	if err != nil {
		// Namespace opt-outs remain authoritative while release settings are unknown.
		return errors.Join(errors.New("host release unavailable"), syncCopies(ctx, virtual, nil, nil, signals{metrics: true, traceIngest: true}))
	}
	opts := options(hr)
	var cleanup error
	if !opts.lens {
		_, cleanup = lensRoot(ctx, virtual, false)
	}
	cred, err := registration(ctx, host, hr, opts)
	if !opts.any() {
		return errors.Join(cleanup, err, publish(ctx, virtual, nil, nil))
	}
	if err != nil {
		return errors.Join(cleanup, err, syncCopies(ctx, virtual, nil, nil, opts))
	}
	// The virtual DNS server cannot resolve host-only services.
	lookup, cancel := context.WithTimeout(ctx, 10*time.Second)
	ips, err := net.DefaultResolver.LookupHost(lookup, gateway+".")
	cancel()
	if err != nil || len(ips) == 0 {
		return errors.Join(cleanup, errors.New("query gateway unavailable"), syncCopies(ctx, virtual, nil, nil, opts))
	}
	base := "http://" + net.JoinHostPort(ips[0], "8427")
	read, write := workloadData(name, base, opts, cred)
	err = publish(ctx, virtual, read, write)
	if !opts.lens {
		return errors.Join(err, cleanup)
	}
	image, _, _ := unstructured.NestedString(hr.Object, "spec", "values", "plugins", pluginName, "image")
	return errors.Join(err, syncLens(ctx, host, virtual, ns, image, base, cred.read))
}

func workloadData(name, base string, opts signals, cred credentials) (map[string]string, map[string]string) {
	read := map[string]string{"username": encode(name), "password": encode(cred.read)}
	if opts.metrics {
		read["url"] = encode(base)
	}
	if opts.logs {
		read["logs-url"] = encode(base + "/select/logsql")
	}
	if opts.traces {
		read["traces-url"] = encode(base + "/select/jaeger")
	}
	if !opts.traceIngest {
		return read, nil
	}
	return read, map[string]string{"username": encode(writerLogin(name)), "password": encode(cred.write), "url": encode(base + tracePath)}
}

func publish(ctx context.Context, virtual dynamic.Interface, data, write map[string]string) error {
	return syncCopies(ctx, virtual, data, write, signals{})
}

// On an upstream error leave eligible copies alone, but still remove opted-out copies.
func syncCopies(ctx context.Context, virtual dynamic.Interface, data, write map[string]string, keep signals) error {
	list, err := virtual.Resource(namespaces).List(ctx, metav1.ListOptions{})
	if err != nil {
		return err
	}
	// Only the virtual client lists Secrets. Both names are checked even
	// after opt-out so stale credentials can be removed without 2 GETs per namespace.
	var errs []error
	for _, key := range []string{secretName, writerSecret} {
		existing, listErr := virtual.Resource(secrets).List(ctx, metav1.ListOptions{
			FieldSelector: "metadata.name=" + key, LabelSelector: managed + "=true",
		})
		byNamespace := make(map[string]*unstructured.Unstructured)
		if listErr == nil {
			for i := range existing.Items {
				sec := &existing.Items[i]
				if sec.GetName() == key {
					byNamespace[sec.GetNamespace()] = sec
				}
			}
		}
		for _, ns := range list.Items {
			if ns.GetDeletionTimestamp() != nil {
				continue
			}
			name, labels := ns.GetName(), ns.GetLabels()
			var desired map[string]string
			switch {
			case key == secretName && (name == "default" || labels[optIn] == "true"):
				if keep.any() {
					continue
				}
				desired = data
			case key == writerSecret && labels[writerOptIn] == "true":
				if keep.traceIngest {
					continue
				}
				desired = write
			}
			sec := byNamespace[name]
			if listErr == nil && sec == nil && desired == nil {
				continue
			}
			client := virtual.Resource(secrets).Namespace(name)
			if err := publishSecret(ctx, client, key, desired, sec); err != nil {
				errs = append(errs, fmt.Errorf("publish %s/%s: %w", name, key, err))
			}
		}
	}
	return errors.Join(errs...)
}

func deleteSecret(ctx context.Context, client dynamic.ResourceInterface, sec *unstructured.Unstructured) error {
	err := client.Delete(ctx, sec.GetName(), metav1.DeleteOptions{
		Preconditions: &metav1.Preconditions{UID: new(sec.GetUID()), ResourceVersion: new(sec.GetResourceVersion())},
	})
	return secretError("delete", err)
}

func publishSecret(ctx context.Context, client dynamic.ResourceInterface, name string, data map[string]string, sec *unstructured.Unstructured) error {
	// A namespace GET also detects unmanaged conflicts and works if list is forbidden.
	var err error
	if sec == nil {
		sec, err = client.Get(ctx, name, metav1.GetOptions{})
	}
	if apierrors.IsNotFound(err) {
		if data == nil {
			return nil
		}
		sec = &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "Secret"}}
		sec.SetName(name)
		sec.SetLabels(map[string]string{managed: "true"})
		if err := unstructured.SetNestedStringMap(sec.Object, data, "data"); err != nil {
			return err
		}
		_, err = client.Create(ctx, sec, metav1.CreateOptions{})
		return secretError("create", err)
	}
	if err != nil {
		return secretError("get", err)
	}
	if sec.GetLabels()[managed] != "true" {
		if data != nil {
			return errors.New("refusing to overwrite unmanaged Secret")
		}
		return nil
	}
	if data == nil {
		return deleteSecret(ctx, client, sec)
	}
	current, _, _ := unstructured.NestedStringMap(sec.Object, "data")
	if maps.Equal(current, data) {
		return nil
	}
	if err := unstructured.SetNestedStringMap(sec.Object, data, "data"); err != nil {
		return err
	}
	_, err = client.Update(ctx, sec, metav1.UpdateOptions{})
	return secretError("update", err)
}
