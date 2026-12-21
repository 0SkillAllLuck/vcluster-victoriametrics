package main

import (
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"
	ktesting "k8s.io/client-go/testing"
)

func exampleRelease() *unstructured.Unstructured {
	hr := &unstructured.Unstructured{Object: object{
		"apiVersion": "helm.toolkit.fluxcd.io/v2", "kind": "HelmRelease",
		"spec": object{
			"chart": object{"spec": object{
				"chart": "vcluster", "sourceRef": object{"name": "vcluster", "namespace": "flux-system"},
			}},
			"values": object{"plugins": object{pluginName: object{
				"image": "plugin:test", "config": object{"metrics": true},
			}}},
		},
	}}
	hr.SetName("team-a")
	hr.SetNamespace(prefix + "team-a")
	hr.SetUID("fixture-1")
	hr.SetLabels(map[string]string{"app.kubernetes.io/part-of": "vcluster"})
	var entries []any
	for _, s := range []string{"bob", "alice", "bob", "flux-reconciler", "invalid@x"} {
		entries = append(entries, object{
			"name": "vc-team-a-" + s, "context": "team-a-" + s,
			"serviceAccount": object{"namespace": "kube-system", "name": s},
		})
	}
	entries = append(entries, object{"name": "robot", "serviceAccount": object{"namespace": "kube-system", "name": "other"}})
	if err := unstructured.SetNestedSlice(hr.Object, entries, "spec", "values", "exportKubeConfig", "additionalSecrets"); err != nil {
		panic(err)
	}
	return hr
}

func TestRegistration(t *testing.T) {
	hr := exampleRelease()
	host := fake.NewSimpleDynamicClient(runtime.NewScheme(), hr)
	pass, err := registration(t.Context(), host, hr, options(hr))
	if err != nil {
		t.Fatal(err)
	}
	again, err := registration(t.Context(), host, hr, options(hr))
	if err != nil || pass != again {
		t.Fatal("reconciliation changed credential", err)
	}
	got, err := discover(t.Context(), host)
	if err != nil || len(got.tenants) != 1 || got.tenants[0].cred != pass || !slices.Equal(got.tenants[0].users, []string{"alice", "bob"}) {
		t.Fatal("unexpected registration", err)
	}
	hr.SetUID("replacement")
	if _, err := registration(t.Context(), host, hr, options(hr)); err == nil {
		t.Fatal("reused stale registration")
	}
	hr.SetNamespace("vcluster-tenant-other")
	if isTenant(hr) {
		t.Fatal("accepted another tenant's release")
	}
}

func virtualClient(objects ...runtime.Object) *fake.FakeDynamicClient {
	lists := map[schema.GroupVersionResource]string{namespaces: "NamespaceList", secrets: "SecretList", pods: "PodList"}
	return fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), lists, objects...)
}

func TestPublish(t *testing.T) {
	var objects []runtime.Object
	for _, name := range []string{"default", "opted", "other"} {
		ns := &unstructured.Unstructured{Object: object{"apiVersion": "v1", "kind": "Namespace"}}
		ns.SetName(name)
		if name == "opted" {
			ns.SetLabels(map[string]string{optIn: "true", writerOptIn: "true"})
		}
		objects = append(objects, ns)
	}
	virtual := virtualClient(objects...)
	data := map[string]string{}
	writer := map[string]string{"password": encode("test-write")}
	for i, v := range []string{"initial", "initial", "rotated"} {
		virtual.ClearActions()
		data["password"] = encode(v)
		if err := publish(t.Context(), virtual, data, writer); err != nil {
			t.Fatal(err)
		}
		if i == 1 {
			calls := virtual.Actions()
			if len(calls) != 3 {
				t.Fatalf("steady-state calls = %d, want three lists", len(calls))
			}
			for _, call := range calls {
				if call.GetVerb() != "list" {
					t.Fatalf("unexpected steady-state %s", call.GetVerb())
				}
			}
		}
		for _, ns := range []string{"default", "opted", "other"} {
			client := virtual.Resource(secrets).Namespace(ns)
			_, err := client.Get(t.Context(), writerSecret, metav1.GetOptions{})
			if ns == "opted" && err != nil || ns != "opted" && !apierrors.IsNotFound(err) {
				t.Fatalf("unexpected writer access for %s: %v", ns, err)
			}
			obj, err := client.Get(t.Context(), secretName, metav1.GetOptions{})
			if ns == "other" && apierrors.IsNotFound(err) {
				continue
			}
			if err != nil || ns == "other" {
				t.Fatalf("namespace %s: %v", ns, err)
			}
			actual, _, _ := unstructured.NestedStringMap(obj.Object, "data")
			if !maps.Equal(actual, data) {
				t.Fatal("incorrect Secret")
			}
		}
	}
	client := virtual.Resource(secrets).Namespace("opted")
	if err := publishSecret(t.Context(), client, secretName, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Get(t.Context(), secretName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatal("opt-out failed")
	}
	owner := &unstructured.Unstructured{Object: object{"apiVersion": "v1", "kind": "Secret"}}
	owner.SetName(secretName)
	if _, err := client.Create(t.Context(), owner, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := publishSecret(t.Context(), client, secretName, data, nil); err == nil {
		t.Fatal("overwrote unmanaged secret")
	}
}

func TestFullOptOut(t *testing.T) {
	hr := exampleRelease()
	set := func(on bool) {
		t.Helper()
		if err := unstructured.SetNestedMap(hr.Object, object{"traces": on, "traceIngest": on}, "spec", "values", "plugins", pluginName, "config"); err != nil {
			t.Fatal(err)
		}
	}
	set(true)
	host := fake.NewSimpleDynamicClient(runtime.NewScheme(), hr)
	first, err := registration(t.Context(), host, hr, options(hr))
	if err != nil {
		t.Fatal(err)
	}
	set(false)
	if _, err := host.Resource(releases).Namespace(hr.GetNamespace()).Update(t.Context(), hr, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	ns := &unstructured.Unstructured{Object: object{"apiVersion": "v1", "kind": "Namespace"}}
	ns.SetName("default")
	ns.SetLabels(map[string]string{writerOptIn: "true"})
	virtual := virtualClient(ns)
	client := virtual.Resource(secrets).Namespace(ns.GetName())
	for _, name := range []string{secretName, writerSecret} {
		if err := publishSecret(t.Context(), client, name, map[string]string{"password": encode("old")}, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := syncTenant(t.Context(), host, virtual, hr.GetNamespace()); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{secretName, writerSecret} {
		if _, err := client.Get(t.Context(), name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected %s to be absent after opt-out, got %v", name, err)
		}
	}
	set(true)
	again, err := registration(t.Context(), host, hr, options(hr))
	if err != nil {
		t.Fatal(err)
	}
	if again.write == first.write || again.read == first.read {
		t.Error("password reused after opt-out")
	}
}

func TestPartialRead(t *testing.T) {
	hr := exampleRelease()
	other := exampleRelease()
	other.SetName("team-b")
	other.SetNamespace(prefix + "team-b")
	other.SetUID("fixture-2")
	recipients := []any{object{
		"name": "vc-team-b-carol", "context": "team-b-carol",
		"serviceAccount": object{"namespace": "kube-system", "name": "carol"},
	}}
	if err := unstructured.SetNestedSlice(other.Object, recipients, "spec", "values", "exportKubeConfig", "additionalSecrets"); err != nil {
		t.Fatal(err)
	}
	host := fake.NewSimpleDynamicClient(runtime.NewScheme(), hr, other)
	if _, err := registration(t.Context(), host, hr, options(hr)); err != nil {
		t.Fatal(err)
	}
	host.PrependReactor("get", "secrets", func(a ktesting.Action) (bool, runtime.Object, error) {
		if a.GetNamespace() == other.GetNamespace() {
			return true, nil, errors.New("temporarily unavailable")
		}
		return false, nil, nil
	})
	state, err := discover(t.Context(), host)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, item := range state.tenants {
		seen[item.name] = item.any()
		if item.name == "team-b" && !slices.Equal(item.users, []string{"carol"}) {
			t.Fatal("cannot identify former members during registration outage")
		}
	}
	if !state.named["carol"] || !maps.Equal(seen, map[string]bool{"team-a": true, "team-b": false}) {
		t.Fatal("failed read must preserve platform restrictions without granting tenant routes")
	}
}

func TestPlatformRestrictionsWithoutRegistration(t *testing.T) {
	hr := exampleRelease()
	host := fake.NewSimpleDynamicClient(runtime.NewScheme(), hr)
	check := func() {
		t.Helper()
		state, err := discover(t.Context(), host)
		if err != nil {
			t.Fatal(err)
		}
		if !maps.Equal(state.named, map[string]bool{"alice": true, "bob": true}) {
			t.Fatalf("unexpected logins %v", state.named)
		}
		if len(state.tenants) != 0 {
			t.Fatal("unregistered tenant must have no routes or cleanup exemption")
		}
	}
	check()
	old := hr.DeepCopy()
	old.SetUID("previous")
	if _, err := registration(t.Context(), host, old, options(old)); err != nil {
		t.Fatal(err)
	}
	check()
}

func TestSecretListFallback(t *testing.T) {
	ns := &unstructured.Unstructured{Object: object{"apiVersion": "v1", "kind": "Namespace"}}
	ns.SetName("default")
	client := virtualClient(ns)
	client.PrependReactor("list", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("list denied")
	})
	read := map[string]string{"password": encode("test")}
	if err := publish(t.Context(), client, read, nil); err != nil {
		t.Fatal(err)
	}
	current := client.Resource(secrets).Namespace("default")
	if _, err := current.Get(t.Context(), secretName, metav1.GetOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := publish(t.Context(), client, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := current.Get(t.Context(), secretName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatal("fallback did not revoke secret")
	}
}

func TestSecretRejection(t *testing.T) {
	hr := exampleRelease()
	host := fake.NewSimpleDynamicClient(runtime.NewScheme(), hr)
	host.PrependReactor("create", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("synthetic-sensitive-value")
	})
	_, err := registration(t.Context(), host, hr, options(hr))
	if err == nil || strings.Contains(err.Error(), "synthetic-sensitive-value") {
		t.Error("registration did not safely report the failure")
	}
}

func TestCleanupOnRegistrationFailure(t *testing.T) {
	hr := exampleRelease()
	host := fake.NewSimpleDynamicClient(runtime.NewScheme(), hr)
	host.PrependReactor("get", "secrets", func(ktesting.Action) (bool, runtime.Object, error) { return true, nil, errors.New("unavailable") })
	ns := &unstructured.Unstructured{Object: object{"apiVersion": "v1", "kind": "Namespace"}}
	ns.SetName("default")
	virtual := virtualClient(ns)
	old := map[string]string{"password": encode("old")}
	client := virtual.Resource(secrets).Namespace(ns.GetName())
	for _, key := range []string{secretName, writerSecret} {
		if err := publishSecret(t.Context(), client, key, old, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := syncTenant(t.Context(), host, virtual, hr.GetNamespace()); err == nil {
		t.Fatal("missing registration error")
	}
	if _, err := client.Get(t.Context(), secretName, metav1.GetOptions{}); err != nil {
		t.Error("eligible read copy removed")
	}
	if _, err := client.Get(t.Context(), writerSecret, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Error("ineligible writer retained")
	}
}

func TestVirtualWriteRejection(t *testing.T) {
	ns := &unstructured.Unstructured{Object: object{"apiVersion": "v1", "kind": "Namespace"}}
	ns.SetName("default")
	virtual := virtualClient(ns)
	virtual.PrependReactor("create", "secrets", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("synthetic-sensitive-value")
	})
	err := publish(t.Context(), virtual, map[string]string{"password": encode("test")}, nil)
	if err == nil || strings.Contains(err.Error(), "synthetic-sensitive-value") {
		t.Error("virtual Secret rejection did not safely report failure")
	}
}
