package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
)

const (
	lensNS      = "observability-system"
	lensService = "victoria-metrics"
	lensName    = "vcluster-victoriametrics-lens"
	lensManaged = "0skillallluck.github.io/lens"
)

var (
	services    = schema.GroupVersionResource{Version: "v1", Resource: "services"}
	deployments = schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
	pods        = schema.GroupVersionResource{Version: "v1", Resource: "pods"}
)

func lensSnapshot(ctx context.Context, host dynamic.Interface, ns, base, password string) (lensConfig, error) {
	tenant := strings.TrimPrefix(ns, prefix)
	list, err := host.Resource(pods).Namespace(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return lensConfig{}, err
	}
	cfg := lensConfig{Username: tenant, Password: password, URL: base, ValidUntil: time.Now().Add(5 * time.Minute).Unix()}
	for i := range list.Items {
		pod := &list.Items[i]
		labels := pod.GetLabels()
		if pod.GetDeletionTimestamp() != nil {
			continue
		}
		switch labels["vcluster.loft.sh/managed-by"] {
		case tenant:
			annotations := pod.GetAnnotations()
			p := podIdentity{
				Host:      pod.GetName(),
				Namespace: annotations["vcluster.loft.sh/object-namespace"],
				Pod:       annotations["vcluster.loft.sh/object-name"],
			}
			if validName.MatchString(p.Namespace) && p.Pod != "" && !strings.Contains(p.Pod, "/") {
				cfg.Pods = append(cfg.Pods, p)
			}
		case "":
			if labels["app"] != "vcluster" || labels["release"] != tenant {
				continue
			}
			ip, _, _ := unstructured.NestedString(pod.Object, "status", "podIP")
			if net.ParseIP(ip) != nil {
				cfg.ControlPlanes = append(cfg.ControlPlanes, ip)
			}
		}
	}
	if len(cfg.ControlPlanes) == 0 {
		return lensConfig{}, errors.New("no vCluster control plane address")
	}
	return cfg, nil
}

func lensObject(kind, name string) *unstructured.Unstructured {
	o := &unstructured.Unstructured{}
	o.SetAPIVersion("v1")
	o.SetKind(kind)
	o.SetName(name)
	o.SetNamespace(lensNS)
	o.SetLabels(map[string]string{lensManaged: "true"})
	return o
}

// The Service owns both namespaced children. Removing it leaves unrelated
// resources in an existing namespace intact.
func lensRoot(ctx context.Context, virtual dynamic.Interface, enabled bool) (*unstructured.Unstructured, error) {
	client := virtual.Resource(services).Namespace(lensNS)
	svc, err := client.Get(ctx, lensService, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		if !enabled {
			return nil, nil
		}
		ns := lensObject("Namespace", lensNS)
		ns.SetNamespace("")
		_, err = virtual.Resource(namespaces).Create(ctx, ns, metav1.CreateOptions{})
		if err != nil && !apierrors.IsAlreadyExists(err) {
			return nil, err
		}
		svc = lensObject("Service", lensService)
		svc.SetLabels(map[string]string{lensManaged: "true", "app.kubernetes.io/name": "vmsingle"})
		svc.Object["spec"] = object{
			"selector": object{lensManaged: "true"},
			"ports":    []any{object{"name": "http", "port": int64(8428), "targetPort": int64(8428)}},
		}
		return client.Create(ctx, svc, metav1.CreateOptions{})
	}
	if err != nil {
		return nil, err
	}
	if svc.GetLabels()[lensManaged] != "true" {
		if enabled {
			return nil, errors.New("the Lens service name is already in use")
		}
		return nil, nil
	}
	if !enabled {
		uid, rv := svc.GetUID(), svc.GetResourceVersion()
		return nil, client.Delete(ctx, lensService, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &rv}})
	}
	if svc.GetDeletionTimestamp() != nil {
		return nil, errors.New("the Lens service is terminating")
	}
	return svc, nil
}

func lensDeployment(image string) *unstructured.Unstructured {
	d := lensObject("Deployment", lensName)
	d.SetAPIVersion("apps/v1")
	labels := object{lensManaged: "true"}
	d.Object["spec"] = object{
		"replicas": int64(1), "selector": object{"matchLabels": labels},
		"template": object{"metadata": object{"labels": labels}, "spec": object{
			"automountServiceAccountToken": false,
			"securityContext":              object{"runAsNonRoot": true, "runAsUser": int64(65532), "fsGroup": int64(65532), "seccompProfile": object{"type": "RuntimeDefault"}},
			"containers": []any{object{
				"name": "lens", "image": image, "args": []any{"lens"},
				"securityContext": object{"allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true, "capabilities": object{"drop": []any{"ALL"}}},
				"resources":       object{"requests": object{"cpu": "10m", "memory": "24Mi"}, "limits": object{"cpu": "500m", "memory": "192Mi"}},
				"volumeMounts":    []any{object{"name": "config", "mountPath": "/var/run/lens", "readOnly": true}},
				"readinessProbe":  object{"tcpSocket": object{"port": int64(8428)}},
			}},
			"volumes": []any{object{"name": "config", "secret": object{"secretName": lensName, "defaultMode": int64(0o440)}}},
		}},
	}
	return d
}

func lensChild(ctx context.Context, client dynamic.ResourceInterface, svc, want *unstructured.Unstructured) error {
	owner := metav1.OwnerReference{APIVersion: "v1", Kind: "Service", Name: lensService, UID: svc.GetUID()}
	want.SetOwnerReferences([]metav1.OwnerReference{owner})
	cur, err := client.Get(ctx, lensName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_, err = client.Create(ctx, want, metav1.CreateOptions{})
		return err
	}
	if err != nil {
		return err
	}
	if cur.GetLabels()[lensManaged] != "true" || !slices.Contains(cur.GetOwnerReferences(), owner) {
		return fmt.Errorf("refusing to overwrite unmanaged Lens %s", want.GetKind())
	}
	if want.GetKind() == "Secret" {
		cur.Object["data"] = want.Object["data"]
	} else {
		// Ignore API defaults when comparing the desired Deployment to the live object.
		if equality.Semantic.DeepDerivative(want.Object["spec"], cur.Object["spec"]) {
			return nil
		}
		cur.Object["spec"] = want.Object["spec"]
	}
	_, err = client.Update(ctx, cur, metav1.UpdateOptions{})
	return err
}

func syncLens(ctx context.Context, host, virtual dynamic.Interface, ns, image, base, password string) error {
	svc, err := lensRoot(ctx, virtual, true)
	if err != nil || svc == nil {
		return err
	}
	cfg, err := lensSnapshot(ctx, host, ns, base, password)
	if err != nil {
		return err
	}
	data, err := json.Marshal(cfg) // #nosec G117 -- Only stored in the proxy's mounted Kubernetes Secret.
	if err != nil {
		return err
	}
	secret := lensObject("Secret", lensName)
	secret.Object["data"] = object{"config.json": encode(string(data))}
	if err = lensChild(ctx, virtual.Resource(secrets).Namespace(lensNS), svc, secret); err != nil {
		return secretError("sync Lens", err)
	}
	return lensChild(ctx, virtual.Resource(deployments).Namespace(lensNS), svc, lensDeployment(image))
}
