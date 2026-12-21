package main

import (
	"fmt"
	"strconv"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
)

func BenchmarkPublish(b *testing.B) {
	for _, count := range []int{10, 160} {
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			objects := make([]runtime.Object, count)
			for i := range objects {
				ns := &unstructured.Unstructured{Object: object{"apiVersion": "v1", "kind": "Namespace"}}
				ns.SetName(fmt.Sprintf("ns-%03d", i))
				if i == 0 {
					ns.SetName("default")
				}
				objects[i] = ns
			}
			client := virtualClient(objects...)
			data := map[string]string{"password": encode("test")}
			if err := publish(b.Context(), client, data, nil); err != nil {
				b.Fatal(err)
			}
			var requests int
			for b.Loop() {
				client.ClearActions()
				if err := publish(b.Context(), client, data, nil); err != nil {
					b.Fatal(err)
				}
				requests += len(client.Actions())
			}
			b.ReportMetric(float64(requests)/float64(b.N), "requests/op")
		})
	}
}

func BenchmarkLogins(b *testing.B) {
	for _, size := range []int{3, 1000} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			hr := exampleRelease()
			entries := make([]any, size)
			for i := range entries {
				name := fmt.Sprintf("user-%04d", i)
				entries[i] = object{
					"name": "vc-team-a-" + name, "context": "team-a-" + name,
					"serviceAccount": object{"namespace": "kube-system", "name": name},
				}
			}
			if err := unstructured.SetNestedSlice(hr.Object, entries, "spec", "values", "exportKubeConfig", "additionalSecrets"); err != nil {
				b.Fatal(err)
			}
			for b.Loop() {
				if len(logins(hr)) != size {
					b.Fatal("lost login")
				}
			}
		})
	}
}
