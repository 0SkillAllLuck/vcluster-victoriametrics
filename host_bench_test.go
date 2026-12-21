package main

import (
	"fmt"
	"strconv"
	"testing"
)

func BenchmarkAuthConfig(b *testing.B) {
	for _, size := range []int{10, 160} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			tenants := make([]tenant, size)
			for i := range tenants {
				name := fmt.Sprintf("team-%d", i)
				tenants[i] = tenant{
					name: name, releaseUID: name,
					metrics: true, logs: true, traces: true, traceIngest: true,
					cred: credentials{read: "synthetic", write: "write"},
				}
			}
			for b.Loop() {
				if _, err := authConfig(tenants); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
