package main

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hashicorp/go-plugin"
	v2 "github.com/loft-sh/vcluster/pkg/plugin/v2/pluginv2"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic/fake"
)

func TestSlowPassFinishesBeforeShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		loop(ctx, func(run context.Context) error {
			if ctx.Err() != nil {
				t.Fatal("started another pass after shutdown")
			}
			time.Sleep(2 * time.Minute)
			if err := run.Err(); err != nil {
				t.Fatalf("rate-limited pass interrupted: %v", err)
			}
			stop()
			return nil
		})
	})
}

// Match the init, hook discovery and leader calls of vCluster 0.37.7 and 0.38.1.
func TestPluginProtocol(t *testing.T) {
	if os.Getenv("VCLUSTER_PLUGIN") == "vcluster" {
		serve(fake.NewSimpleDynamicClient(runtime.NewScheme()))
		return
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestPluginProtocol$") // #nosec G204 -- Re-executes this test binary with a fixed test selector.
	p := plugin.NewClient(&plugin.ClientConfig{
		ProtocolVersion: 1, MagicCookieKey: "VCLUSTER_PLUGIN", MagicCookieValue: "vcluster",
		Plugins:          map[string]plugin.Plugin{"plugin": &server{}},
		AllowedProtocols: []plugin.Protocol{plugin.ProtocolGRPC},
		Cmd:              cmd, StartTimeout: 10 * time.Second,
	})
	defer p.Kill()
	rpc, err := p.Client()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := rpc.Dispense("plugin")
	if err != nil {
		t.Fatal(err)
	}
	client, ok := raw.(v2.PluginClient)
	if !ok {
		t.Fatalf("unexpected plugin client %T", raw)
	}
	cfg, err := json.Marshal(object{"currentNamespace": "vcluster-tenant-team-a", "syncerConfig": []byte(`
apiVersion: v1
kind: Config
current-context: test
contexts:
- name: test
  context:
    cluster: test
    user: test
clusters:
- name: test
  cluster:
    server: https://localhost:8443
users:
- name: test
  user:
    token: synthetic
`)})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if _, err := client.Initialize(ctx, &v2.Initialize_Request{Config: string(cfg)}); err != nil {
		t.Fatal(err)
	}
	info, err := client.GetPluginConfig(ctx, &v2.GetPluginConfig_Request{})
	if err != nil || info.GetConfig() != "{}" {
		t.Fatal("invalid hook configuration", err)
	}
	if _, err := client.SetLeader(ctx, &v2.SetLeader_Request{}); err != nil {
		t.Fatal(err)
	}
}
