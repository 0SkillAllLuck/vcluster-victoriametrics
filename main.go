// Command vcluster-victoriametrics runs in the syncer by default. Only the
// host companion may hold Grafana administrator credentials.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/hashicorp/go-plugin"
	v2 "github.com/loft-sh/vcluster/pkg/plugin/v2/pluginv2"
	"google.golang.org/grpc"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// Limit individual requests. A deadline on the entire pass can repeatedly
// cut off the same tenants while client-go waits for rate-limit tokens.
func kubeClient(cfg *rest.Config) (*dynamic.DynamicClient, error) {
	cfg.Timeout = 10 * time.Second
	return dynamic.NewForConfig(cfg)
}

func main() {
	if len(os.Args) == 2 && os.Args[1] == "lens" {
		runLens()
		return
	}
	hostConfig, err := rest.InClusterConfig()
	if err != nil {
		log.Fatal(err)
	}
	host, err := kubeClient(hostConfig)
	if err != nil {
		log.Fatal(err)
	}
	if len(os.Args) == 2 && os.Args[1] == "host" {
		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer cancel()
		runHost(ctx, host)
		return
	}
	serve(host)
}

func serve(host dynamic.Interface) {
	lifetime, stop := context.WithCancel(context.Background())
	defer stop()
	plugin.Serve(&plugin.ServeConfig{
		ProtocolVersion: 1, MagicCookieKey: "VCLUSTER_PLUGIN", MagicCookieValue: "vcluster",
		Plugins:    map[string]plugin.Plugin{"plugin": &server{host: host, lifetime: lifetime}},
		GRPCServer: plugin.DefaultGRPCServer,
	})
}

type server struct {
	plugin.NetRPCUnsupportedPlugin
	v2.UnimplementedPluginServer
	host      dynamic.Interface
	lifetime  context.Context
	mu        sync.Mutex
	started   bool
	reconcile func(context.Context) error
}

func (s *server) GRPCServer(_ *plugin.GRPCBroker, g *grpc.Server) error {
	v2.RegisterPluginServer(g, s)
	return nil
}

func (*server) GRPCClient(_ context.Context, _ *plugin.GRPCBroker, c *grpc.ClientConn) (any, error) {
	return v2.NewPluginClient(c), nil
}

func (s *server) Initialize(_ context.Context, req *v2.Initialize_Request) (*v2.Initialize_Response, error) {
	var init struct {
		CurrentNamespace string
		SyncerConfig     []byte
	}
	if err := json.Unmarshal([]byte(req.Config), &init); err != nil {
		return nil, errors.New("invalid plugin initialization")
	}
	cfg, err := clientcmd.RESTConfigFromKubeConfig(init.SyncerConfig)
	if err != nil {
		return nil, errors.New("invalid virtual API configuration")
	}
	virtual, err := kubeClient(cfg)
	if err != nil {
		return nil, errors.New("virtual client initialization failed")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.reconcile != nil {
		return nil, errors.New("plugin already initialized")
	}
	ns := init.CurrentNamespace
	s.reconcile = func(ctx context.Context) error { return syncTenant(ctx, s.host, virtual, ns) }
	return &v2.Initialize_Response{}, nil
}

func (*server) GetPluginConfig(context.Context, *v2.GetPluginConfig_Request) (*v2.GetPluginConfig_Response, error) {
	return &v2.GetPluginConfig_Response{Config: "{}"}, nil
}

func (s *server) SetLeader(context.Context, *v2.SetLeader_Request) (*v2.SetLeader_Response, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.reconcile == nil {
		return nil, errors.New("plugin not initialized")
	}
	if !s.started {
		s.started = true
		// vCluster owns this child process. The SetLeader RPC ends immediately.
		go loop(s.lifetime, s.reconcile)
	}
	return &v2.SetLeader_Response{}, nil
}

func loop(ctx context.Context, reconcile func(context.Context) error) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if err := reconcile(ctx); err != nil {
			log.Print(err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
