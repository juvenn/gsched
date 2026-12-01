package main

import (
	"context"
	"fmt"
	"os"
	"strings"

	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/component-base/cli"
	"k8s.io/kubernetes/cmd/kube-scheduler/app"
	schedconfig "k8s.io/kubernetes/pkg/scheduler/apis/config"
	"k8s.io/kubernetes/pkg/scheduler/apis/config/scheme"
	"k8s.io/kubernetes/pkg/scheduler/framework"

	"gsched/pkg/plugin"
	"gsched/pkg/rebalancer"
)

func newPluginWithRebalancer(ctx context.Context, obj k8sruntime.Object, handle framework.Handle) (framework.Plugin, error) {
	pl, err := plugin.New(ctx, obj, handle)
	if err != nil {
		return nil, err
	}

	schedulerName := strings.TrimSpace(os.Getenv(rebalancer.EnvSchedulerName))
	if schedulerName == "" {
		schedulerName = rebalancer.DefaultConfig().SchedulerName
	}
	profile, err := loadSchedulerProfileFromArgs(os.Args[1:], schedulerName)
	if err != nil {
		return nil, err
	}

	if err := rebalancer.StartFromEnv(ctx, handle.ClientSet(), handle.KubeConfig(), handle.SharedInformerFactory(), handle.EventRecorder(), profile); err != nil {
		return nil, err
	}
	return pl, nil
}

// loadSchedulerProfileFromArgs decodes the kube-scheduler --config file (if supplied) and returns
// the effective KubeSchedulerProfile matching schedulerName so the embedded rebalancer simulates
// the exact configured plugin weights and arguments.
func loadSchedulerProfileFromArgs(args []string, schedulerName string) (*schedconfig.KubeSchedulerProfile, error) {
	cfgPath := extractConfigFlag(args)
	if cfgPath == "" {
		return nil, nil
	}
	data, err := os.ReadFile(cfgPath)
	if err != nil {
		return nil, fmt.Errorf("reading scheduler config %s: %w", cfgPath, err)
	}
	obj, _, err := scheme.Codecs.UniversalDecoder().Decode(data, nil, nil)
	if err != nil {
		return nil, fmt.Errorf("decoding scheduler config %s: %w", cfgPath, err)
	}
	cfg, ok := obj.(*schedconfig.KubeSchedulerConfiguration)
	if !ok {
		return nil, fmt.Errorf("unexpected scheduler config type %T in %s", obj, cfgPath)
	}
	for i := range cfg.Profiles {
		if cfg.Profiles[i].SchedulerName == schedulerName {
			return cfg.Profiles[i].DeepCopy(), nil
		}
	}
	if len(cfg.Profiles) > 0 {
		return cfg.Profiles[0].DeepCopy(), nil
	}
	return nil, nil
}

func extractConfigFlag(args []string) string {
	var cfgPath string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			break
		}
		if strings.HasPrefix(arg, "--config=") {
			cfgPath = strings.TrimPrefix(arg, "--config=")
		} else if strings.HasPrefix(arg, "-config=") {
			cfgPath = strings.TrimPrefix(arg, "-config=")
		} else if (arg == "--config" || arg == "-config") && i+1 < len(args) {
			cfgPath = args[i+1]
			i++
		}
	}
	return cfgPath
}

func main() {
	command := app.NewSchedulerCommand(
		app.WithPlugin(plugin.Name, newPluginWithRebalancer),
	)
	code := cli.Run(command)
	os.Exit(code)
}
