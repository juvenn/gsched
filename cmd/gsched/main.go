package main

import (
	"context"
	"fmt"
	"os"

	"github.com/spf13/cobra"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/component-base/cli"
	"k8s.io/kubernetes/cmd/kube-scheduler/app"
	schedconfig "k8s.io/kubernetes/pkg/scheduler/apis/config"
	"k8s.io/kubernetes/pkg/scheduler/framework"

	"gsched/internal/kube"
	"gsched/internal/rebalance"
	"gsched/internal/scheduler"
)

type appConfig struct {
	ConfigPath       string
	SchedulerProfile *schedconfig.KubeSchedulerProfile
	Rebalance        rebalance.Config
}

// loadAppConfig loads and validates rebalancer config and resolves the exact scheduler profile once at startup.
func loadAppConfig(cfgPath string, lookup func(string) (string, bool)) (appConfig, error) {
	rebalCfg, err := rebalance.ConfigFromEnv(lookup)
	if err != nil {
		return appConfig{}, fmt.Errorf("loading rebalancer config: %w", err)
	}

	var profile *schedconfig.KubeSchedulerProfile
	if cfgPath != "" {
		profile, err = scheduler.LoadProfile(cfgPath, rebalCfg.SchedulerName)
		if err != nil {
			return appConfig{}, err
		}
	}

	rebalCfg.EvaluatorFactory = func(snap kube.ClusterSnapshot) (rebalance.PlacementEvaluator, error) {
		return scheduler.NewSimulator(snap, profile)
	}

	return appConfig{
		ConfigPath:       cfgPath,
		SchedulerProfile: profile,
		Rebalance:        rebalCfg,
	}, nil
}

func newRootCommand(lookup func(string) (string, bool)) *cobra.Command {
	launcher := rebalance.NewLauncher()

	pluginFactory := func(ctx context.Context, obj k8sruntime.Object, handle framework.Handle) (framework.Plugin, error) {
		pl, err := scheduler.New(ctx, obj, handle)
		if err != nil {
			return nil, err
		}
		if err := launcher.Start(ctx, rebalance.RuntimeDeps{
			Client:          handle.ClientSet(),
			KubeConfig:      handle.KubeConfig(),
			InformerFactory: handle.SharedInformerFactory(),
			Recorder:        handle.EventRecorder(),
		}); err != nil {
			return nil, err
		}
		return pl, nil
	}

	command := app.NewSchedulerCommand(
		app.WithPlugin(scheduler.Name, pluginFactory),
	)

	origRunE := command.RunE
	command.RunE = func(cmd *cobra.Command, cmdArgs []string) error {
		cfgPath, err := cmd.Flags().GetString("config")
		if err != nil {
			return fmt.Errorf("reading --config flag: %w", err)
		}
		cfg, err := loadAppConfig(cfgPath, lookup)
		if err != nil {
			return err
		}
		launcher.Configure(cfg.Rebalance)
		defer launcher.Wait()
		return origRunE(cmd, cmdArgs)
	}

	return command
}

func main() {
	command := newRootCommand(os.LookupEnv)
	code := cli.Run(command)
	os.Exit(code)
}
