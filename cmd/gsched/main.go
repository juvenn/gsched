package main

import (
	"context"
	"os"

	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/component-base/cli"
	"k8s.io/kubernetes/cmd/kube-scheduler/app"
	"k8s.io/kubernetes/pkg/scheduler/framework"

	"gsched/pkg/plugin"
	"gsched/pkg/rebalancer"
)

func newPluginWithRebalancer(ctx context.Context, obj k8sruntime.Object, handle framework.Handle) (framework.Plugin, error) {
	pl, err := plugin.New(ctx, obj, handle)
	if err != nil {
		return nil, err
	}

	if err := rebalancer.StartFromEnv(ctx, handle.ClientSet(), handle.KubeConfig(), handle.SharedInformerFactory(), handle.EventRecorder()); err != nil {
		return nil, err
	}
	return pl, nil
}

func main() {
	command := app.NewSchedulerCommand(
		app.WithPlugin(plugin.Name, newPluginWithRebalancer),
	)
	code := cli.Run(command)
	os.Exit(code)
}
