package main

import (
	"os"
	"path/filepath"
	"testing"

	"k8s.io/kubernetes/pkg/scheduler/apis/config"
	"k8s.io/kubernetes/pkg/scheduler/apis/config/scheme"

	"gsched/pkg/plugin"
)

func TestSchedulerConfigYAML(t *testing.T) {
	cfgPath := filepath.Join("..", "..", "config", "scheduler-config.yaml")
	data, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatalf("reading %s: %v", cfgPath, err)
	}

	obj, _, err := scheme.Codecs.UniversalDecoder().Decode(data, nil, nil)
	if err != nil {
		t.Fatalf("decoding %s: %v", cfgPath, err)
	}

	cfg, ok := obj.(*config.KubeSchedulerConfiguration)
	if !ok {
		t.Fatalf("decoded object is %T, want *config.KubeSchedulerConfiguration", obj)
	}

	if len(cfg.Profiles) != 1 || cfg.Profiles[0].SchedulerName != "gsched" {
		t.Fatalf("expected 1 profile with schedulerName=gsched, got %+v", cfg.Profiles)
	}

	p := cfg.Profiles[0].Plugins
	if p == nil {
		t.Fatalf("profile plugins must not be nil")
	}

	foundScore := false
	for _, s := range p.Score.Enabled {
		if s.Name == plugin.Name && s.Weight == 10 {
			foundScore = true
		}
	}
	if !foundScore {
		t.Fatalf("expected %s enabled in Score with weight 10, got %+v", plugin.Name, p.Score.Enabled)
	}
}
