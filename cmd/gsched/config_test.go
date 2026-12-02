package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/kubernetes/pkg/scheduler/apis/config"
	"k8s.io/kubernetes/pkg/scheduler/apis/config/scheme"

	"gsched/internal/rebalance"
	"gsched/internal/scheduler"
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
		if s.Name == scheduler.Name && s.Weight == 10 {
			foundScore = true
		}
	}
	if !foundScore {
		t.Fatalf("expected %s enabled in Score with weight 10, got %+v", scheduler.Name, p.Score.Enabled)
	}

	loaded, err := scheduler.LoadProfile(cfgPath, "gsched")
	if err != nil {
		t.Fatalf("scheduler.LoadProfile() error: %v", err)
	}
	if loaded == nil || loaded.SchedulerName != "gsched" {
		t.Fatalf("expected loaded profile gsched, got %+v", loaded)
	}

	// Unknown profile names must fail startup rather than silently falling back to Profiles[0].
	if _, err := scheduler.LoadProfile(cfgPath, "nonexistent-scheduler"); err == nil || !strings.Contains(err.Error(), "nonexistent-scheduler") {
		t.Fatalf("expected error for unknown scheduler profile, got %v", err)
	}

	// Verify cobra/pflag parses --config directly on the root scheduler command.
	cmd := newRootCommand(func(string) (string, bool) { return "", false })
	if err := cmd.ParseFlags([]string{"--config=first.yaml", "--config", "second.yaml", "--", "--config=ignored.yaml"}); err != nil {
		t.Fatalf("ParseFlags() error: %v", err)
	}
	got, err := cmd.Flags().GetString("config")
	if err != nil || got != "second.yaml" {
		t.Fatalf("expected parsed --config=second.yaml, got %q (err=%v)", got, err)
	}
}

func TestLoadAppConfig(t *testing.T) {
	cfgPath := filepath.Join("..", "..", "config", "scheduler-config.yaml")

	envFrom := func(m map[string]string) func(string) (string, bool) {
		return func(k string) (string, bool) {
			v, ok := m[k]
			return v, ok
		}
	}

	t.Run("loads profile with rebalancer disabled by default", func(t *testing.T) {
		cfg, err := loadAppConfig(cfgPath, envFrom(nil))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.Rebalance.Enabled || cfg.SchedulerProfile == nil || cfg.SchedulerProfile.SchedulerName != "gsched" {
			t.Fatalf("unexpected appConfig: %+v", cfg)
		}
	})

	t.Run("loads profile with rebalancer enabled via env", func(t *testing.T) {
		cfg, err := loadAppConfig(cfgPath, envFrom(map[string]string{
			rebalance.EnvRebalanceEnabled: "true",
		}))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !cfg.Rebalance.Enabled || cfg.SchedulerProfile == nil || cfg.SchedulerProfile.SchedulerName != "gsched" {
			t.Fatalf("unexpected appConfig: %+v", cfg)
		}
	})

	t.Run("fails on unknown scheduler profile in config file", func(t *testing.T) {
		if _, err := loadAppConfig(cfgPath, envFrom(map[string]string{
			rebalance.EnvSchedulerName: "other-scheduler",
		})); err == nil {
			t.Fatalf("expected error when scheduler profile does not exist in config")
		}
	})
}
