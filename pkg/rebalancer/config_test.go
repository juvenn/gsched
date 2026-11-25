package rebalancer

import (
	"testing"
	"time"
)

func TestConfigFromEnv(t *testing.T) {
	t.Run("defaults when env empty", func(t *testing.T) {
		cfg, err := ConfigFromEnv(func(string) (string, bool) { return "", false })
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.Enabled || cfg.SchedulerName != "gsched" || cfg.Interval != 10*time.Minute ||
			cfg.MinSavingsPercent != 20 || cfg.MinPodAge != 5*time.Minute ||
			cfg.MaxEvictionsPercent != 4 || cfg.Cooldown != 15*time.Minute ||
			!cfg.DefragmentSingleGPU || cfg.DryRun {
			t.Fatalf("unexpected defaults: %+v", cfg)
		}
	})

	t.Run("overrides from env map", func(t *testing.T) {
		env := map[string]string{
			EnvRebalanceEnabled:    "true",
			EnvSchedulerName:       "custom-gsched",
			EnvRebalanceInterval:   "3s",
			EnvMinSavingsPercent:   "15.5",
			EnvMinPodAge:           "0s",
			EnvMaxEvictionsPercent: "10",
			EnvCooldown:            "30s",
			EnvDefragmentSingleGPU: "false",
			EnvDryRun:              "true",
		}
		cfg, err := ConfigFromEnv(func(k string) (string, bool) {
			v, ok := env[k]
			return v, ok
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !cfg.Enabled || cfg.SchedulerName != "custom-gsched" || cfg.Interval != 3*time.Second ||
			cfg.MinSavingsPercent != 15.5 || cfg.MinPodAge != 0 || cfg.MaxEvictionsPercent != 10 ||
			cfg.Cooldown != 30*time.Second || cfg.DefragmentSingleGPU || !cfg.DryRun {
			t.Fatalf("unexpected overrides: %+v", cfg)
		}
	})

	invalidCases := []struct {
		key string
		val string
	}{
		{EnvRebalanceEnabled, "yes-please"},
		{EnvRebalanceInterval, "0s"},
		{EnvRebalanceInterval, "-5m"},
		{EnvMinSavingsPercent, "-1"},
		{EnvMinSavingsPercent, "150"},
		{EnvMinPodAge, "-1s"},
		{EnvMaxEvictionsPercent, "-1"},
		{EnvMaxEvictionsPercent, "101"},
		{EnvCooldown, "-10s"},
		{EnvDefragmentSingleGPU, "nah"},
		{EnvDryRun, "maybe"},
	}

	for _, tc := range invalidCases {
		t.Run(tc.key+"="+tc.val, func(t *testing.T) {
			_, err := ConfigFromEnv(func(k string) (string, bool) {
				if k == tc.key {
					return tc.val, true
				}
				return "", false
			})
			if err == nil {
				t.Fatalf("expected error for %s=%q, got nil", tc.key, tc.val)
			}
		})
	}
}
