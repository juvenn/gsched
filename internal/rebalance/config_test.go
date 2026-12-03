package rebalance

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
			cfg.RecoveryTimeout != 15*time.Minute ||
			cfg.PendingGracePeriod != 10*time.Minute ||
			!cfg.DefragmentSingleGPU || cfg.DryRun ||
			!cfg.LeaderElect || cfg.LeaseNamespace != "kube-system" ||
			cfg.LeaseName != "gsched-rebalancer" || cfg.LeaderIdentity != "" {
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
			EnvRecoveryTimeout:     "20m",
			EnvPendingGracePeriod:  "5m",
			EnvDefragmentSingleGPU: "false",
			EnvDryRun:              "true",
			EnvLeaderElect:         "false",
			EnvLeaseNamespace:      "gsched-system",
			EnvLeaseName:           "custom-lease",
			EnvPodName:             "gsched-replica-1",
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
			cfg.Cooldown != 30*time.Second || cfg.RecoveryTimeout != 20*time.Minute ||
			cfg.PendingGracePeriod != 5*time.Minute ||
			cfg.DefragmentSingleGPU || !cfg.DryRun ||
			cfg.LeaderElect || cfg.LeaseNamespace != "gsched-system" ||
			cfg.LeaseName != "custom-lease" || cfg.LeaderIdentity != "gsched-replica-1" {
			t.Fatalf("unexpected overrides: %+v", cfg)
		}
	})

	t.Run("Validate rejects invalid lease timings", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.LeaseDuration = 5 * time.Second
		cfg.RenewDeadline = 10 * time.Second
		if err := cfg.Validate(); err == nil {
			t.Fatalf("expected error when LeaseDuration <= RenewDeadline")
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
		{EnvRecoveryTimeout, "0s"},
		{EnvRecoveryTimeout, "-5m"},
		{EnvPendingGracePeriod, "-1m"},
		{EnvDefragmentSingleGPU, "nah"},
		{EnvDryRun, "maybe"},
		{EnvLeaderElect, "definitely"},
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
