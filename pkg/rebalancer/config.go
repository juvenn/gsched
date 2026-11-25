package rebalancer

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	EnvRebalanceEnabled    = "GSCHED_REBALANCE_ENABLED"
	EnvSchedulerName       = "GSCHED_SCHEDULER_NAME"
	EnvRebalanceInterval   = "GSCHED_REBALANCE_INTERVAL"
	EnvMinSavingsPercent   = "GSCHED_MIN_SAVINGS_PERCENT"
	EnvMinPodAge           = "GSCHED_MIN_POD_AGE"
	EnvMaxEvictionsPercent = "GSCHED_MAX_EVICTIONS_PERCENT"
	EnvCooldown            = "GSCHED_COOLDOWN"
	EnvDefragmentSingleGPU = "GSCHED_DEFRAGMENT_SINGLE_GPU"
	EnvDryRun              = "GSCHED_DRY_RUN"
)

// Config holds the runtime parameters for the embedded GPU rebalancer.
type Config struct {
	Enabled             bool
	SchedulerName       string
	Interval            time.Duration
	MinSavingsPercent   float64
	MinPodAge           time.Duration
	MaxEvictionsPercent int
	Cooldown            time.Duration
	DefragmentSingleGPU bool
	DryRun              bool
}

// DefaultConfig returns safe production defaults tuned to avoid thundering-herd disruption.
func DefaultConfig() Config {
	return Config{
		Enabled:             false,
		SchedulerName:       "gsched",
		Interval:            10 * time.Minute,
		MinSavingsPercent:   20,
		MinPodAge:           5 * time.Minute,
		MaxEvictionsPercent: 4,
		Cooldown:            15 * time.Minute,
		DefragmentSingleGPU: true,
		DryRun:              false,
	}
}

// LoadConfigFromEnv reads GSCHED_* environment variables using os.LookupEnv.
func LoadConfigFromEnv() (Config, error) {
	return ConfigFromEnv(os.LookupEnv)
}

// ConfigFromEnv parses and validates GSCHED_* configuration from the given lookup function.
func ConfigFromEnv(lookup func(string) (string, bool)) (Config, error) {
	cfg := DefaultConfig()

	if v, ok := lookup(EnvRebalanceEnabled); ok && strings.TrimSpace(v) != "" {
		b, err := strconv.ParseBool(strings.TrimSpace(v))
		if err != nil {
			return cfg, fmt.Errorf("invalid %s=%q: %w", EnvRebalanceEnabled, v, err)
		}
		cfg.Enabled = b
	}

	if v, ok := lookup(EnvSchedulerName); ok && strings.TrimSpace(v) != "" {
		cfg.SchedulerName = strings.TrimSpace(v)
	}

	if v, ok := lookup(EnvRebalanceInterval); ok && strings.TrimSpace(v) != "" {
		d, err := time.ParseDuration(strings.TrimSpace(v))
		if err != nil || d <= 0 {
			return cfg, fmt.Errorf("invalid %s=%q: must be a positive duration", EnvRebalanceInterval, v)
		}
		cfg.Interval = d
	}

	if v, ok := lookup(EnvMinSavingsPercent); ok && strings.TrimSpace(v) != "" {
		f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
		if err != nil || f < 0 || f > 100 {
			return cfg, fmt.Errorf("invalid %s=%q: must be between 0 and 100", EnvMinSavingsPercent, v)
		}
		cfg.MinSavingsPercent = f
	}

	if v, ok := lookup(EnvMinPodAge); ok && strings.TrimSpace(v) != "" {
		d, err := time.ParseDuration(strings.TrimSpace(v))
		if err != nil || d < 0 {
			return cfg, fmt.Errorf("invalid %s=%q: must be a non-negative duration", EnvMinPodAge, v)
		}
		cfg.MinPodAge = d
	}

	if v, ok := lookup(EnvMaxEvictionsPercent); ok && strings.TrimSpace(v) != "" {
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil || n < 0 || n > 100 {
			return cfg, fmt.Errorf("invalid %s=%q: must be an integer between 0 and 100", EnvMaxEvictionsPercent, v)
		}
		cfg.MaxEvictionsPercent = n
	}

	if v, ok := lookup(EnvCooldown); ok && strings.TrimSpace(v) != "" {
		d, err := time.ParseDuration(strings.TrimSpace(v))
		if err != nil || d < 0 {
			return cfg, fmt.Errorf("invalid %s=%q: must be a non-negative duration", EnvCooldown, v)
		}
		cfg.Cooldown = d
	}

	if v, ok := lookup(EnvDefragmentSingleGPU); ok && strings.TrimSpace(v) != "" {
		b, err := strconv.ParseBool(strings.TrimSpace(v))
		if err != nil {
			return cfg, fmt.Errorf("invalid %s=%q: %w", EnvDefragmentSingleGPU, v, err)
		}
		cfg.DefragmentSingleGPU = b
	}

	if v, ok := lookup(EnvDryRun); ok && strings.TrimSpace(v) != "" {
		b, err := strconv.ParseBool(strings.TrimSpace(v))
		if err != nil {
			return cfg, fmt.Errorf("invalid %s=%q: %w", EnvDryRun, v, err)
		}
		cfg.DryRun = b
	}

	return cfg, nil
}
