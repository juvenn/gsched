package scheduler

import (
	"fmt"
	"os"
	"strings"

	"k8s.io/kubernetes/pkg/scheduler/apis/config"
	"k8s.io/kubernetes/pkg/scheduler/apis/config/scheme"
)

const defaultSchedulerConfigYAML = `apiVersion: kubescheduler.config.k8s.io/v1
kind: KubeSchedulerConfiguration
profiles:
  - schedulerName: gsched
    plugins:
      preFilter:
        enabled:
          - name: GPUScheduler
      filter:
        enabled:
          - name: GPUScheduler
      preScore:
        enabled:
          - name: GPUScheduler
      score:
        enabled:
          - name: GPUScheduler
            weight: 10
`

// DefaultProfile returns the default gsched KubeSchedulerProfile (upstream defaults + GPUScheduler weight 10).
func DefaultProfile() (*config.KubeSchedulerProfile, error) {
	obj, _, err := scheme.Codecs.UniversalDecoder().Decode([]byte(defaultSchedulerConfigYAML), nil, nil)
	if err != nil {
		return nil, fmt.Errorf("decoding default scheduler profile: %w", err)
	}
	cfg, ok := obj.(*config.KubeSchedulerConfiguration)
	if !ok || len(cfg.Profiles) == 0 {
		return nil, fmt.Errorf("unexpected decoded default scheduler config type %T", obj)
	}
	return cfg.Profiles[0].DeepCopy(), nil
}

// LoadProfile decodes a kube-scheduler configuration file and returns the exact KubeSchedulerProfile
// matching schedulerName. If schedulerName is not present in the file, an error is returned rather
// than falling back to another profile.
func LoadProfile(cfgPath, schedulerName string) (*config.KubeSchedulerProfile, error) {
	cfgPath = strings.TrimSpace(cfgPath)
	if cfgPath == "" {
		return nil, nil
	}
	schedulerName = strings.TrimSpace(schedulerName)
	if schedulerName == "" {
		return nil, fmt.Errorf("schedulerName must be non-empty when loading scheduler config %s", cfgPath)
	}

	data, err := os.ReadFile(cfgPath)
	if err != nil {
		return nil, fmt.Errorf("reading scheduler config %s: %w", cfgPath, err)
	}
	obj, _, err := scheme.Codecs.UniversalDecoder().Decode(data, nil, nil)
	if err != nil {
		return nil, fmt.Errorf("decoding scheduler config %s: %w", cfgPath, err)
	}
	cfg, ok := obj.(*config.KubeSchedulerConfiguration)
	if !ok {
		return nil, fmt.Errorf("unexpected scheduler config type %T in %s", obj, cfgPath)
	}

	available := make([]string, 0, len(cfg.Profiles))
	for i := range cfg.Profiles {
		name := cfg.Profiles[i].SchedulerName
		available = append(available, name)
		if name == schedulerName {
			return cfg.Profiles[i].DeepCopy(), nil
		}
	}

	return nil, fmt.Errorf("scheduler profile %q not found in %s (available profiles: [%s])",
		schedulerName, cfgPath, strings.Join(available, ", "))
}
