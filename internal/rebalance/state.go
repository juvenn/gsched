package rebalance

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
)

const (
	stateSchemaVersion   = 1
	stateConfigMapSuffix = "-state"
	stateDataKey         = "state.json"
)

// OperationPhase tracks the lifecycle of the single outstanding rebalance operation.
type OperationPhase string

const (
	// PhasePrepared means intent was persisted prior to eviction; eviction may or may not have occurred.
	PhasePrepared OperationPhase = "Prepared"
	// PhaseWaitingRecovery means eviction was accepted and the controller is observing workload recovery.
	PhaseWaitingRecovery OperationPhase = "WaitingRecovery"
)

// ObjectIdentity uniquely identifies a Kubernetes object across name reuse.
type ObjectIdentity struct {
	Kind      string    `json:"kind"`
	Namespace string    `json:"namespace"`
	Name      string    `json:"name"`
	UID       types.UID `json:"uid"`
}

// RebalanceOperation records the intent, assumptions, and recovery deadline for one rebalance move.
type RebalanceOperation struct {
	ID    string         `json:"id"`
	Phase OperationPhase `json:"phase"`

	Workload ObjectIdentity `json:"workload"`
	Pod      ObjectIdentity `json:"pod"`

	SourceNode   string `json:"sourceNode"`
	ExpectedNode string `json:"expectedNode"` // Prediction, not reservation.

	Reason           string  `json:"reason"`
	Explanation      string  `json:"explanation,omitempty"`
	HourlySavingsUSD float64 `json:"hourlySavingsUSD"`

	WorkloadGeneration int64 `json:"workloadGeneration"`
	DesiredReplicas    int32 `json:"desiredReplicas"`

	CreatedAt          metav1.Time  `json:"createdAt"`
	DeadlineAt         metav1.Time  `json:"deadlineAt"`
	EvictionAcceptedAt *metav1.Time `json:"evictionAcceptedAt,omitempty"`
}

// RebalanceState is the singleton state persisted in the rebalancer ConfigMap.
type RebalanceState struct {
	Version        int                 `json:"version"`
	Active         *RebalanceOperation `json:"active,omitempty"`
	NextEligibleAt *metav1.Time        `json:"nextEligibleAt,omitempty"`
}

// stateRecord pairs decoded state with its backing ConfigMap for ResourceVersion-checked updates.
type stateRecord struct {
	state RebalanceState
	cm    *v1.ConfigMap
}

type stateStore struct {
	client    kubernetes.Interface
	namespace string
	name      string
}

func newStateStore(client kubernetes.Interface, leaseNamespace, leaseName string) *stateStore {
	ns := strings.TrimSpace(leaseNamespace)
	if ns == "" {
		ns = "kube-system"
	}
	name := strings.TrimSpace(leaseName)
	if name == "" {
		name = "gsched-rebalancer"
	}
	return &stateStore{
		client:    client,
		namespace: ns,
		name:      name + stateConfigMapSuffix,
	}
}

func (s *stateStore) load(ctx context.Context) (*stateRecord, error) {
	cm, err := s.client.CoreV1().ConfigMaps(s.namespace).Get(ctx, s.name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return &stateRecord{
				state: RebalanceState{Version: stateSchemaVersion},
			}, nil
		}
		return nil, fmt.Errorf("reading rebalancer state configmap %s/%s: %w", s.namespace, s.name, err)
	}

	raw := strings.TrimSpace(cm.Data[stateDataKey])
	if raw == "" {
		return &stateRecord{
			state: RebalanceState{Version: stateSchemaVersion},
			cm:    cm.DeepCopy(),
		}, nil
	}

	var st RebalanceState
	if err := json.Unmarshal([]byte(raw), &st); err != nil {
		return nil, fmt.Errorf("decoding %s in configmap %s/%s: %w", stateDataKey, s.namespace, s.name, err)
	}
	if st.Version == 0 {
		st.Version = stateSchemaVersion
	}
	return &stateRecord{
		state: st,
		cm:    cm.DeepCopy(),
	}, nil
}

// save persists rec.state to the backing ConfigMap using Create (if absent) or
// ResourceVersion-checked Update (if present), updating rec.cm with the server's latest object.
func (s *stateStore) save(ctx context.Context, rec *stateRecord) error {
	rec.state.Version = stateSchemaVersion
	encoded, err := json.MarshalIndent(rec.state, "", "  ")
	if err != nil {
		return fmt.Errorf("encoding rebalancer state: %w", err)
	}

	if rec.cm == nil {
		cm := &v1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      s.name,
				Namespace: s.namespace,
			},
			Data: map[string]string{
				stateDataKey: string(encoded),
			},
		}
		created, err := s.client.CoreV1().ConfigMaps(s.namespace).Create(ctx, cm, metav1.CreateOptions{})
		if err != nil {
			return fmt.Errorf("creating rebalancer state configmap %s/%s: %w", s.namespace, s.name, err)
		}
		rec.cm = created.DeepCopy()
		return nil
	}

	toUpdate := rec.cm.DeepCopy()
	if toUpdate.Data == nil {
		toUpdate.Data = make(map[string]string, 1)
	}
	toUpdate.Data[stateDataKey] = string(encoded)

	updated, err := s.client.CoreV1().ConfigMaps(s.namespace).Update(ctx, toUpdate, metav1.UpdateOptions{})
	if err != nil {
		return fmt.Errorf("updating rebalancer state configmap %s/%s: %w", s.namespace, s.name, err)
	}
	rec.cm = updated.DeepCopy()
	return nil
}
