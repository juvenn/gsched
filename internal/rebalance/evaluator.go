package rebalance

import (
	"context"

	v1 "k8s.io/api/core/v1"
	"k8s.io/client-go/tools/cache"

	"gsched/internal/kube"
)

// PlacementEvaluation holds predicted placement scores for a pod if evicted and rescheduled.
// Scores are point-in-time predictions, not reservations.
type PlacementEvaluation struct {
	TargetScores    map[string]int64
	CurrentScore    int64
	CurrentFeasible bool
}

// PlacementEvaluator assesses where a running pod can feasibly reschedule and how candidate nodes rank.
type PlacementEvaluator interface {
	Evaluate(ctx context.Context, pod *v1.Pod, currentNode string, allowedNodes []string) (PlacementEvaluation, error)
	Reserve(pod *v1.Pod, targetNode string)
	Close()
}

// EvaluatorFactory constructs a PlacementEvaluator for a point-in-time cluster snapshot.
type EvaluatorFactory func(snap kube.ClusterSnapshot) (PlacementEvaluator, error)

// SnapshotProvider supplies point-in-time cluster snapshots and informer sync state.
type SnapshotProvider interface {
	Snapshot() (kube.ClusterSnapshot, error)
	Synced() []cache.InformerSynced
}
