package rebalance

import (
	"context"

	v1 "k8s.io/api/core/v1"
	"k8s.io/client-go/tools/cache"

	"gsched/internal/kube"
)

// PlacementEvaluator assesses where a running pod can feasibly reschedule and how candidate nodes rank.
// Returned scores are point-in-time predictions, not reservations.
type PlacementEvaluator interface {
	Evaluate(ctx context.Context, pod *v1.Pod, currentNode string, allowedNodes []string) (targetScores map[string]int64, currentScore int64, currentFeasible bool, err error)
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
