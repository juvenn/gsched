package kube

import (
	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
)

// ClusterSnapshot is an immutable point-in-time observation of cluster objects.
type ClusterSnapshot struct {
	Nodes                  []*v1.Node
	Pods                   []*v1.Pod
	Deployments            []*appsv1.Deployment
	ReplicaSets            []*appsv1.ReplicaSet
	Services               []*v1.Service
	ReplicationControllers []*v1.ReplicationController
	StatefulSets           []*appsv1.StatefulSet
	Namespaces             []*v1.Namespace
	PVCs                   []*v1.PersistentVolumeClaim
	PVs                    []*v1.PersistentVolume
	StorageClasses         []*storagev1.StorageClass
	CSINodes               []*storagev1.CSINode
	CSIDrivers             []*storagev1.CSIDriver
	CSIStorageCapacities   []*storagev1.CSIStorageCapacity
	VolumeAttachments      []*storagev1.VolumeAttachment
}
