package kube

import (
	"fmt"

	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/informers"
	appslisters "k8s.io/client-go/listers/apps/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	storagelisters "k8s.io/client-go/listers/storage/v1"
	"k8s.io/client-go/tools/cache"
)

// ClusterObserver reads point-in-time ClusterSnapshots from shared client-go informer caches.
type ClusterObserver struct {
	podLister         corelisters.PodLister
	nodeLister        corelisters.NodeLister
	deployLister      appslisters.DeploymentLister
	rsLister          appslisters.ReplicaSetLister
	svcLister         corelisters.ServiceLister
	rcLister          corelisters.ReplicationControllerLister
	stsLister         appslisters.StatefulSetLister
	nsLister          corelisters.NamespaceLister
	pvcLister         corelisters.PersistentVolumeClaimLister
	pvLister          corelisters.PersistentVolumeLister
	scLister          storagelisters.StorageClassLister
	csiNodeLister     storagelisters.CSINodeLister
	csiDriverLister   storagelisters.CSIDriverLister
	csiCapacityLister storagelisters.CSIStorageCapacityLister
	vaLister          storagelisters.VolumeAttachmentLister
	synced            []cache.InformerSynced
}

// NewClusterObserver registers the informers needed for placement and rebalance observations
// on informerFactory before the factory is started.
func NewClusterObserver(informerFactory informers.SharedInformerFactory) *ClusterObserver {
	podInformer := informerFactory.Core().V1().Pods()
	nodeInformer := informerFactory.Core().V1().Nodes()
	deployInformer := informerFactory.Apps().V1().Deployments()
	rsInformer := informerFactory.Apps().V1().ReplicaSets()
	svcInformer := informerFactory.Core().V1().Services()
	rcInformer := informerFactory.Core().V1().ReplicationControllers()
	stsInformer := informerFactory.Apps().V1().StatefulSets()
	nsInformer := informerFactory.Core().V1().Namespaces()
	pvcInformer := informerFactory.Core().V1().PersistentVolumeClaims()
	pvInformer := informerFactory.Core().V1().PersistentVolumes()
	scInformer := informerFactory.Storage().V1().StorageClasses()
	csiNodeInformer := informerFactory.Storage().V1().CSINodes()
	csiDriverInformer := informerFactory.Storage().V1().CSIDrivers()
	csiCapacityInformer := informerFactory.Storage().V1().CSIStorageCapacities()
	vaInformer := informerFactory.Storage().V1().VolumeAttachments()

	return &ClusterObserver{
		podLister:         podInformer.Lister(),
		nodeLister:        nodeInformer.Lister(),
		deployLister:      deployInformer.Lister(),
		rsLister:          rsInformer.Lister(),
		svcLister:         svcInformer.Lister(),
		rcLister:          rcInformer.Lister(),
		stsLister:         stsInformer.Lister(),
		nsLister:          nsInformer.Lister(),
		pvcLister:         pvcInformer.Lister(),
		pvLister:          pvInformer.Lister(),
		scLister:          scInformer.Lister(),
		csiNodeLister:     csiNodeInformer.Lister(),
		csiDriverLister:   csiDriverInformer.Lister(),
		csiCapacityLister: csiCapacityInformer.Lister(),
		vaLister:          vaInformer.Lister(),
		synced: []cache.InformerSynced{
			podInformer.Informer().HasSynced,
			nodeInformer.Informer().HasSynced,
			deployInformer.Informer().HasSynced,
			rsInformer.Informer().HasSynced,
			svcInformer.Informer().HasSynced,
			rcInformer.Informer().HasSynced,
			stsInformer.Informer().HasSynced,
			nsInformer.Informer().HasSynced,
			pvcInformer.Informer().HasSynced,
			pvInformer.Informer().HasSynced,
			scInformer.Informer().HasSynced,
			csiNodeInformer.Informer().HasSynced,
			csiDriverInformer.Informer().HasSynced,
			csiCapacityInformer.Informer().HasSynced,
			vaInformer.Informer().HasSynced,
		},
	}
}

// Synced returns the InformerSynced predicates for all registered informers.
func (o *ClusterObserver) Synced() []cache.InformerSynced {
	if o == nil {
		return nil
	}
	return o.synced
}

// Snapshot reads a point-in-time ClusterSnapshot from the underlying informer listers.
func (o *ClusterObserver) Snapshot() (ClusterSnapshot, error) {
	var snap ClusterSnapshot
	var err error

	if o.nodeLister != nil {
		if snap.Nodes, err = o.nodeLister.List(labels.Everything()); err != nil {
			return snap, fmt.Errorf("listing nodes: %w", err)
		}
	}
	if o.podLister != nil {
		if snap.Pods, err = o.podLister.List(labels.Everything()); err != nil {
			return snap, fmt.Errorf("listing pods: %w", err)
		}
	}
	if o.deployLister != nil {
		if snap.Deployments, err = o.deployLister.List(labels.Everything()); err != nil {
			return snap, fmt.Errorf("listing deployments: %w", err)
		}
	}
	if o.rsLister != nil {
		if snap.ReplicaSets, err = o.rsLister.List(labels.Everything()); err != nil {
			return snap, fmt.Errorf("listing replicasets: %w", err)
		}
	}
	if o.svcLister != nil {
		if snap.Services, err = o.svcLister.List(labels.Everything()); err != nil {
			return snap, fmt.Errorf("listing services: %w", err)
		}
	}
	if o.rcLister != nil {
		if snap.ReplicationControllers, err = o.rcLister.List(labels.Everything()); err != nil {
			return snap, fmt.Errorf("listing replicationcontrollers: %w", err)
		}
	}
	if o.stsLister != nil {
		if snap.StatefulSets, err = o.stsLister.List(labels.Everything()); err != nil {
			return snap, fmt.Errorf("listing statefulsets: %w", err)
		}
	}
	if o.nsLister != nil {
		if snap.Namespaces, err = o.nsLister.List(labels.Everything()); err != nil {
			return snap, fmt.Errorf("listing namespaces: %w", err)
		}
	}
	if o.pvcLister != nil {
		if snap.PVCs, err = o.pvcLister.List(labels.Everything()); err != nil {
			return snap, fmt.Errorf("listing persistentvolumeclaims: %w", err)
		}
	}
	if o.pvLister != nil {
		if snap.PVs, err = o.pvLister.List(labels.Everything()); err != nil {
			return snap, fmt.Errorf("listing persistentvolumes: %w", err)
		}
	}
	if o.scLister != nil {
		if snap.StorageClasses, err = o.scLister.List(labels.Everything()); err != nil {
			return snap, fmt.Errorf("listing storageclasses: %w", err)
		}
	}
	if o.csiNodeLister != nil {
		if snap.CSINodes, err = o.csiNodeLister.List(labels.Everything()); err != nil {
			return snap, fmt.Errorf("listing csinodes: %w", err)
		}
	}
	if o.csiDriverLister != nil {
		if snap.CSIDrivers, err = o.csiDriverLister.List(labels.Everything()); err != nil {
			return snap, fmt.Errorf("listing csidrivers: %w", err)
		}
	}
	if o.csiCapacityLister != nil {
		if snap.CSIStorageCapacities, err = o.csiCapacityLister.List(labels.Everything()); err != nil {
			return snap, fmt.Errorf("listing csistoragecapacities: %w", err)
		}
	}
	if o.vaLister != nil {
		if snap.VolumeAttachments, err = o.vaLister.List(labels.Everything()); err != nil {
			return snap, fmt.Errorf("listing volumeattachments: %w", err)
		}
	}

	return snap, nil
}
