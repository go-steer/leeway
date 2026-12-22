// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package report

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	dynfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/go-steer/leeway/pkg/clusters"
	"github.com/go-steer/leeway/pkg/leeway"
	"github.com/go-steer/leeway/pkg/sources/computeclass"
	"github.com/go-steer/leeway/pkg/sources/topologydrift"
)

func TestCollect_MultiCluster(t *testing.T) {
	now := time.Date(2026, 10, 16, 12, 0, 0, 0, time.UTC)

	// Cluster 1: Skewed Deployment (all 6 pods in us-east1-b despite 3 ready zones
	// and a DoNotSchedule maxSkew=1 constraint) + 1 unschedulable pod due to
	// insufficient CPU, plus a ComputeClass with all pods on its last rank.
	skewedClient, skewedDyn := buildSkewedCluster()

	// Cluster 2: Balanced Deployment (2 pods per zone across 3 zones).
	balancedClient := buildBalancedCluster()

	targets := []clusters.Cluster{
		{Identity: clusters.Identity{Cluster: "gke-prod-east"}, Profile: "flag"},
		{Identity: clusters.Identity{Cluster: "gke-prod-west"}, Profile: "flag"},
		{Identity: clusters.Identity{Cluster: "gke-unreachable"}, Profile: "flag"},
	}

	rep, err := Collect(context.Background(), targets, Options{
		Now:     now,
		All:     true,
		Timeout: 10 * time.Second,
		ClientBuilder: func(c clusters.Cluster) (kubernetes.Interface, dynamic.Interface, error) {
			switch c.Name() {
			case "gke-prod-east":
				return skewedClient, skewedDyn, nil
			case "gke-prod-west":
				return balancedClient, nil, nil
			default:
				return nil, nil, errors.New("connection refused")
			}
		},
	})
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}

	if rep.SchemaVersion != SchemaVersion {
		t.Errorf("SchemaVersion = %q, want %q", rep.SchemaVersion, SchemaVersion)
	}
	if rep.Summary.ClustersTotal != 3 {
		t.Errorf("ClustersTotal = %d, want 3", rep.Summary.ClustersTotal)
	}
	if rep.Summary.ClustersSucceeded != 2 {
		t.Errorf("ClustersSucceeded = %d, want 2", rep.Summary.ClustersSucceeded)
	}
	if rep.Summary.ClustersFailed != 1 {
		t.Errorf("ClustersFailed = %d, want 1", rep.Summary.ClustersFailed)
	}

	// Verify Cluster 1 (gke-prod-east)
	east := rep.Clusters[0]
	if east.Status != StatusOK {
		t.Fatalf("east.Status = %q (%s), want %q", east.Status, east.Error, StatusOK)
	}
	if len(east.Domains[corev1.LabelTopologyZone]) != 3 {
		t.Errorf("east zones = %d, want 3", len(east.Domains[corev1.LabelTopologyZone]))
	}
	if len(east.TopologyFindings) == 0 {
		t.Fatal("expected at least 1 topology finding in gke-prod-east, got 0")
	}
	f := east.TopologyFindings[0]
	if f.Kind != leeway.KindContractViolated {
		t.Errorf("finding.Kind = %q, want %q", f.Kind, leeway.KindContractViolated)
	}
	if f.SuspectedCause != leeway.CauseCapacityShortfall {
		t.Errorf("finding.SuspectedCause = %q, want %q", f.SuspectedCause, leeway.CauseCapacityShortfall)
	}
	if len(east.ComputeClasses) != 1 {
		t.Fatalf("east.ComputeClasses = %d, want 1", len(east.ComputeClasses))
	}
	if len(east.RankFindings) == 0 {
		t.Fatal("expected at least 1 rank finding in gke-prod-east, got 0")
	}

	// Verify Cluster 2 (gke-prod-west) has 0 findings but includes evaluated Subjects (--all)
	west := rep.Clusters[1]
	if west.Status != StatusOK {
		t.Fatalf("west.Status = %q (%s), want %q", west.Status, west.Error, StatusOK)
	}
	if len(west.TopologyFindings) != 0 {
		t.Errorf("west.TopologyFindings = %d, want 0", len(west.TopologyFindings))
	}
	if len(west.Subjects) == 0 {
		t.Error("expected west.Subjects to be populated when All=true")
	}

	// Verify Cluster 3 (gke-unreachable)
	dead := rep.Clusters[2]
	if dead.Status != StatusError {
		t.Errorf("dead.Status = %q, want %q", dead.Status, StatusError)
	}

	// Verify JSON serialization round-trips cleanly
	raw, err := json.Marshal(rep)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	var decoded Report
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if decoded.Summary.TopologyFindings != rep.Summary.TopologyFindings {
		t.Errorf("round-trip TopologyFindings = %d, want %d", decoded.Summary.TopologyFindings, rep.Summary.TopologyFindings)
	}
}

// TestCollect_CauseAttribution exercises one two-zone cluster holding four
// workloads, each skewed by a different mechanism, and checks that the
// snapshot pipeline attributes each one to the right SuspectedCause and
// RemediationKind:
//
//   - affinity-pinned-api: a zone topologySpreadConstraint contradicted by a
//     required nodeAffinity on the same key → constraint_ignored, manifest_patch.
//   - zonal-pv-store: StatefulSet replicas held in one zone by zonal
//     PersistentVolumes → volume_pinning, storage_topology.
//   - cpu-starved-worker: a DoNotSchedule constraint whose remaining replicas
//     are Pending on Insufficient cpu → domain_capacity_shortfall, cluster_capacity.
//   - pool-pinned-filler: a nodeSelector onto a single-zone node pool, which
//     is honoured as intent and must produce no finding at all.
func TestCollect_CauseAttribution(t *testing.T) {
	now := time.Date(2026, 10, 19, 12, 0, 0, 0, time.UTC)
	client := buildAttributionCluster()

	targets := []clusters.Cluster{
		{Identity: clusters.Identity{Cluster: "gke-two-zone"}, Profile: "flag"},
	}

	rep, err := Collect(context.Background(), targets, Options{
		Now:     now,
		Timeout: 10 * time.Second,
		ClientBuilder: func(c clusters.Cluster) (kubernetes.Interface, dynamic.Interface, error) {
			return client, nil, nil
		},
	})
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if len(rep.Clusters) != 1 || rep.Clusters[0].Status != StatusOK {
		t.Fatalf("Clusters = %+v, want 1 OK cluster", rep.Clusters)
	}

	byWorkload := make(map[string]leeway.Finding)
	for _, f := range rep.Clusters[0].TopologyFindings {
		if f.TopologyKey == corev1.LabelTopologyZone {
			byWorkload[f.Subject.Name] = f
		}
	}

	if _, bad := byWorkload["pool-pinned-filler"]; bad {
		t.Errorf("pool-pinned-filler should not be flagged as topology drift (intentionally pinned to default-pool)")
	}

	// 1. affinity-pinned-api: required nodeAffinity conflicts with the zone spread constraint.
	apiFinding, ok := byWorkload["affinity-pinned-api"]
	if !ok {
		t.Fatalf("expected topology finding for affinity-pinned-api, got findings: %+v", byWorkload)
	}
	if apiFinding.SuspectedCause != leeway.CauseConstraintIgnored {
		t.Errorf("affinity-pinned-api SuspectedCause = %q, want %q", apiFinding.SuspectedCause, leeway.CauseConstraintIgnored)
	}
	if apiFinding.Remediation == nil || apiFinding.Remediation.Kind != leeway.RemediationManifestPatch {
		t.Errorf("affinity-pinned-api Remediation = %+v, want %q", apiFinding.Remediation, leeway.RemediationManifestPatch)
	}

	// 2. zonal-pv-store: replicas pinned to one zone by zonal PersistentVolumes.
	storeFinding, ok := byWorkload["zonal-pv-store"]
	if !ok {
		t.Fatalf("expected topology finding for zonal-pv-store, got findings: %+v", byWorkload)
	}
	if storeFinding.SuspectedCause != leeway.CauseVolumePinning {
		t.Errorf("zonal-pv-store SuspectedCause = %q, want %q", storeFinding.SuspectedCause, leeway.CauseVolumePinning)
	}
	if storeFinding.Remediation == nil || storeFinding.Remediation.Kind != leeway.RemediationStorageTopology {
		t.Errorf("zonal-pv-store Remediation = %+v, want %q", storeFinding.Remediation, leeway.RemediationStorageTopology)
	}

	// 3. cpu-starved-worker: DoNotSchedule constraint with replicas Pending on Insufficient cpu.
	workerFinding, ok := byWorkload["cpu-starved-worker"]
	if !ok {
		t.Fatalf("expected topology finding for cpu-starved-worker, got findings: %+v", byWorkload)
	}
	if workerFinding.SuspectedCause != leeway.CauseCapacityShortfall {
		t.Errorf("cpu-starved-worker SuspectedCause = %q, want %q", workerFinding.SuspectedCause, leeway.CauseCapacityShortfall)
	}
	if workerFinding.Remediation == nil || workerFinding.Remediation.Kind != leeway.RemediationClusterCapacity {
		t.Errorf("cpu-starved-worker Remediation = %+v, want %q", workerFinding.Remediation, leeway.RemediationClusterCapacity)
	}
	// One Running pod and three Pending/Unschedulable ones under maxSkew 1:
	// observedSkew counts Running pods only (1 − 0), while the shortfall
	// scoring in topologydrift.ScoreAxis adds the three blocked replicas
	// before subtracting the floor ((1 + 3) − 1). excessSkew > observedSkew
	// is the intended reading of a constraint that is holding pods back, and
	// is documented in concepts/scoring-and-attribution.md.
	if workerFinding.Score.ObservedSkew != 1 || workerFinding.Score.ExcessSkew != 3 {
		t.Errorf("cpu-starved-worker score = observedSkew %d, excessSkew %d; want 1 and 3 (Pending replicas counted into the excess)",
			workerFinding.Score.ObservedSkew, workerFinding.Score.ExcessSkew)
	}
}

// TestCollect_PlatformManagedRemediation runs the cause-attribution cluster
// with each workload object labelled addonmanager.kubernetes.io/mode:
// Reconcile, through the client-go report path. Only the workload whose
// remediation was a manifest patch changes: to platform_managed, with no yaml.
// The storage and capacity remediations act on volumes and node pools, which
// the addon manager does not revert, and stay as TestCollect_CauseAttribution
// pins them without the label.
func TestCollect_PlatformManagedRemediation(t *testing.T) {
	reconciled := map[string]string{"addonmanager.kubernetes.io/mode": "Reconcile"}
	meta := func(name string) metav1.ObjectMeta {
		return metav1.ObjectMeta{Name: name, Namespace: "topology", Labels: reconciled}
	}
	client := buildAttributionCluster(
		&appsv1.Deployment{ObjectMeta: meta("affinity-pinned-api")},
		&appsv1.Deployment{ObjectMeta: meta("cpu-starved-worker")},
		&appsv1.Deployment{ObjectMeta: meta("pool-pinned-filler")},
		&appsv1.StatefulSet{ObjectMeta: meta("zonal-pv-store")},
	)

	rep, err := Collect(context.Background(), []clusters.Cluster{
		{Identity: clusters.Identity{Cluster: "gke-two-zone"}, Profile: "flag"},
	}, Options{
		Now:     time.Date(2026, 10, 19, 12, 0, 0, 0, time.UTC),
		Timeout: 10 * time.Second,
		ClientBuilder: func(c clusters.Cluster) (kubernetes.Interface, dynamic.Interface, error) {
			return client, nil, nil
		},
	})
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if len(rep.Clusters) != 1 || rep.Clusters[0].Status != StatusOK {
		t.Fatalf("Clusters = %+v, want 1 OK cluster", rep.Clusters)
	}
	byWorkload := make(map[string]leeway.Finding)
	for _, f := range rep.Clusters[0].TopologyFindings {
		if f.TopologyKey == corev1.LabelTopologyZone {
			byWorkload[f.Subject.Name] = f
		}
	}

	for name, want := range map[string]leeway.RemediationKind{
		"affinity-pinned-api": leeway.RemediationPlatformManaged,
		"zonal-pv-store":      leeway.RemediationStorageTopology,
		"cpu-starved-worker":  leeway.RemediationClusterCapacity,
	} {
		f, ok := byWorkload[name]
		if !ok {
			t.Errorf("no zone finding for %s; the label must not drop the finding", name)
			continue
		}
		if f.Remediation == nil || f.Remediation.Kind != want {
			t.Errorf("%s Remediation = %+v, want %q", name, f.Remediation, want)
		}
	}
	if rem := byWorkload["affinity-pinned-api"].Remediation; rem != nil {
		if rem.YAML != "" || rem.Command != "" {
			t.Errorf("affinity-pinned-api platform_managed carries yaml %q / command %q, want neither", rem.YAML, rem.Command)
		}
		if !strings.Contains(rem.Summary, "nodeAffinity/nodeSelector") {
			t.Errorf("affinity-pinned-api platform_managed summary = %q, want conflicting nodeAffinity/nodeSelector diagnosis", rem.Summary)
		}
	}
	if _, bad := byWorkload["pool-pinned-filler"]; bad {
		t.Error("pool-pinned-filler is flagged; the label must not create a finding")
	}
}

// buildAttributionCluster builds TestCollect_CauseAttribution's cluster, plus
// any extra objects (the workload objects, which it otherwise omits).
func buildAttributionCluster(extra ...runtime.Object) kubernetes.Interface {
	nodeA := makeReadyNode("gke-two-zone-default-pool-1", "us-central1-a", "us-central1", "", "", "e2-small")
	nodeA.Labels["cloud.google.com/gke-nodepool"] = "default-pool"
	nodeA.Labels["topology.gke.io/zone"] = "us-central1-a"
	nodeA.Status.Allocatable[corev1.ResourceCPU] = resource.MustParse("940m")

	nodeB := makeReadyNode("gke-two-zone-second-zone-pool-1", "us-central1-b", "us-central1", "", "", "e2-standard-2")
	nodeB.Labels["cloud.google.com/gke-nodepool"] = "second-zone-pool"
	nodeB.Labels["topology.gke.io/zone"] = "us-central1-b"
	nodeB.Status.Allocatable[corev1.ResourceCPU] = resource.MustParse("1930m")

	isController := true
	ns := "topology"

	fillerRS := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pool-pinned-filler-rs",
			Namespace: ns,
			UID:       types.UID("rs-filler"),
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "Deployment",
				Name:       "pool-pinned-filler",
				UID:        types.UID("dep-filler"),
				Controller: &isController,
			}},
		},
	}
	apiRS := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "affinity-pinned-api-rs",
			Namespace: ns,
			UID:       types.UID("rs-api"),
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "Deployment",
				Name:       "affinity-pinned-api",
				UID:        types.UID("dep-api"),
				Controller: &isController,
			}},
		},
	}
	workerRS := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "cpu-starved-worker-rs",
			Namespace: ns,
			UID:       types.UID("rs-worker"),
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "Deployment",
				Name:       "cpu-starved-worker",
				UID:        types.UID("dep-worker"),
				Controller: &isController,
			}},
		},
	}

	var objs []runtime.Object
	objs = append(objs, nodeA, nodeB, fillerRS, apiRS, workerRS)

	// 1. pool-pinned-filler: 6 pods in us-central1-a via nodeSelector on gke-nodepool
	for i := 0; i < 6; i++ {
		objs = append(objs, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pool-pinned-filler-" + string(rune('a'+i)),
				Namespace: ns,
				UID:       types.UID("filler-" + string(rune('a'+i))),
				Labels:    map[string]string{"app": "pool-pinned-filler"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1",
					Kind:       "ReplicaSet",
					Name:       "pool-pinned-filler-rs",
					UID:        types.UID("rs-filler"),
					Controller: &isController,
				}},
			},
			Spec: corev1.PodSpec{
				NodeName:     nodeA.Name,
				NodeSelector: map[string]string{"cloud.google.com/gke-nodepool": "default-pool"},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		})
	}

	// 2. affinity-pinned-api: 2 pods in us-central1-a with conflicting zone nodeAffinity + zone TSC
	for i := 0; i < 2; i++ {
		objs = append(objs, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "affinity-pinned-api-" + string(rune('a'+i)),
				Namespace: ns,
				UID:       types.UID("api-" + string(rune('a'+i))),
				Labels:    map[string]string{"app": "affinity-pinned-api"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1",
					Kind:       "ReplicaSet",
					Name:       "affinity-pinned-api-rs",
					UID:        types.UID("rs-api"),
					Controller: &isController,
				}},
			},
			Spec: corev1.PodSpec{
				NodeName: nodeA.Name,
				Affinity: &corev1.Affinity{
					NodeAffinity: &corev1.NodeAffinity{
						RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
							NodeSelectorTerms: []corev1.NodeSelectorTerm{{
								MatchExpressions: []corev1.NodeSelectorRequirement{{
									Key:      corev1.LabelTopologyZone,
									Operator: corev1.NodeSelectorOpIn,
									Values:   []string{"us-central1-a"},
								}},
							}},
						},
					},
				},
				TopologySpreadConstraints: []corev1.TopologySpreadConstraint{{
					MaxSkew:           1,
					TopologyKey:       corev1.LabelTopologyZone,
					WhenUnsatisfiable: corev1.ScheduleAnyway,
					LabelSelector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"app": "affinity-pinned-api"},
					},
				}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		})
	}

	// 3. zonal-pv-store: StatefulSet with 2 pods bound to GKE PD CSI zonal PVs (topology.gke.io/zone)
	for i := 0; i < 2; i++ {
		suffix := string(rune('0' + i))
		pvcName := "data-zonal-pv-store-" + suffix
		pvName := "pv-zonal-pv-store-" + suffix
		objs = append(objs,
			&corev1.PersistentVolumeClaim{
				ObjectMeta: metav1.ObjectMeta{Name: pvcName, Namespace: ns},
				Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: pvName},
			},
			&corev1.PersistentVolume{
				ObjectMeta: metav1.ObjectMeta{Name: pvName},
				Spec: corev1.PersistentVolumeSpec{
					NodeAffinity: &corev1.VolumeNodeAffinity{
						Required: &corev1.NodeSelector{
							NodeSelectorTerms: []corev1.NodeSelectorTerm{{
								MatchExpressions: []corev1.NodeSelectorRequirement{{
									Key:      "topology.gke.io/zone",
									Operator: corev1.NodeSelectorOpIn,
									Values:   []string{"us-central1-a"},
								}},
							}},
						},
					},
				},
			},
			&corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "zonal-pv-store-" + suffix,
					Namespace: ns,
					UID:       types.UID("store-" + suffix),
					Labels:    map[string]string{"app": "zonal-pv-store"},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "apps/v1",
						Kind:       "StatefulSet",
						Name:       "zonal-pv-store",
						UID:        types.UID("sts-store"),
						Controller: &isController,
					}},
				},
				Spec: corev1.PodSpec{
					NodeName: nodeA.Name,
					Volumes: []corev1.Volume{{
						Name: "data",
						VolumeSource: corev1.VolumeSource{
							PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: pvcName},
						},
					}},
					TopologySpreadConstraints: []corev1.TopologySpreadConstraint{{
						MaxSkew:           1,
						TopologyKey:       corev1.LabelHostname,
						WhenUnsatisfiable: corev1.ScheduleAnyway,
						LabelSelector: &metav1.LabelSelector{
							MatchLabels: map[string]string{"app": "zonal-pv-store"},
						},
					}},
				},
				Status: corev1.PodStatus{Phase: corev1.PodRunning},
			},
		)
	}

	// 4. cpu-starved-worker: 1 Running pod in us-central1-b + 3 Pending Unschedulable pods
	objs = append(objs, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "cpu-starved-worker-running",
			Namespace: ns,
			UID:       types.UID("worker-run-0"),
			Labels:    map[string]string{"app": "cpu-starved-worker"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "ReplicaSet",
				Name:       "cpu-starved-worker-rs",
				UID:        types.UID("rs-worker"),
				Controller: &isController,
			}},
		},
		Spec: corev1.PodSpec{
			NodeName: nodeB.Name,
			TopologySpreadConstraints: []corev1.TopologySpreadConstraint{{
				MaxSkew:           1,
				TopologyKey:       corev1.LabelTopologyZone,
				WhenUnsatisfiable: corev1.DoNotSchedule,
				LabelSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{"app": "cpu-starved-worker"},
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	})
	for i := 0; i < 3; i++ {
		objs = append(objs, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "cpu-starved-worker-pending-" + string(rune('a'+i)),
				Namespace: ns,
				UID:       types.UID("worker-pend-" + string(rune('a'+i))),
				Labels:    map[string]string{"app": "cpu-starved-worker"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1",
					Kind:       "ReplicaSet",
					Name:       "cpu-starved-worker-rs",
					UID:        types.UID("rs-worker"),
					Controller: &isController,
				}},
			},
			Spec: corev1.PodSpec{
				TopologySpreadConstraints: []corev1.TopologySpreadConstraint{{
					MaxSkew:           1,
					TopologyKey:       corev1.LabelTopologyZone,
					WhenUnsatisfiable: corev1.DoNotSchedule,
					LabelSelector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"app": "cpu-starved-worker"},
					},
				}},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodPending,
				Conditions: []corev1.PodCondition{{
					Type:    corev1.PodScheduled,
					Status:  corev1.ConditionFalse,
					Reason:  corev1.PodReasonUnschedulable,
					Message: "0/2 nodes are available: 1 Insufficient cpu, 1 node(s) didn't match pod topology spread constraints.",
				}},
			},
		})
	}

	objs = append(objs, extra...)
	return kubefake.NewSimpleClientset(objs...)
}

func buildSkewedCluster() (kubernetes.Interface, dynamic.Interface) {
	nodes := []runtime.Object{
		makeReadyNode("node-a1", "us-east1-a", "us-east1", "gold", "0", "n2-standard-4"),
		makeReadyNode("node-a2", "us-east1-a", "us-east1", "gold", "0", "n2-standard-4"),
		makeReadyNode("node-b1", "us-east1-b", "us-east1", "gold", "1", "e2-standard-4"),
		makeReadyNode("node-b2", "us-east1-b", "us-east1", "gold", "1", "e2-standard-4"),
		makeReadyNode("node-c1", "us-east1-c", "us-east1", "gold", "0", "n2-standard-4"),
		makeReadyNode("node-c2", "us-east1-c", "us-east1", "gold", "0", "n2-standard-4"),
	}

	isController := true
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "checkout-rs",
			Namespace: "prod",
			UID:       types.UID("rs-1"),
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "Deployment",
				Name:       "checkout",
				UID:        types.UID("dep-1"),
				Controller: &isController,
			}},
		},
	}

	var pods []runtime.Object
	for i := 0; i < 6; i++ {
		nodeName := "node-b1"
		if i%2 == 1 {
			nodeName = "node-b2"
		}
		pods = append(pods, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "checkout-pod-" + string(rune('a'+i)),
				Namespace: "prod",
				UID:       types.UID("pod-" + string(rune('a'+i))),
				Labels:    map[string]string{"app": "checkout"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1",
					Kind:       "ReplicaSet",
					Name:       "checkout-rs",
					UID:        types.UID("rs-1"),
					Controller: &isController,
				}},
			},
			Spec: corev1.PodSpec{
				NodeName: nodeName,
				NodeSelector: map[string]string{
					"cloud.google.com/compute-class": "gold",
				},
				TopologySpreadConstraints: []corev1.TopologySpreadConstraint{{
					MaxSkew:           1,
					TopologyKey:       corev1.LabelTopologyZone,
					WhenUnsatisfiable: corev1.DoNotSchedule,
					LabelSelector: &metav1.LabelSelector{
						MatchLabels: map[string]string{"app": "checkout"},
					},
				}},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
			},
		})
	}

	// Add 1 pending unschedulable pod citing Insufficient cpu
	pods = append(pods, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "checkout-pod-pending",
			Namespace: "prod",
			UID:       types.UID("pod-pending-1"),
			Labels:    map[string]string{"app": "checkout"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "ReplicaSet",
				Name:       "checkout-rs",
				UID:        types.UID("rs-1"),
				Controller: &isController,
			}},
		},
		Spec: corev1.PodSpec{
			NodeSelector: map[string]string{
				"cloud.google.com/compute-class": "gold",
			},
			TopologySpreadConstraints: []corev1.TopologySpreadConstraint{{
				MaxSkew:           1,
				TopologyKey:       corev1.LabelTopologyZone,
				WhenUnsatisfiable: corev1.DoNotSchedule,
				LabelSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{"app": "checkout"},
				},
			}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
			Conditions: []corev1.PodCondition{{
				Type:    corev1.PodScheduled,
				Status:  corev1.ConditionFalse,
				Reason:  corev1.PodReasonUnschedulable,
				Message: "0/6 nodes are available: 2 Insufficient cpu, 4 node(s) didn't match pod topology spread constraints.",
			}},
		},
	})

	var objs []runtime.Object
	objs = append(objs, nodes...)
	objs = append(objs, rs)
	objs = append(objs, pods...)
	client := kubefake.NewSimpleClientset(objs...)
	client.Resources = []*metav1.APIResourceList{{
		GroupVersion: "cloud.google.com/v1",
		APIResources: []metav1.APIResource{{
			Name:       "computeclasses",
			Kind:       "ComputeClass",
			Namespaced: false,
		}},
	}}

	cc := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": "cloud.google.com/v1",
			"kind":       "ComputeClass",
			"metadata": map[string]any{
				"name": "gold",
			},
			"spec": map[string]any{
				"priorities": []any{
					map[string]any{"machineFamily": "n2"},
					map[string]any{"machineFamily": "e2"},
				},
			},
		},
	}
	scheme := runtime.NewScheme()
	dyn := dynfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		computeclass.ComputeClassGVR(): "ComputeClassList",
	}, cc)

	return client, dyn
}

func buildBalancedCluster() kubernetes.Interface {
	nodes := []runtime.Object{
		makeReadyNode("node-a", "us-west1-a", "us-west1", "", "", "n2-standard-4"),
		makeReadyNode("node-b", "us-west1-b", "us-west1", "", "", "n2-standard-4"),
		makeReadyNode("node-c", "us-west1-c", "us-west1", "", "", "n2-standard-4"),
	}
	isController := true
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "frontend-rs",
			Namespace: "default",
			UID:       types.UID("rs-west"),
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "Deployment",
				Name:       "frontend",
				UID:        types.UID("dep-west"),
				Controller: &isController,
			}},
		},
	}

	zones := []string{"node-a", "node-b", "node-c", "node-a", "node-b", "node-c"}
	var pods []runtime.Object
	for i, n := range zones {
		pods = append(pods, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "frontend-" + string(rune('a'+i)),
				Namespace: "default",
				UID:       types.UID("west-pod-" + string(rune('a'+i))),
				Labels:    map[string]string{"app": "frontend"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1",
					Kind:       "ReplicaSet",
					Name:       "frontend-rs",
					UID:        types.UID("rs-west"),
					Controller: &isController,
				}},
			},
			Spec: corev1.PodSpec{
				NodeName: n,
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
			},
		})
	}
	var objs []runtime.Object
	objs = append(objs, nodes...)
	objs = append(objs, rs)
	objs = append(objs, pods...)
	return kubefake.NewSimpleClientset(objs...)
}

func makeReadyNode(name, zone, region, cc, priorityIdx, instanceType string) *corev1.Node {
	labels := map[string]string{
		corev1.LabelTopologyZone:   zone,
		corev1.LabelTopologyRegion: region,
		corev1.LabelHostname:       name,
	}
	if cc != "" {
		labels["cloud.google.com/compute-class"] = cc
	}
	if instanceType != "" {
		labels[corev1.LabelInstanceTypeStable] = instanceType
	}
	var annotations map[string]string
	if priorityIdx != "" {
		annotations = map[string]string{"ccc_priority_index": priorityIdx}
	}
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Labels:      labels,
			Annotations: annotations,
		},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{
				Type:   corev1.NodeReady,
				Status: corev1.ConditionTrue,
			}},
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("4"),
				corev1.ResourceMemory: resource.MustParse("16Gi"),
			},
		},
	}
}

func TestCollect_SelectorConfinedTierC(t *testing.T) {
	now := time.Date(2026, 10, 19, 12, 0, 0, 0, time.UTC)
	client := buildAttributionCluster()
	targets := []clusters.Cluster{
		{Identity: clusters.Identity{Cluster: "gke-two-zone"}, Profile: "flag"},
	}

	// Default (TopologyTierC=false) with All=true: pool-pinned-filler stays out
	// of TopologyFindings, while Subjects records selector_confined with empty
	// tier/severity.
	defaultRep, err := Collect(context.Background(), targets, Options{
		Now:     now,
		All:     true,
		Timeout: 10 * time.Second,
		ClientBuilder: func(c clusters.Cluster) (kubernetes.Interface, dynamic.Interface, error) {
			return client, nil, nil
		},
	})
	if err != nil {
		t.Fatalf("Collect (default): %v", err)
	}
	for _, f := range defaultRep.Clusters[0].TopologyFindings {
		if f.Subject.Name == "pool-pinned-filler" {
			t.Fatalf("pool-pinned-filler unexpectedly emitted with TopologyTierC=false: %+v", f)
		}
	}
	var foundSubject bool
	for _, f := range defaultRep.Clusters[0].Subjects {
		if f.Subject.Name == "pool-pinned-filler" && f.TopologyKey == corev1.LabelTopologyZone {
			foundSubject = true
			if f.SuspectedCause != leeway.CauseSelectorConfined {
				t.Errorf("Subjects pool-pinned-filler SuspectedCause = %q, want %q", f.SuspectedCause, leeway.CauseSelectorConfined)
			}
			if f.Tier != "" || f.Severity != "" || f.Remediation != nil {
				t.Errorf("Subjects non-signaled row should keep empty tier/severity and nil remediation, got tier=%q sev=%q rem=%+v",
					f.Tier, f.Severity, f.Remediation)
			}
		}
	}
	if !foundSubject {
		t.Error("expected pool-pinned-filler zone row in Subjects when All=true")
	}

	// Opt-in (TopologyTierC=true): pool-pinned-filler surfaces in TopologyFindings
	// at Tier C / info with CauseSelectorConfined and RemediationClusterNodes.
	tierCRep, err := Collect(context.Background(), targets, Options{
		Now:           now,
		TopologyTierC: true,
		Timeout:       10 * time.Second,
		ClientBuilder: func(c clusters.Cluster) (kubernetes.Interface, dynamic.Interface, error) {
			return client, nil, nil
		},
	})
	if err != nil {
		t.Fatalf("Collect (TopologyTierC=true): %v", err)
	}
	var confined *leeway.Finding
	for i := range tierCRep.Clusters[0].TopologyFindings {
		f := &tierCRep.Clusters[0].TopologyFindings[i]
		if f.Subject.Name == "pool-pinned-filler" && f.TopologyKey == corev1.LabelTopologyZone {
			confined = f
			break
		}
	}
	if confined == nil {
		t.Fatalf("expected pool-pinned-filler zone finding when TopologyTierC=true, got: %+v", tierCRep.Clusters[0].TopologyFindings)
	}
	if confined.Kind != leeway.KindPlacementDrift {
		t.Errorf("Kind = %q, want %q", confined.Kind, leeway.KindPlacementDrift)
	}
	if confined.Tier != "C" || confined.Severity != "info" {
		t.Errorf("Tier/Severity = %q/%q, want C/info", confined.Tier, confined.Severity)
	}
	if confined.SuspectedCause != leeway.CauseSelectorConfined {
		t.Errorf("SuspectedCause = %q, want %q", confined.SuspectedCause, leeway.CauseSelectorConfined)
	}
	if len(confined.UntestedCauses) != 0 {
		t.Errorf("UntestedCauses = %v, want empty", confined.UntestedCauses)
	}
	wantFactor := "nodeSelector cloud.google.com/gke-nodepool=default-pool confines placement to 1 of 2 usable domains on topology.kubernetes.io/zone"
	if len(confined.ContributingFactors) == 0 || confined.ContributingFactors[0] != wantFactor {
		t.Errorf("ContributingFactors = %v, want first factor %q", confined.ContributingFactors, wantFactor)
	}
	if confined.Remediation == nil || confined.Remediation.Kind != leeway.RemediationClusterNodes {
		t.Errorf("Remediation = %+v, want %q", confined.Remediation, leeway.RemediationClusterNodes)
	}
}

// TestCollect_FetchViaKubectlPagedReads drives fetchViaKubectl against a fake
// kubectl: built-in kinds are paged through `get --raw` (a continue token
// carried across pages, a proxy-truncated page and a page whose JSON ends
// early each retried at half the size, a forbidden best-effort list skipped),
// while the LeewayPolicy CRD keeps the typed read and its per-namespace
// fallback.
func TestCollect_FetchViaKubectlPagedReads(t *testing.T) {
	tmpDir := t.TempDir()
	logFile := filepath.Join(tmpDir, "kubectl.log")
	kubectlBin := filepath.Join(tmpDir, "kubectl")

	script := `#!/usr/bin/env bash
set -euo pipefail
echo "$*" >> "` + logFile + `"

args="$*"
case "$args" in
  *"get --raw /api/v1/nodes?limit=250")
    cat <<'EOF'
{"apiVersion":"v1","kind":"NodeList","metadata":{},"items":[
  {"metadata":{"name":"node-a","labels":{"topology.kubernetes.io/zone":"us-central1-a","topology.kubernetes.io/region":"us-central1","kubernetes.io/hostname":"node-a"}},"status":{"conditions":[{"type":"Ready","status":"True"}],"allocatable":{"cpu":"4","memory":"16Gi"}}},
  {"metadata":{"name":"node-b","labels":{"topology.kubernetes.io/zone":"us-central1-b","topology.kubernetes.io/region":"us-central1","kubernetes.io/hostname":"node-b"}},"status":{"conditions":[{"type":"Ready","status":"True"}],"allocatable":{"cpu":"4","memory":"16Gi"}}}
]}
EOF
    ;;
  *"get --raw /api/v1/pods?limit=250")
    cat <<'EOF'
{"apiVersion":"v1","kind":"PodList","metadata":{"continue":"c1+/="},"items":[
  {"metadata":{"name":"api-0","namespace":"ns-a","uid":"uid-api-0","labels":{"app":"api"},"ownerReferences":[{"apiVersion":"apps/v1","kind":"ReplicaSet","name":"api-rs","uid":"rs-api","controller":true}]},"spec":{"nodeName":"node-a","topologySpreadConstraints":[{"maxSkew":1,"topologyKey":"topology.kubernetes.io/zone","whenUnsatisfiable":"DoNotSchedule","labelSelector":{"matchLabels":{"app":"api"}}}]},"status":{"phase":"Running"}},
  {"metadata":{"name":"api-1","namespace":"ns-a","uid":"uid-api-1","labels":{"app":"api"},"ownerReferences":[{"apiVersion":"apps/v1","kind":"ReplicaSet","name":"api-rs","uid":"rs-api","controller":true}]},"spec":{"nodeName":"node-a","topologySpreadConstraints":[{"maxSkew":1,"topologyKey":"topology.kubernetes.io/zone","whenUnsatisfiable":"DoNotSchedule","labelSelector":{"matchLabels":{"app":"api"}}}]},"status":{"phase":"Running"}},
  {"metadata":{"name":"ignored-0","namespace":"ns-a","uid":"uid-ignored-0","labels":{"app":"ignored"},"ownerReferences":[{"apiVersion":"apps/v1","kind":"ReplicaSet","name":"ignored-rs","uid":"rs-ignored","controller":true}]},"spec":{"nodeName":"node-a","topologySpreadConstraints":[{"maxSkew":1,"topologyKey":"topology.kubernetes.io/zone","whenUnsatisfiable":"DoNotSchedule","labelSelector":{"matchLabels":{"app":"ignored"}}}]},"status":{"phase":"Running"}}
]}
EOF
    ;;
  *"get --raw /api/v1/pods?continue=c1%2B%2F%3D&limit=250")
    cat <<'EOF'
{"apiVersion":"v1","kind":"PodList","metadata":{},"items":[
  {"metadata":{"name":"api-2","namespace":"ns-a","uid":"uid-api-2","labels":{"app":"api"},"ownerReferences":[{"apiVersion":"apps/v1","kind":"ReplicaSet","name":"api-rs","uid":"rs-api","controller":true}]},"spec":{"nodeName":"node-a","topologySpreadConstraints":[{"maxSkew":1,"topologyKey":"topology.kubernetes.io/zone","whenUnsatisfiable":"DoNotSchedule","labelSelector":{"matchLabels":{"app":"api"}}}]},"status":{"phase":"Running"}},
  {"metadata":{"name":"api-3","namespace":"ns-a","uid":"uid-api-3","labels":{"app":"api"},"ownerReferences":[{"apiVersion":"apps/v1","kind":"ReplicaSet","name":"api-rs","uid":"rs-api","controller":true}]},"spec":{"nodeName":"node-a","topologySpreadConstraints":[{"maxSkew":1,"topologyKey":"topology.kubernetes.io/zone","whenUnsatisfiable":"DoNotSchedule","labelSelector":{"matchLabels":{"app":"api"}}}]},"status":{"phase":"Running"}},
  {"metadata":{"name":"ignored-1","namespace":"ns-a","uid":"uid-ignored-1","labels":{"app":"ignored"},"ownerReferences":[{"apiVersion":"apps/v1","kind":"ReplicaSet","name":"ignored-rs","uid":"rs-ignored","controller":true}]},"spec":{"nodeName":"node-a","topologySpreadConstraints":[{"maxSkew":1,"topologyKey":"topology.kubernetes.io/zone","whenUnsatisfiable":"DoNotSchedule","labelSelector":{"matchLabels":{"app":"ignored"}}}]},"status":{"phase":"Running"}}
]}
EOF
    ;;
  *"get --raw /api/v1/events?fieldSelector=involvedObject.kind%3DPod&limit=250")
    # The credential proxy cut the page: retried at half the size.
    printf '{"apiVersion":"v1","kind":"EventList","items":[{"metadata":{"name":"trunc'
    echo "credential proxy output truncated" >&2
    exit 1
    ;;
  *"get --raw /apis/apps/v1/replicasets?limit=250")
    # JSON that ends early with no marker is treated as truncation too.
    printf '{"apiVersion":"apps/v1","kind":"ReplicaSetList","items":[{"metadata":{"name":"api-rs"'
    ;;
  *"get --raw /apis/apps/v1/replicasets?limit=125")
    cat <<'EOF'
{"apiVersion":"apps/v1","kind":"ReplicaSetList","metadata":{},"items":[
  {"metadata":{"name":"api-rs","namespace":"ns-a","uid":"rs-api","ownerReferences":[{"apiVersion":"apps/v1","kind":"Deployment","name":"api","uid":"dep-api","controller":true}]},"spec":{"selector":{"matchLabels":{"app":"api"}}}},
  {"metadata":{"name":"ignored-rs","namespace":"ns-a","uid":"rs-ignored","ownerReferences":[{"apiVersion":"apps/v1","kind":"Deployment","name":"ignored","uid":"dep-ignored","controller":true}]},"spec":{"selector":{"matchLabels":{"app":"ignored"}}}}
]}
EOF
    ;;
  *"get --raw /apis/apps/v1/deployments?limit=250")
    echo 'Error from server (Forbidden): deployments.apps is forbidden' >&2
    exit 1
    ;;
  *"get namespaces -o json")
    cat <<'EOF'
{"apiVersion":"v1","kind":"NamespaceList","items":[
  {"metadata":{"name":"ns-a"}},
  {"metadata":{"name":"ns-b"}},
  {"metadata":{"name":"ns-vanished"}}
]}
EOF
    ;;
  *"get leewaypolicies.leeway.lookout.go-steer.io -A -o json")
    printf '{"apiVersion":"leeway.lookout.go-steer.io/v1alpha1","kind":"LeewayPolicyList","items":[{"metadata":{"name":"trunc'
    echo "credential proxy output truncated" >&2
    exit 1
    ;;
  *"get leewaypolicies.leeway.lookout.go-steer.io -n ns-a -o json")
    cat <<'EOF'
{"apiVersion":"leeway.lookout.go-steer.io/v1alpha1","kind":"LeewayPolicyList","items":[
  {"apiVersion":"leeway.lookout.go-steer.io/v1alpha1","kind":"LeewayPolicy","metadata":{"name":"ignore-ignored","namespace":"ns-a"},"spec":{"selector":{"matchLabels":{"app":"ignored"}},"topologyKeys":[{"key":"topology.kubernetes.io/zone","mode":"Ignore"}]}}
]}
EOF
    ;;
  *"get leewaypolicies.leeway.lookout.go-steer.io -n ns-vanished -o json")
    echo 'Error from server (NotFound): namespaces "ns-vanished" not found' >&2
    exit 1
    ;;
  *)
    echo '{"apiVersion":"v1","kind":"List","metadata":{},"items":[]}'
    ;;
esac
`
	if err := os.WriteFile(kubectlBin, []byte(script), 0o755); err != nil {
		t.Fatalf("write fake kubectl: %v", err)
	}

	t.Setenv("PATH", tmpDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("CREDENTIAL_PROXY_URL", "http://127.0.0.1:18080")
	t.Setenv("WATCHER_BROKER_URL", "")
	t.Setenv("WATCHER_BROKER_TOKEN_FILE", "")

	targets := []clusters.Cluster{
		{Identity: clusters.Identity{Cluster: "proxied-cluster"}, Context: "gke_p_r_c"},
	}
	rep, err := Collect(context.Background(), targets, Options{
		Now:     time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC),
		Timeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	rawLog, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatalf("read kubectl log: %v", err)
	}
	calls := string(rawLog)
	if len(rep.Clusters) != 1 || rep.Clusters[0].Status != StatusOK {
		t.Fatalf("cluster result = %+v, want StatusOK; kubectl log:\n%s", rep.Clusters, calls)
	}

	// All four api pods, two from each page, are needed for the finding; the
	// ignored workload is dropped only if the per-namespace policy read ran.
	if len(rep.Clusters[0].TopologyFindings) != 1 || rep.Clusters[0].TopologyFindings[0].Subject.Name != "api" {
		t.Fatalf("TopologyFindings = %+v (Domains=%+v), want 1 finding for Deployment/ns-a/api; kubectl log:\n%s",
			rep.Clusters[0].TopologyFindings, rep.Clusters[0].Domains, calls)
	}
	for _, want := range []string{
		"--context=gke_p_r_c get --raw /api/v1/nodes?limit=250",
		"--context=gke_p_r_c get --raw /api/v1/pods?limit=250",
		"--context=gke_p_r_c get --raw /api/v1/pods?continue=c1%2B%2F%3D&limit=250",
		"--context=gke_p_r_c get --raw /api/v1/events?fieldSelector=involvedObject.kind%3DPod&limit=125",
		"--context=gke_p_r_c get --raw /apis/apps/v1/replicasets?limit=125",
		"--context=gke_p_r_c get leewaypolicies.leeway.lookout.go-steer.io -n ns-a -o json",
	} {
		if !strings.Contains(calls, want) {
			t.Errorf("kubectl calls missing %q; full log:\n%s", want, calls)
		}
	}
	for _, unwanted := range []string{"get pods", "get events", "get replicasets", "get nodes"} {
		if strings.Contains(calls, unwanted) {
			t.Errorf("kubectl calls include a whole-list %q read; full log:\n%s", unwanted, calls)
		}
	}
	if count := strings.Count(calls, "get namespaces -o json"); count != 1 {
		t.Errorf("expected namespaces to be listed once, got %d:\n%s", count, calls)
	}
}

func TestCollect_CredentialProxyClientGoPagedAndTrimmed(t *testing.T) {
	var (
		mu      sync.Mutex
		sawURLs []string
		sawAuth []string
	)
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		sawURLs = append(sawURLs, r.URL.RequestURI())
		sawAuth = append(sawAuth, r.Header.Get("Authorization"))
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		const k8sPrefix = "/v1/k8s/sub-proj/us-central1/c1"
		switch {
		case r.URL.Path == "/v1/gcp/container.googleapis.com/v1/projects/sub-proj/locations/-/clusters":
			_, _ = w.Write([]byte(`{"clusters":[{"name":"c1","location":"us-central1"}]}`))

		case r.URL.Path == k8sPrefix+"/api/v1/nodes":
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"NodeList","metadata":{},"items":[
				{"metadata":{"name":"n-a","labels":{"topology.kubernetes.io/zone":"us-central1-a","topology.kubernetes.io/region":"us-central1"},"managedFields":[{"manager":"kubelet"}]},"status":{"conditions":[{"type":"Ready","status":"True"}],"allocatable":{"cpu":"4","memory":"16Gi"}}},
				{"metadata":{"name":"n-b","labels":{"topology.kubernetes.io/zone":"us-central1-b","topology.kubernetes.io/region":"us-central1"},"managedFields":[{"manager":"kubelet"}]},"status":{"conditions":[{"type":"Ready","status":"True"}],"allocatable":{"cpu":"4","memory":"16Gi"}}}
			]}`))

		case r.URL.Path == k8sPrefix+"/api/v1/pods":
			if r.URL.Query().Get("continue") == "" {
				_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"PodList","metadata":{"continue":"page2"},"items":[
					{"metadata":{"name":"api-0","namespace":"ns1","uid":"u0","labels":{"app":"api"},"managedFields":[{"manager":"m"}],"ownerReferences":[{"apiVersion":"apps/v1","kind":"ReplicaSet","name":"api-rs","uid":"rs1","controller":true}]},"spec":{"nodeName":"n-a","containers":[{"name":"app","env":[{"name":"SECRET_KEY","value":"top-secret"}]}],"topologySpreadConstraints":[{"maxSkew":1,"topologyKey":"topology.kubernetes.io/zone","whenUnsatisfiable":"DoNotSchedule","labelSelector":{"matchLabels":{"app":"api"}}}]},"status":{"phase":"Running"}},
					{"metadata":{"name":"api-1","namespace":"ns1","uid":"u1","labels":{"app":"api"},"ownerReferences":[{"apiVersion":"apps/v1","kind":"ReplicaSet","name":"api-rs","uid":"rs1","controller":true}]},"spec":{"nodeName":"n-a","topologySpreadConstraints":[{"maxSkew":1,"topologyKey":"topology.kubernetes.io/zone","whenUnsatisfiable":"DoNotSchedule","labelSelector":{"matchLabels":{"app":"api"}}}]},"status":{"phase":"Running"}}
				]}`))
			} else {
				_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"PodList","metadata":{},"items":[
					{"metadata":{"name":"api-2","namespace":"ns1","uid":"u2","labels":{"app":"api"},"ownerReferences":[{"apiVersion":"apps/v1","kind":"ReplicaSet","name":"api-rs","uid":"rs1","controller":true}]},"spec":{"nodeName":"n-a","topologySpreadConstraints":[{"maxSkew":1,"topologyKey":"topology.kubernetes.io/zone","whenUnsatisfiable":"DoNotSchedule","labelSelector":{"matchLabels":{"app":"api"}}}]},"status":{"phase":"Running"}},
					{"metadata":{"name":"api-3","namespace":"ns1","uid":"u3","labels":{"app":"api"},"ownerReferences":[{"apiVersion":"apps/v1","kind":"ReplicaSet","name":"api-rs","uid":"rs1","controller":true}]},"spec":{"nodeName":"n-a","topologySpreadConstraints":[{"maxSkew":1,"topologyKey":"topology.kubernetes.io/zone","whenUnsatisfiable":"DoNotSchedule","labelSelector":{"matchLabels":{"app":"api"}}}]},"status":{"phase":"Running"}}
				]}`))
			}

		case r.URL.Path == k8sPrefix+"/apis/apps/v1/replicasets":
			_, _ = w.Write([]byte(`{"apiVersion":"apps/v1","kind":"ReplicaSetList","metadata":{},"items":[
				{"metadata":{"name":"api-rs","namespace":"ns1","uid":"rs1","ownerReferences":[{"apiVersion":"apps/v1","kind":"Deployment","name":"api","uid":"d1","controller":true}]},"spec":{"selector":{"matchLabels":{"app":"api"}}}}
			]}`))

		case strings.HasPrefix(r.URL.Path, k8sPrefix+"/apis/leeway.lookout.go-steer.io/"),
			strings.HasPrefix(r.URL.Path, k8sPrefix+"/apis/cloud.google.com/"):
			http.NotFound(w, r)

		default:
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"List","metadata":{},"items":[]}`))
		}
	}))
	defer proxySrv.Close()

	tokFile := filepath.Join(t.TempDir(), "proxy.tok")
	if err := os.WriteFile(tokFile, []byte("proxy-secret-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("PATH", "") // distroless: no kubectl or shell on PATH
	t.Setenv("WATCHER_BROKER_URL", "")
	t.Setenv("WATCHER_BROKER_TOKEN_FILE", "")
	t.Setenv("CREDENTIAL_PROXY_URL", proxySrv.URL)
	t.Setenv("CREDENTIAL_PROXY_TOKEN_FILE", tokFile)
	t.Setenv("LEEWAY_CREDENTIAL_PROXY_MODE", "")
	t.Setenv("KUBE_PROXY_URL", "")

	targets, err := clusters.Resolve(context.Background(), clusters.Options{
		ClustersFrom: "sub-proj",
	})
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	rep, err := Collect(context.Background(), targets, Options{
		Now:     time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC),
		Timeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if len(rep.Clusters) != 1 || rep.Clusters[0].Status != StatusOK {
		t.Fatalf("rep.Clusters = %+v, want 1 ok cluster", rep.Clusters)
	}
	if len(rep.Clusters[0].TopologyFindings) != 1 || rep.Clusters[0].TopologyFindings[0].Kind != leeway.KindContractViolated {
		t.Fatalf("TopologyFindings = %+v, want 1 leeway.contract_violated finding across 2 pages", rep.Clusters[0].TopologyFindings)
	}

	// Verify listPods paged via client-go with limit=500 and continue=page2, and sent Bearer token.
	mu.Lock()
	defer mu.Unlock()
	joined := strings.Join(sawURLs, "\n")
	for _, want := range []string{
		"/v1/gcp/container.googleapis.com/v1/projects/sub-proj/locations/-/clusters",
		"/v1/k8s/sub-proj/us-central1/c1/api/v1/nodes?limit=500",
		"/v1/k8s/sub-proj/us-central1/c1/api/v1/pods?limit=500",
		"/v1/k8s/sub-proj/us-central1/c1/api/v1/pods?continue=page2&limit=500",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("proxy requests missing %q; saw:\n%s", want, joined)
		}
	}
	for i, a := range sawAuth {
		if a != "Bearer proxy-secret-token" {
			t.Errorf("auth[%d] = %q, want \"Bearer proxy-secret-token\"", i, a)
		}
	}
}

func TestCollect_MultiScopePartialFailureEmitsErrorEntry(t *testing.T) {
	t.Parallel()

	healthyClient := kubefake.NewSimpleClientset(&corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "n1",
			Labels: map[string]string{"topology.kubernetes.io/zone": "us-central1-a"},
		},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
			Allocatable: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("4"),
				corev1.ResourceMemory: resource.MustParse("16Gi"),
			},
		},
	})

	targets := []clusters.Cluster{
		{
			Identity: clusters.Identity{Project: "proj-a", Location: "us-central1", Cluster: "c-ok"},
			Profile:  "gke:proj-a/us-central1/c-ok",
		},
		{
			Identity:     clusters.Identity{Cluster: "proj-forbidden", Project: "proj-forbidden"},
			Profile:      "gke:proj-forbidden",
			ResolveError: errors.New("list GKE clusters under projects/proj-forbidden/locations/-: HTTP 403"),
		},
	}

	rep, err := Collect(context.Background(), targets, Options{
		Now: time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC),
		ClientBuilder: func(c clusters.Cluster) (kubernetes.Interface, dynamic.Interface, error) {
			return healthyClient, nil, nil
		},
	})
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if rep.Summary.ClustersTotal != 2 || rep.Summary.ClustersSucceeded != 1 || rep.Summary.ClustersFailed != 1 {
		t.Fatalf("Summary = %+v, want total=2 succeeded=1 failed=1", rep.Summary)
	}
	if rep.Clusters[0].Status != StatusOK || rep.Clusters[1].Status != StatusError || !strings.Contains(rep.Clusters[1].Error, "HTTP 403") {
		t.Errorf("Clusters = %+v", rep.Clusters)
	}
}

// TestCollect_FetchViaKubectlPolicyListError verifies that non-NotFound errors
// on LeewayPolicy, ClusterLeewayPolicy, and ComputeClass reads via kubectl fail
// the cluster row instead of silently evaluating as if no CRDs were declared,
// while CRD-not-installed and NotFound responses preserve StatusOK (go-steer/leeway#50).
func TestCollect_FetchViaKubectlPolicyListError(t *testing.T) {
	baseCases := `
  *"get --raw /api/v1/nodes?limit=250")
    echo '{"apiVersion":"v1","kind":"NodeList","metadata":{},"items":[{"metadata":{"name":"node-a","labels":{"topology.kubernetes.io/zone":"us-central1-a"}},"status":{"conditions":[{"type":"Ready","status":"True"}],"allocatable":{"cpu":"4","memory":"16Gi"}}}]}' ;;
  *"get --raw /api/v1/pods?limit=250")
    echo '{"apiVersion":"v1","kind":"PodList","metadata":{},"items":[]}' ;;
  *"get --raw /apis/apps/v1/replicasets?limit=250")
    echo '{"apiVersion":"apps/v1","kind":"ReplicaSetList","metadata":{},"items":[]}' ;;
`

	tests := []struct {
		name           string
		crdCases       string
		wantStatus     string
		wantErrContain []string
	}{
		{
			name: "namespaced LeewayPolicy wrapper refusal surfaces error",
			crdCases: `
  *"get leewaypolicies.leeway.lookout.go-steer.io -A -o json")
    echo "wrapper refused leewaypolicies" >&2
    exit 3 ;;
`,
			wantStatus:     StatusError,
			wantErrContain: []string{"list leeway policies", "wrapper refused leewaypolicies"},
		},
		{
			name: "namespaced LeewayPolicy fallback Forbidden surfaces error",
			crdCases: `
  *"get leewaypolicies.leeway.lookout.go-steer.io -A -o json")
    echo "credential proxy output truncated" >&2
    exit 1 ;;
  *"get namespaces -o json")
    echo '{"apiVersion":"v1","kind":"NamespaceList","items":[{"metadata":{"name":"ns-a"}}]}' ;;
  *"get leewaypolicies.leeway.lookout.go-steer.io -n ns-a -o json")
    echo 'Error from server (Forbidden): leewaypolicies.leeway.lookout.go-steer.io is forbidden' >&2
    exit 1 ;;
`,
			wantStatus:     StatusError,
			wantErrContain: []string{"list leeway policies", "Forbidden"},
		},
		{
			name: "ClusterLeewayPolicy Forbidden surfaces error",
			crdCases: `
  *"get clusterleewaypolicies.leeway.lookout.go-steer.io -o json")
    echo 'Error from server (Forbidden): clusterleewaypolicies.leeway.lookout.go-steer.io is forbidden' >&2
    exit 1 ;;
`,
			wantStatus:     StatusError,
			wantErrContain: []string{"list cluster leeway policies", "Forbidden"},
		},
		{
			name: "ComputeClass wrapper refusal surfaces error",
			crdCases: `
  *"get computeclasses.cloud.google.com -o json")
    echo "wrapper refused computeclasses" >&2
    exit 3 ;;
`,
			wantStatus:     StatusError,
			wantErrContain: []string{"list computeclasses", "wrapper refused computeclasses"},
		},
		{
			name: "uninstalled CRDs keep StatusOK",
			crdCases: `
  *"get leewaypolicies.leeway.lookout.go-steer.io -A -o json")
    echo 'error: the server doesn'\''t have a resource type "leewaypolicies"' >&2
    exit 1 ;;
  *"get clusterleewaypolicies.leeway.lookout.go-steer.io -o json")
    echo 'error: the server doesn'\''t have a resource type "clusterleewaypolicies"' >&2
    exit 1 ;;
  *"get computeclasses.cloud.google.com -o json")
    echo 'error: the server doesn'\''t have a resource type "computeclasses"' >&2
    exit 1 ;;
`,
			wantStatus: StatusOK,
		},
		{
			name: "NotFound CRD responses keep StatusOK",
			crdCases: `
  *"get leewaypolicies.leeway.lookout.go-steer.io -A -o json")
    echo 'Error from server (NotFound): the server could not find the requested resource' >&2
    exit 1 ;;
  *"get clusterleewaypolicies.leeway.lookout.go-steer.io -o json")
    echo 'Error from server (NotFound): the server could not find the requested resource' >&2
    exit 1 ;;
  *"get computeclasses.cloud.google.com -o json")
    echo 'Error from server (NotFound): the server could not find the requested resource' >&2
    exit 1 ;;
`,
			wantStatus: StatusOK,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			installFakeKubectl(t, "case \"$args\" in\n"+baseCases+tc.crdCases+"  *)\n    echo '{\"apiVersion\":\"v1\",\"kind\":\"List\",\"metadata\":{},\"items\":[]}' ;;\nesac\n")
			t.Setenv("CREDENTIAL_PROXY_URL", "http://127.0.0.1:18080")
			t.Setenv("WATCHER_BROKER_URL", "")
			t.Setenv("WATCHER_BROKER_TOKEN_FILE", "")

			rep, err := Collect(context.Background(), []clusters.Cluster{
				{Identity: clusters.Identity{Cluster: "proxied"}, Context: "gke_p_r_c"},
			}, Options{
				Now:     time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC),
				Timeout: 10 * time.Second,
			})
			if err != nil {
				t.Fatalf("Collect: %v", err)
			}
			if len(rep.Clusters) != 1 {
				t.Fatalf("len(Clusters) = %d, want 1", len(rep.Clusters))
			}
			cr := rep.Clusters[0]
			if cr.Status != tc.wantStatus {
				t.Fatalf("Status = %q (Error=%q), want %q", cr.Status, cr.Error, tc.wantStatus)
			}
			if tc.wantStatus == StatusOK && cr.Error != "" {
				t.Errorf("Error = %q, want empty for StatusOK", cr.Error)
			}
			for _, sub := range tc.wantErrContain {
				if !strings.Contains(cr.Error, sub) {
					t.Errorf("Error = %q, want substring %q", cr.Error, sub)
				}
			}
		})
	}
}

// TestCollect_ClientGoPolicyListError verifies the client-go path surfaces
// non-NotFound errors from served LeewayPolicy, ClusterLeewayPolicy, and
// ComputeClass list calls while treating NotFound as empty.
func TestCollect_ClientGoPolicyListError(t *testing.T) {
	t.Parallel()

	newClients := func(failResource string, failErr error) (kubernetes.Interface, dynamic.Interface) {
		client := kubefake.NewSimpleClientset(&corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "n1",
				Labels: map[string]string{"topology.kubernetes.io/zone": "us-central1-a"},
			},
			Status: corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
				Allocatable: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("4"),
					corev1.ResourceMemory: resource.MustParse("16Gi"),
				},
			},
		})
		client.Resources = []*metav1.APIResourceList{
			{
				GroupVersion: topologydrift.PolicyGroup + "/" + topologydrift.PolicyVersion,
				APIResources: []metav1.APIResource{
					{Name: topologydrift.PolicyGVR().Resource, Kind: topologydrift.PolicyKind, Namespaced: true},
					{Name: topologydrift.ClusterPolicyGVR().Resource, Kind: topologydrift.ClusterPolicyKind, Namespaced: false},
				},
			},
			{
				GroupVersion: computeclass.ComputeClassGVR().GroupVersion().String(),
				APIResources: []metav1.APIResource{
					{Name: computeclass.ComputeClassGVR().Resource, Kind: "ComputeClass", Namespaced: false},
				},
			},
		}

		scheme := runtime.NewScheme()
		dyn := dynfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
			topologydrift.PolicyGVR():        "LeewayPolicyList",
			topologydrift.ClusterPolicyGVR(): "ClusterLeewayPolicyList",
			computeclass.ComputeClassGVR():   "ComputeClassList",
		})
		if failResource != "" && failErr != nil {
			dyn.PrependReactor("list", failResource, func(_ k8stesting.Action) (bool, runtime.Object, error) {
				return true, nil, failErr
			})
		}
		return client, dyn
	}

	tests := []struct {
		name           string
		failResource   string
		failErr        error
		wantStatus     string
		wantErrContain []string
	}{
		{
			name:           "namespaced LeewayPolicy Forbidden surfaces error",
			failResource:   topologydrift.PolicyGVR().Resource,
			failErr:        apierrors.NewForbidden(schema.GroupResource{Group: topologydrift.PolicyGroup, Resource: "leewaypolicies"}, "", errors.New("denied")),
			wantStatus:     StatusError,
			wantErrContain: []string{"list leeway policies", "forbidden"},
		},
		{
			name:           "ClusterLeewayPolicy Forbidden surfaces error",
			failResource:   topologydrift.ClusterPolicyGVR().Resource,
			failErr:        apierrors.NewForbidden(schema.GroupResource{Group: topologydrift.PolicyGroup, Resource: "clusterleewaypolicies"}, "", errors.New("denied")),
			wantStatus:     StatusError,
			wantErrContain: []string{"list cluster leeway policies", "forbidden"},
		},
		{
			name:           "ComputeClass Forbidden surfaces error",
			failResource:   computeclass.ComputeClassGVR().Resource,
			failErr:        apierrors.NewForbidden(schema.GroupResource{Group: "cloud.google.com", Resource: "computeclasses"}, "", errors.New("denied")),
			wantStatus:     StatusError,
			wantErrContain: []string{"list computeclasses", "forbidden"},
		},
		{
			name:         "NotFound on LeewayPolicy keeps StatusOK",
			failResource: topologydrift.PolicyGVR().Resource,
			failErr:      apierrors.NewNotFound(schema.GroupResource{Group: topologydrift.PolicyGroup, Resource: "leewaypolicies"}, ""),
			wantStatus:   StatusOK,
		},
		{
			name:         "NotFound on ClusterLeewayPolicy keeps StatusOK",
			failResource: topologydrift.ClusterPolicyGVR().Resource,
			failErr:      apierrors.NewNotFound(schema.GroupResource{Group: topologydrift.PolicyGroup, Resource: "clusterleewaypolicies"}, ""),
			wantStatus:   StatusOK,
		},
		{
			name:         "NotFound on ComputeClass keeps StatusOK",
			failResource: computeclass.ComputeClassGVR().Resource,
			failErr:      apierrors.NewNotFound(schema.GroupResource{Group: "cloud.google.com", Resource: "computeclasses"}, ""),
			wantStatus:   StatusOK,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			client, dyn := newClients(tc.failResource, tc.failErr)
			rep, err := Collect(context.Background(), []clusters.Cluster{
				{Identity: clusters.Identity{Cluster: "c1"}},
			}, Options{
				Now: time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC),
				ClientBuilder: func(_ clusters.Cluster) (kubernetes.Interface, dynamic.Interface, error) {
					return client, dyn, nil
				},
			})
			if err != nil {
				t.Fatalf("Collect: %v", err)
			}
			cr := rep.Clusters[0]
			if cr.Status != tc.wantStatus {
				t.Fatalf("Status = %q (Error=%q), want %q", cr.Status, cr.Error, tc.wantStatus)
			}
			for _, sub := range tc.wantErrContain {
				if !strings.Contains(strings.ToLower(cr.Error), strings.ToLower(sub)) {
					t.Errorf("Error = %q, want substring %q", cr.Error, sub)
				}
			}
		})
	}

	t.Run("discovery Forbidden on LeewayPolicy group surfaces error", func(t *testing.T) {
		t.Parallel()
		client, dyn := newClients("", nil)
		fc := client.(*kubefake.Clientset)
		fc.PrependReactor("get", "resource", func(_ k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: topologydrift.PolicyGroup}, "", errors.New("discovery denied"))
		})
		rep, err := Collect(context.Background(), []clusters.Cluster{
			{Identity: clusters.Identity{Cluster: "c1"}},
		}, Options{
			Now: time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC),
			ClientBuilder: func(_ clusters.Cluster) (kubernetes.Interface, dynamic.Interface, error) {
				return client, dyn, nil
			},
		})
		if err != nil {
			t.Fatalf("Collect: %v", err)
		}
		cr := rep.Clusters[0]
		if cr.Status != StatusError || !strings.Contains(cr.Error, "discover leeway policies") {
			t.Fatalf("ClusterReport = %+v, want StatusError containing \"discover leeway policies\"", cr)
		}
	})
}
