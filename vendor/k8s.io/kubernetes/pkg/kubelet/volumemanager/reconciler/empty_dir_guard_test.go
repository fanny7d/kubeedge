/*
Copyright 2022 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package reconciler

import (
	"context"
	"errors"
	"testing"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	kubecontainer "k8s.io/kubernetes/pkg/kubelet/container"
	"k8s.io/kubernetes/pkg/kubelet/volumemanager/cache"
	"k8s.io/kubernetes/pkg/volume/util/operationexecutor"
	volumetypes "k8s.io/kubernetes/pkg/volume/util/types"
)

type restoredVolumes struct{ cache.ActualStateOfWorld }

func (restoredVolumes) GetAllMountedVolumes() []cache.MountedVolume {
	return []cache.MountedVolume{{MountedVolume: operationexecutor.MountedVolume{
		PodName: "live", PodUID: "live", VolumeName: "volume-infer", PluginName: "kubernetes.io/empty-dir",
	}}}
}

type delayedPods struct {
	cache.DesiredStateOfWorld
	ready bool
}

func (d *delayedPods) PodExistsInVolume(volumetypes.UniquePodName, v1.UniqueVolumeName, string) bool {
	return d.ready
}
func (d *delayedPods) VolumeExistsWithSpecName(volumetypes.UniquePodName, string) bool {
	return d.ready
}

type unmountRecorder struct {
	operationexecutor.OperationExecutor
	calls int
}

func (*unmountRecorder) IsOperationPending(v1.UniqueVolumeName, volumetypes.UniquePodName, types.NodeName) bool {
	return false
}
func (r *unmountRecorder) UnmountVolume(operationexecutor.MountedVolume, operationexecutor.ActualStateOfWorldMounterUpdater, string) error {
	r.calls++
	return nil
}

// Simulate restart with a mounted emptyDir missing from the first Pod SET.
// Exercise both reconstruction paths through the real unmount call sites.
func TestEmptyDirRestart(t *testing.T) {
	for _, failed := range []bool{false, true} {
		for _, recoverPod := range []bool{false, true} {
			rec := &unmountRecorder{}
			dsw := &delayedPods{}
			rc := &reconciler{actualStateOfWorld: restoredVolumes{}, desiredStateOfWorld: dsw, operationExecutor: rec}
			rc.volumesFailedReconstruction = []podVolume{{podName: "live", volumeSpecName: "volume-infer", pluginName: "kubernetes.io/empty-dir"}}
			var removable bool
			var running []*kubecontainer.Pod
			var err error
			queries := 0
			rc.emptyDirGuard = emptyDirGuard{
				runtimeRemovable: func(types.UID) bool { return removable },
				getPods: func(ctx context.Context, all bool) ([]*kubecontainer.Pod, error) {
					if _, ok := ctx.Deadline(); !ok || all {
						t.Fatal("expected bounded live runtime query")
					}
					queries++
					return running, err
				}}
			pass := func(want int) {
				t.Helper()
				rc.emptyDirGuard.reset()
				if failed {
					rc.cleanOrphanVolumes()
				} else {
					rc.unmountVolumes()
				}
				if rec.calls != want {
					t.Fatalf("failedReconstruction=%v recoverPod=%v: got %d unmounts, want %d", failed, recoverPod, rec.calls, want)
				}
			}
			pass(0)
			if queries != 0 {
				t.Fatal("active worker should protect the volume without CRI")
			}
			removable = true
			err = errors.New("CRI not ready")
			pass(0)
			err = nil
			running = []*kubecontainer.Pod{{ID: "live"}}
			pass(0)
			if !rc.emptyDirGuard.inUse("kubernetes.io/empty-dir", "live") || queries != 2 {
				t.Fatal("expected one live query per cleanup pass")
			}
			running = []*kubecontainer.Pod{{ID: "different-uid"}}
			dsw.ready = recoverPod
			if recoverPod {
				pass(0)
			} else {
				pass(1)
			}
			if failed && len(rc.volumesFailedReconstruction) != 0 {
				t.Fatal("finished reconstruction was retained")
			}
		}
	}
}
func TestUnrelatedPluginDoesNotWaitForRuntime(t *testing.T) {
	if new(emptyDirGuard).inUse("kubernetes.io/host-path", "live") {
		t.Fatal("unexpected guard for hostPath")
	}
}
