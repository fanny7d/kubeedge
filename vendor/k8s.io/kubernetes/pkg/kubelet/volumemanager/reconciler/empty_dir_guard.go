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
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	kubecontainer "k8s.io/kubernetes/pkg/kubelet/container"
)

// The initial edge Pod SET can be incomplete while the runtime still has
// containers from before the restart. Tearing down their emptyDir unlinks the
// directory behind the bind mounts. A later SetUp cannot repair those mounts.
//
// Only the reconciliation goroutine uses this guard. Query CRI lazily, once
// per pass, and never reuse a negative result across passes.
type emptyDirGuard struct {
	runtimeRemovable func(types.UID) bool
	getPods          func(context.Context, bool) ([]*kubecontainer.Pod, error)
	checked          bool
	live             map[types.UID]bool
}

func (g *emptyDirGuard) reset() {
	g.checked = false
	g.live = nil
}

func (g *emptyDirGuard) inUse(plugin string, uid types.UID) bool {
	if plugin != "kubernetes.io/empty-dir" {
		return false
	}
	if !g.runtimeRemovable(uid) {
		return true
	}
	if !g.checked {
		g.checked = true
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		pods, err := g.getPods(ctx, false)
		if err != nil {
			klog.ErrorS(err, "Deferring emptyDir cleanup until the runtime can confirm pod removal")
			return true
		}
		g.live = make(map[types.UID]bool, len(pods))
		for _, pod := range pods {
			g.live[pod.ID] = true
		}
	}
	return g.live == nil || g.live[uid]
}
