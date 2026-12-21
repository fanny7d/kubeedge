/*
Copyright 2026 The KubeEdge Authors.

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

// Package capability contains cloud-side capability decoding for edge nodes.
package capability

import (
	corev1 "k8s.io/api/core/v1"

	"github.com/kubeedge/kubeedge/common/constants"
)

// State is the cloud-visible state of the EdgeCore TaskManager capability.
type State string

const (
	Enabled  State = "enabled"
	Disabled State = "disabled"
	Unknown  State = "unknown"
)

// TaskManagerState reads the explicit capability label emitted by EdgeCore.
// Missing or malformed values are Unknown. A Kubernetes Node version cannot
// be used as a substitute because TaskManager is a configuration switch and
// its default is disabled.
func TaskManagerState(node *corev1.Node) State {
	if node == nil || node.Labels == nil {
		return Unknown
	}
	switch node.Labels[constants.TaskManagerEnabledLabelKey] {
	case constants.TaskManagerEnabledLabelTrue:
		return Enabled
	case constants.TaskManagerEnabledLabelFalse:
		return Disabled
	default:
		return Unknown
	}
}
