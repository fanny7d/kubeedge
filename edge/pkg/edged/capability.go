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

package edged

import (
	"strconv"

	"github.com/kubeedge/kubeedge/common/constants"
)

// SetTaskManagerCapabilityLabel returns node labels with the effective
// TaskManager setting recorded explicitly. Copying is intentionally avoided
// because kubelet owns this map after registration and existing configured
// labels should be preserved.
func SetTaskManagerCapabilityLabel(labels map[string]string, enabled bool) map[string]string {
	if labels == nil {
		labels = make(map[string]string)
	}
	labels[constants.TaskManagerEnabledLabelKey] = strconv.FormatBool(enabled)
	return labels
}
