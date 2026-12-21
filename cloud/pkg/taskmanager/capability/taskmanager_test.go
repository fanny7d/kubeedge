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

package capability

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/kubeedge/kubeedge/common/constants"
)

func TestTaskManagerState(t *testing.T) {
	for name, node := range map[string]*corev1.Node{
		"nil":       nil,
		"missing":   {ObjectMeta: metav1.ObjectMeta{Name: "missing"}},
		"malformed": {ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{constants.TaskManagerEnabledLabelKey: "yes"}}},
		"enabled":   {ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{constants.TaskManagerEnabledLabelKey: constants.TaskManagerEnabledLabelTrue}}},
		"disabled":  {ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{constants.TaskManagerEnabledLabelKey: constants.TaskManagerEnabledLabelFalse}}},
	} {
		t.Run(name, func(t *testing.T) {
			want := Unknown
			if name == "enabled" {
				want = Enabled
			} else if name == "disabled" {
				want = Disabled
			}
			require.Equal(t, want, TaskManagerState(node))
		})
	}
}
