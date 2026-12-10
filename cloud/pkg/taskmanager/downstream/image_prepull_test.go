/*
Copyright 2025 The KubeEdge Authors.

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

package downstream

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"k8s.io/klog/v2"

	operationsv1alpha2 "github.com/kubeedge/api/apis/operations/v1alpha2"
)

func TestImagePrePullJobCanDownstreamPhase(t *testing.T) {
	cases := []struct {
		name string
		obj  any
		want bool
	}{
		{
			name: "invalid obj type",
			obj:  operationsv1alpha2.ImagePrePullJobList{},
			want: false,
		},
		{
			name: "cannot downstream phase",
			obj: &operationsv1alpha2.ImagePrePullJob{
				Status: operationsv1alpha2.ImagePrePullJobStatus{
					Phase: operationsv1alpha2.JobPhaseCompleted,
				},
			},
			want: false,
		},
		{
			name: "can downstream phase",
			obj: &operationsv1alpha2.ImagePrePullJob{
				Status: operationsv1alpha2.ImagePrePullJobStatus{
					Phase: operationsv1alpha2.JobPhaseInit,
				},
			},
			want: true,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			handler := &ImagePrePullJobHandler{
				logger: klog.Background(),
			}
			assert.Equal(t, c.want, handler.CanDownstreamPhase(c.obj))
		})
	}
}
