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

package nodetask

import (
	"errors"
	"time"
)

const TimeoutReason = "The node task has timed out"

// ErrNoLocalSession means the sender never attempted to write to an edge connection.
var ErrNoLocalSession = errors.New("edge node has no active local session")

// ErrDeliveryUncertain means a write failed after it may have reached EdgeCore.
var ErrDeliveryUncertain = errors.New("node task delivery is uncertain")

// Timeout returns the per-node timeout, using the API default for nil and zero.
func Timeout(seconds *uint32) time.Duration {
	if seconds == nil || *seconds == 0 {
		return 300 * time.Second
	}
	return time.Duration(*seconds) * time.Second
}
