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

package configupdate

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStartupProbeRequiresTheNewProcess(t *testing.T) {
	dir := t.TempDir()
	probe, err := BeginStartupProbe(dir, 101)
	require.NoError(t, err)
	ready := func(probe StartupProbe, pid int, want bool) {
		t.Helper()
		got, err := probe.IsReady(dir, pid)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	require.NoError(t, MarkReady(dir, 101))
	ready(probe, 101, false)
	require.NoError(t, MarkReady(dir, 204))
	ready(probe, 204, true)
	ready(probe, 205, false)
	next, err := BeginStartupProbe(dir, 204)
	require.NoError(t, err)
	ready(next, 205, false)
	require.NoError(t, MarkReady(dir, 205))
	ready(next, 205, true)
	next.Cleanup(dir)
	ready(next, 205, false)
}
