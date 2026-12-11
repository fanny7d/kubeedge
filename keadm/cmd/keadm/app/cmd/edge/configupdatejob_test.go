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

package edge

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	operations "github.com/kubeedge/api/apis/operations/v1alpha2"
)

func TestManagedConfigUpdateAppliesAndRestores(t *testing.T) {
	const config = "# keep the exact bytes on rollback\ndatabase:\n  dataSource: %s\nmodules:\n  taskManager:\n    enable: true\n  edged:\n    enable: false\n  edgeHub:\n    enable: true\n    messageBurst: 60\n"
	tests := []struct {
		name        string
		settings    string
		failRestart bool
		restarts    int
	}{
		{name: "successful update", settings: "modules.edgeHub.messageBurst=61", restarts: 1},
		{name: "failed restart", settings: "modules.edgeHub.messageBurst=61", failRestart: true, restarts: 2},
		{name: "invalid value", settings: "modules.edgeHub.messageBurst=invalid"},
		{name: "reject startup-invalid configuration", settings: "modules.edgeHub.messageBurst=-1"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			configPath := filepath.Join(dir, "edgecore.yaml")
			backup := filepath.Join(dir, "config.backup")
			original := fmt.Sprintf(config, filepath.Join(dir, "edgecore.db"))
			require.NoError(t, os.WriteFile(configPath, []byte(original), 0640))
			var restarts int
			result := applyConfigUpdateJob(ConfigUpdateOptions{
				BaseOptions: BaseOptions{Config: configPath},
				Sets:        test.settings,
			}, backup, func() error {
				restarts++
				content, err := os.ReadFile(configPath)
				require.NoError(t, err)
				if restarts == 1 {
					require.Contains(t, string(content), "messageBurst: 61")
					if test.failRestart {
						return errors.New("restart failed")
					}
				} else {
					require.Equal(t, original, string(content))
				}
				return nil
			})
			require.Equal(t, test.restarts, restarts, "%+v", result)
			require.GreaterOrEqual(t, len(result), 2)
			require.Equal(t, string(operations.ConfigUpdateJobActionBackUp), result[0].Action)
			require.True(t, result[0].Succ)
			require.Equal(t, string(operations.ConfigUpdateJobActionUpdate), result[1].Action)

			info, err := os.Stat(configPath)
			require.NoError(t, err)
			require.Equal(t, os.FileMode(0640), info.Mode().Perm())
			saved, err := os.ReadFile(backup)
			require.NoError(t, err)
			require.Equal(t, original, string(saved))

			content, err := os.ReadFile(configPath)
			require.NoError(t, err)
			if test.name == "successful update" {
				require.Len(t, result, 2)
				require.True(t, result[1].Succ)
				require.Contains(t, string(content), "messageBurst: 61")
			} else {
				require.Len(t, result, 3)
				require.False(t, result[1].Succ)
				require.Equal(t, string(operations.ConfigUpdateJobActionRollBack), result[2].Action)
				require.True(t, result[2].Succ)
				require.Equal(t, result[1].Reason, result[2].Reason)
				require.Equal(t, original, string(content))
			}
		})
	}
}
