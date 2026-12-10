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

package edge

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"
	"k8s.io/klog/v2"
	"sigs.k8s.io/yaml"

	"github.com/kubeedge/api/apis/componentconfig/edgecore/v1alpha2"
	"github.com/kubeedge/kubeedge/keadm/cmd/keadm/app/cmd/util"
	"github.com/kubeedge/kubeedge/pkg/nodetask"
	"github.com/kubeedge/kubeedge/pkg/nodetask/configupdate"
	upgrdeedge "github.com/kubeedge/kubeedge/pkg/upgrade/edge"
	"github.com/kubeedge/kubeedge/pkg/util/execs"
)

func NewEdgeConfigUpdate() *cobra.Command {
	var opts ConfigUpdateOptions
	var job configupdate.Job
	var jobTimeout uint32
	executor := newConfigUpdateExecutor()

	cmd := &cobra.Command{
		Use:   "config-update",
		Short: "Update EdgeCore Configuration.",
		Long:  "Update EdgeCore Configuration.",
		RunE: func(_cmd *cobra.Command, _args []string) error {
			if job != (configupdate.Job{}) || jobTimeout != 0 {
				if err := job.Validate(); err != nil {
					return err
				}
				return runConfigUpdateJob(opts, job, nodetask.Timeout(&jobTimeout))
			}
			var err error
			defer func() {
				// Report the result of the config-update process.
				reporter := upgrdeedge.NewJSONFileReporter(upgrdeedge.EventTypeConfigUpdate,
					"", executor.currentVersion)
				if reperr := reporter.Report(err); reperr != nil {
					klog.Errorf("failed to report config update result: %v", reperr)
				}
				if err != OccupiedError {
					executor.release()
				}
			}()
			err = executor.prerun(opts)
			if err != nil {
				return err
			}
			err = executor.configUpdate(opts)
			if err != nil {
				return err
			}
			executor.runPostRunHook(opts.PostRun)
			return nil
		},
	}
	AddConfigUpdateFlags(cmd, &opts)
	cmd.Flags().StringVar(&job.Reference, "job-reference", "", "ConfigUpdateJob name and UID")
	cmd.Flags().StringVar(&job.Node, "job-node", "", "ConfigUpdateJob target node")
	cmd.Flags().Uint32Var(&jobTimeout, "job-timeout", 0, "ConfigUpdateJob timeout in seconds")
	for _, flag := range []string{"job-reference", "job-node", "job-timeout"} {
		_ = cmd.Flags().MarkHidden(flag)
	}
	return cmd
}

type configUpdateExecutor struct {
	baseUpgradeExecutor
}

func newConfigUpdateExecutor() configUpdateExecutor {
	return configUpdateExecutor{baseUpgradeExecutor: baseUpgradeExecutor{}}
}

func (executor *configUpdateExecutor) prerun(opts ConfigUpdateOptions) error {
	if err := executor.baseUpgradeExecutor.prePreRun(opts.Config); err != nil {
		return err
	}
	if err := executor.baseUpgradeExecutor.postPreRun(opts.PreRun); err != nil {
		return err
	}
	return nil
}

func (executor *configUpdateExecutor) configUpdate(opts ConfigUpdateOptions) error {
	data, err := os.ReadFile(opts.Config)
	if err != nil {
		return fmt.Errorf("failed to read configfile %s, err: %v", opts.Config, err)
	}
	edgeConfigure, err := parseUpdatedEdgeConfig(data, opts.Sets)
	if err != nil {
		return err
	}

	if err := edgeConfigure.WriteTo(opts.Config); err != nil {
		return fmt.Errorf("failed to write new edgecore config: %w", err)
	}
	return restartEdgeCoreForConfigUpdate()
}

func parseUpdatedEdgeConfig(data []byte, sets string) (*v1alpha2.EdgeCoreConfig, error) {
	cfg := &v1alpha2.EdgeCoreConfig{}
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal configfile: %w", err)
	}
	if err := util.ParseSet(cfg, sets); err != nil {
		return nil, fmt.Errorf("failed to apply configuration settings: %w", err)
	}
	return cfg, nil
}

func restartEdgeCoreForConfigUpdate() error {
	cmd := execs.NewCommand("sudo systemctl restart edgecore.service")
	if err := cmd.Exec(); err != nil {
		return fmt.Errorf("failed to restart edgecore: %w", err)
	}
	return nil
}
