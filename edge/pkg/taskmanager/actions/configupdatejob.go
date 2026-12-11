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

package actions

import (
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	klog "k8s.io/klog/v2"

	operationsv1alpha2 "github.com/kubeedge/api/apis/operations/v1alpha2"
	"github.com/kubeedge/kubeedge/edge/cmd/edgecore/app/options"
	"github.com/kubeedge/kubeedge/edge/pkg/common/message"
	"github.com/kubeedge/kubeedge/pkg/nodetask/actionflow"
	"github.com/kubeedge/kubeedge/pkg/nodetask/configupdate"
	taskmsg "github.com/kubeedge/kubeedge/pkg/nodetask/message"
)

func newConfigUpdateJobRunner() *ActionRunner {
	logger := klog.Background().WithName("config-update-job-runner")
	handler := configUpdateJobActionHandler{}
	runner := &ActionRunner{
		Flow:               actionflow.FlowConfigUpdateJob,
		ReportActionStatus: handler.reportActionStatus,
		GetSpecSerializer:  handler.getSpecSerializer,
		Logger:             logger,
	}
	runner.addAction(string(operationsv1alpha2.ConfigUpdateJobActionCheck), handler.checkItems)
	runner.addAction(string(operationsv1alpha2.ConfigUpdateJobActionBackUp), handler.startConfigUpdate)
	return runner
}

type configUpdateJobActionHandler struct{}

func (configUpdateJobActionHandler) checkItems(
	_ctx context.Context,
	jobName, nodeName string,
	_spec SpecSerializer,
) ActionResponse {
	job := configupdate.Job{Reference: jobName, Node: nodeName}
	return &baseActionResponse{err: job.Validate()}
}

func (configUpdateJobActionHandler) startConfigUpdate(
	_ctx context.Context,
	jobName, nodeName string,
	specser SpecSerializer,
) ActionResponse {
	spec, ok := specser.GetSpec().(*operationsv1alpha2.ConfigUpdateJobSpec)
	if !ok {
		return &baseActionResponse{err: fmt.Errorf("invalid ConfigUpdateJob spec type %T", specser.GetSpec())}
	}
	job := configupdate.Job{Reference: jobName, Node: nodeName}
	dir := configupdate.ResultsDir()
	if job.HasResult(dir) {
		return &baseActionResponse{interrupt: true}
	}
	keadm, err := exec.LookPath("keadm")
	if err != nil {
		return &baseActionResponse{err: err}
	}
	unit := "kubeedge-config-update-" + job.Key()
	args := configUpdateServiceArgs(unit, keadm, job, spec)
	if opts := options.GetEdgeCoreOptions(); opts != nil {
		path, err := filepath.Abs(opts.ConfigFile)
		if err != nil {
			return &baseActionResponse{err: err}
		}
		args = append(args, "--config="+strings.ReplaceAll(path, "$", "$$"))
	}
	output, err := exec.Command("systemd-run", args...).CombinedOutput()
	if err != nil {
		// A duplicate dispatch can arrive while the first service is running
		// or just after it has persisted its result.
		state, _ := exec.Command("systemctl", "show", "--property=ActiveState", "--value", unit+".service").Output()
		switch strings.TrimSpace(string(state)) {
		case "activating", "active", "deactivating", "reloading":
			return &baseActionResponse{interrupt: true}
		}
		if job.HasResult(dir) {
			return &baseActionResponse{interrupt: true}
		}
		return &baseActionResponse{err: fmt.Errorf("could not run configuration update service: %w: %s", err, output)}
	}
	// The worker owns all further status reports, even if it did not end
	// up restarting EdgeCore.
	return &baseActionResponse{interrupt: true}
}

func configUpdateServiceArgs(unit, keadm string, job configupdate.Job, spec *operationsv1alpha2.ConfigUpdateJobSpec) []string {
	args := []string{"--quiet", "--wait", "--collect", "--unit=" + unit, "--", keadm}
	command := buildConfigUpdateArgs(spec.UpdateFields)
	command = append(command, "--job-reference="+job.Reference, "--job-node="+job.Node)
	if spec.TimeoutSeconds != nil {
		command = append(command, "--job-timeout="+strconv.FormatUint(uint64(*spec.TimeoutSeconds), 10))
	}
	for _, arg := range command {
		// systemd-run expands dollar expressions inside ExecStart arguments.
		args = append(args, strings.ReplaceAll(arg, "$", "$$"))
	}
	return args
}

func (h *configUpdateJobActionHandler) getSpecSerializer(specData []byte) (SpecSerializer, error) {
	return NewSpecSerializer(specData, func(d []byte) (any, error) {
		var spec operationsv1alpha2.ConfigUpdateJobSpec
		if err := json.Unmarshal(d, &spec); err != nil {
			return nil, err
		}
		return &spec, nil
	})
}

func (h *configUpdateJobActionHandler) reportActionStatus(jobname, nodename, action string, resp ActionResponse) {
	if resp.NeedInterrupt() && resp.Error() == nil {
		return
	}
	res := taskmsg.Resource{
		APIVersion:   operationsv1alpha2.SchemeGroupVersion.String(),
		ResourceType: operationsv1alpha2.ResourceConfigUpdateJob,
		JobName:      jobname,
		NodeName:     nodename,
	}
	body := taskmsg.UpstreamMessage{
		Action: action,
	}
	if err := resp.Error(); err != nil {
		body.Succ = false
		body.Reason = err.Error()
	} else {
		body.Succ = true
	}
	message.ReportNodeTaskStatus(res, body)
}

func buildConfigUpdateArgs(updateFields map[string]string) []string {
	setFields := make([]string, 0, len(updateFields))
	for updateKey, updateVal := range updateFields {
		setFields = append(setFields, fmt.Sprintf("%s=%s", updateKey, updateVal))
	}
	sort.Strings(setFields)

	return []string{"config-update", "--set", strings.Join(setFields, ",")}
}
