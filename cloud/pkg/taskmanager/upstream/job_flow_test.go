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

package upstream

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	edgeconfig "github.com/kubeedge/api/apis/componentconfig/edgecore/v1alpha2"
	ops "github.com/kubeedge/api/apis/operations/v1alpha2"
	"github.com/kubeedge/beehive/pkg/common"
	beehive "github.com/kubeedge/beehive/pkg/core/context"
	"github.com/kubeedge/beehive/pkg/core/model"
	"github.com/kubeedge/kubeedge/cloud/pkg/common/messagelayer"
	cloudmodules "github.com/kubeedge/kubeedge/cloud/pkg/common/modules"
	"github.com/kubeedge/kubeedge/cloud/pkg/taskmanager/executor"
	"github.com/kubeedge/kubeedge/cloud/pkg/taskmanager/status"
	"github.com/kubeedge/kubeedge/cloud/pkg/taskmanager/wrap"
	"github.com/kubeedge/kubeedge/edge/cmd/edgecore/app/options"
	edgemodules "github.com/kubeedge/kubeedge/edge/pkg/common/modules"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/dao"
	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/dao/dbclient"
	edgetasks "github.com/kubeedge/kubeedge/edge/pkg/taskmanager"
	"github.com/kubeedge/kubeedge/edge/pkg/taskmanager/actions"
	taskmsg "github.com/kubeedge/kubeedge/pkg/nodetask/message"
)

type testActionResult struct{ err error }

func (result testActionResult) Error() error        { return result.err }
func (result testActionResult) NeedInterrupt() bool { return false }

func receiveJobMessage(t *testing.T, module string) model.Message {
	t.Helper()
	type result struct {
		msg model.Message
		err error
	}
	messages := make(chan result, 1)
	go func() {
		msg, err := beehive.Receive(module)
		messages <- result{msg, err}
	}()
	select {
	case received := <-messages:
		require.NoError(t, received.err)
		return received.msg
	case <-time.After(3 * time.Second):
		t.Fatalf("no job message received by %s", module)
		return model.Message{}
	}
}

func TestDispatchAndReportAllJobTypes(t *testing.T) {
	ctx := context.Background()
	beehive.InitContext([]string{common.MsgCtxTypeChannel})
	for _, module := range []string{cloudmodules.CloudHubModuleName, edgemodules.EdgeHubModuleName} {
		beehive.AddModule(&common.ModuleInfo{ModuleName: module, ModuleType: common.MsgCtxTypeChannel})
		t.Cleanup(func() { beehive.Cleanup(module) })
	}
	edgeOptions := options.NewEdgeCoreOptions()
	edgeOptions.ConfigFile = filepath.Join(t.TempDir(), "edgecore.yaml")
	require.NoError(t, os.WriteFile(edgeOptions.ConfigFile, []byte("{}\n"), 0600))
	_, err := edgeOptions.Config()
	require.NoError(t, err)
	dao.Init(":memory:", &edgeconfig.MetaManager{Enable: true})
	db, err := dao.GetDB().DB()
	require.NoError(t, err)
	db.SetMaxOpenConns(1)
	edgetasks.InitRunner()

	const node = "node"
	meta := metav1.ObjectMeta{Name: "job", UID: "current-uid"}
	configJob := &ops.ConfigUpdateJob{
		ObjectMeta: meta,
		Spec:       ops.ConfigUpdateJobSpec{UpdateFields: map[string]string{"modules.edged.hostnameOverride": node}},
		Status: ops.ConfigUpdateJobStatus{NodeStatus: []ops.ConfigUpdateJobNodeTaskStatus{
			{NodeName: node, Phase: ops.NodeTaskPhasePending},
		}},
	}
	configHandler := func(update func(context.Context, status.TryUpdateStatusOptions) error) UpstreamHandler {
		return &ConfigUpdateJobHandler{updateStatus: update}
	}
	tests := []struct {
		resource string
		scenario string
		job      any
		flow     []string
		fail     string
		handler  func(func(context.Context, status.TryUpdateStatusOptions) error) UpstreamHandler
	}{
		{
			resource: ops.ResourceImagePrePullJob,
			job: &ops.ImagePrePullJob{
				ObjectMeta: meta,
				Spec: ops.ImagePrePullJobSpec{ImagePrePullTemplate: ops.ImagePrePullTemplate{
					Images: []string{"registry.example.invalid/team/image:v1"}, ImageSecret: "default/registry-credentials",
				}},
				Status: ops.ImagePrePullJobStatus{NodeStatus: []ops.ImagePrePullNodeTaskStatus{
					{NodeName: node, Phase: ops.NodeTaskPhasePending},
				}},
			},
			flow: []string{"Check", "Pull"},
			handler: func(update func(context.Context, status.TryUpdateStatusOptions) error) UpstreamHandler {
				return &ImagePrePullJobHandler{updateStatus: update}
			},
		},
		{
			resource: ops.ResourceNodeUpgradeJob,
			job: &ops.NodeUpgradeJob{
				ObjectMeta: meta,
				Spec:       ops.NodeUpgradeJobSpec{Version: "v1.23.1", RequireConfirmation: true},
				Status: ops.NodeUpgradeJobStatus{NodeStatus: []ops.NodeUpgradeJobNodeTaskStatus{
					{NodeName: node, Phase: ops.NodeTaskPhasePending},
				}},
			},
			flow: []string{"Check", "WaitingConfirmation", "BackUp", "Upgrade"},
			handler: func(update func(context.Context, status.TryUpdateStatusOptions) error) UpstreamHandler {
				return &NodeUpgradeJobHandler{updateStatus: update}
			},
		},
		{
			resource: ops.ResourceConfigUpdateJob,
			scenario: "/success",
			job:      configJob,
			flow:     []string{"Check", "BackUp", "Update"},
			handler:  configHandler,
		},
		{
			resource: ops.ResourceConfigUpdateJob,
			scenario: "/rollback",
			job:      configJob,
			flow:     []string{"Check", "BackUp", "Update", "RollBack"},
			fail:     "Update",
			handler:  configHandler,
		},
	}

	for _, tt := range tests {
		t.Run(tt.resource+tt.scenario, func(t *testing.T) {
			job, err := wrap.WithEventObj(tt.job)
			require.NoError(t, err)
			claim := make(chan ops.NodeTaskPhase, 1)
			current, loaded, err := executor.NewNodeTaskExecutor(ctx, job,
				func(_ context.Context, _ wrap.NodeJob, task wrap.NodeJobTask) error {
					claim <- task.Phase()
					return nil
				}, func(_ string, message model.Message) error {
					return messagelayer.TaskManagerMessageLayer().Send(message)
				})
			require.NoError(t, err)
			require.False(t, loaded)
			t.Cleanup(current.Interrupt)
			done := make(chan struct{})
			go func() {
				current.Execute(ctx, []string{node})
				close(done)
			}()

			downstream := receiveJobMessage(t, cloudmodules.CloudHubModuleName)
			require.Equal(t, ops.NodeTaskPhaseInProgress, <-claim)
			res := taskmsg.ParseResource(downstream.GetResource())
			require.Equal(t, taskmsg.JobReference(meta.Name, meta.UID), res.JobName)

			var updates []status.TryUpdateStatusOptions
			handler := tt.handler(func(_ context.Context, opts status.TryUpdateStatusOptions) error {
				updates = append(updates, opts)
				return nil
			})
			old := res
			old.JobName = taskmsg.JobReference(meta.Name, "old-uid")
			require.NoError(t, handleUpstreamMessage(ctx, handler, taskmsg.UpstreamMessage{
				Action: tt.flow[len(tt.flow)-1],
				Succ:   true,
			}, old))
			require.EqualValues(t, "old-uid", updates[0].JobUID)
			select {
			case <-done:
				t.Fatal("a report for the old job released the current executor")
			case <-time.After(20 * time.Millisecond):
			}

			// Keep the actual edge serializer, action flow and reporter. Replace only
			// the operations that touch the runtime, filesystem or installed binaries.
			original := actions.GetRunner(tt.resource)
			runner := *original
			runner.Actions = make(map[string]actions.ActionFun, len(tt.flow))
			for _, action := range tt.flow {
				runner.Actions[action] = func(_ context.Context, jobRef, nodeName string, spec actions.SpecSerializer) actions.ActionResponse {
					require.Equal(t, res.JobName, jobRef)
					require.Equal(t, node, nodeName)
					require.Equal(t, job.Spec(), reflect.Indirect(reflect.ValueOf(spec.GetSpec())).Interface())
					if action == tt.fail {
						return testActionResult{err: errors.New("simulated update failure")}
					}
					return testActionResult{}
				}
			}
			if tt.resource == ops.ResourceNodeUpgradeJob {
				runner.Actions[string(ops.NodeUpgradeJobActionWaitingConfirmation)] =
					original.Actions[string(ops.NodeUpgradeJobActionWaitingConfirmation)]
			}
			actions.RegisterRunner(tt.resource, &runner)
			t.Cleanup(func() { actions.RegisterRunner(tt.resource, original) })

			require.NoError(t, edgetasks.RunTask(&downstream))
			for i, action := range tt.flow {
				if tt.resource == ops.ResourceNodeUpgradeJob && action == string(ops.NodeUpgradeJobActionBackUp) {
					// EdgeCore resumes a confirmed job with the reference loaded from SQLite.
					require.NoError(t, dbclient.NewUpgrade().DeleteJob(old.JobName, node))
					jobRef, nodeName, spec, err := dbclient.NewUpgrade().Get()
					require.NoError(t, err)
					require.Equal(t, res.JobName, jobRef)
					require.Equal(t, node, nodeName)
					require.NotNil(t, spec)
					payload, err := json.Marshal(spec)
					require.NoError(t, err)
					runner.RunAction(ctx, jobRef, nodeName, action, payload)
				}
				report := receiveJobMessage(t, edgemodules.EdgeHubModuleName)
				upmsg, resource, err := parseUpstreamMessage(report)
				require.NoError(t, err)
				require.Equal(t, res, resource)
				require.Equal(t, action, upmsg.Action)
				require.NoError(t, handleUpstreamMessage(ctx, handler, upmsg, resource))

				update := updates[i+1]
				require.Equal(t, meta.UID, update.JobUID)
				require.Equal(t, meta.Name, update.JobName)
				require.Equal(t, node, update.NodeName)
				if i < len(tt.flow)-1 {
					require.Equal(t, ops.NodeTaskPhaseInProgress, update.Phase)
				} else if tt.resource == ops.ResourceConfigUpdateJob && action == string(ops.ConfigUpdateJobActionRollBack) {
					require.Equal(t, ops.NodeTaskPhaseFailure, update.Phase)
				} else {
					require.Equal(t, ops.NodeTaskPhaseSuccessful, update.Phase)
				}
				if action == tt.fail {
					require.Equal(t, "simulated update failure", update.Reason)
				}
			}
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Fatal("the final report did not release the slot")
			}
		})
	}
}
