/*
Copyright 2019 The KubeEdge Authors.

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

package edgehub

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/agiledragon/gomonkey/v2"
	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/kubeedge/beehive/pkg/common"
	beehiveContext "github.com/kubeedge/beehive/pkg/core/context"
	"github.com/kubeedge/beehive/pkg/core/model"
	cloudmodules "github.com/kubeedge/kubeedge/cloud/pkg/common/modules"
	"github.com/kubeedge/kubeedge/edge/mocks/edgehub"
	"github.com/kubeedge/kubeedge/edge/pkg/common/message"
	"github.com/kubeedge/kubeedge/edge/pkg/common/modules"
	"github.com/kubeedge/kubeedge/edge/pkg/edgehub/config"
	msghandler "github.com/kubeedge/kubeedge/edge/pkg/edgehub/messagehandler"
)

func init() {
	add := &common.ModuleInfo{
		ModuleName: modules.EdgeHubModuleName,
		ModuleType: common.MsgCtxTypeChannel,
	}

	beehiveContext.InitContext([]string{common.MsgCtxTypeChannel})

	beehiveContext.AddModule(add)
	beehiveContext.AddModuleGroup(modules.EdgeHubModuleName, modules.EdgeHubModuleName)
}

// TestDispatch() tests whether the messages are properly dispatched to their respective modules
func TestDispatch(t *testing.T) {
	var handleLog string

	patches := gomonkey.NewPatches()
	defer patches.Reset()

	patches.ApplyFunc(beehiveContext.SendToGroup, func(group string, _msg model.Message) {
		handleLog = fmt.Sprintf("send to %s group", group)
	})
	patches.ApplyFunc(beehiveContext.Send, func(module string, _msg model.Message) {
		handleLog = fmt.Sprintf("send to %s module", module)
	})
	patches.ApplyFunc(beehiveContext.SendResp, func(msg model.Message) {
		handleLog = fmt.Sprintf("send response to %s", msg.GetParentID())
	})

	tests := []struct {
		name              string
		message           *model.Message
		expectedHandleLog string
		expectedError     string
	}{
		{
			name: "error case in dispatch",
			message: model.NewMessage("test").
				BuildRouter(modules.EdgeHubModuleName, modules.EdgedGroup, "", ""),
			expectedError: "failed to handle message, no handler found for the message, message group: edged",
		},
		{
			name: "dispatch to twin group and not support response",
			message: model.NewMessage("parent").
				BuildRouter(modules.EdgeHubModuleName, modules.TwinGroup, "", ""),
			expectedHandleLog: "send to twin group",
		},
		{
			name: "dispatch to event bus module",
			message: model.NewMessage("").
				BuildRouter("router_eventbus", message.UserGroupName, "", ""),
			expectedHandleLog: "send to eventbus module",
		},
		{
			name: "dispatch to service bus module",
			message: model.NewMessage("").
				BuildRouter("router_servicebus", message.UserGroupName, "", ""),
			expectedHandleLog: "send to servicebus module",
		},
		{
			name: "dispatch to service bus module to call response",
			message: model.NewMessage("parent").
				BuildRouter("router_servicebus", message.UserGroupName, "", ""),
			expectedHandleLog: "send response to parent",
		},
		{
			name: "dispatch to meta group with resource message group",
			message: model.NewMessage("").
				BuildRouter(modules.EdgeHubModuleName, message.ResourceGroupName, "", ""),
			expectedHandleLog: "send to meta group",
		},
		{
			name: "dispatch to meta group with func message group",
			message: model.NewMessage("").
				BuildRouter(modules.EdgeHubModuleName, message.FuncGroupName, "", ""),
			expectedHandleLog: "send to meta group",
		},
		{
			name: "dispatch to meta group to call response",
			message: model.NewMessage("parent").
				BuildRouter(modules.EdgeHubModuleName, message.FuncGroupName, "", ""),
			expectedHandleLog: "send response to parent",
		},
		{
			name: "dispatch to taskmassage module and not support response",
			message: model.NewMessage("parent").
				BuildRouter(modules.EdgeHubModuleName, cloudmodules.TaskManagerModuleName, "", ""),
			expectedHandleLog: "send to taskmanager module",
		},
	}

	msghandler.RegisterHandlers()
	hub := &hubSession{}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handleLog = ""
			err := hub.dispatch(*tt.message)
			if tt.expectedError != "" {
				require.ErrorContains(t, err, tt.expectedError)
			} else {
				require.NoError(t, err)
				require.Equal(t, tt.expectedHandleLog, handleLog)
			}

			// New logic, ignore it
			if tt.message.GetGroup() == cloudmodules.TaskManagerModuleName {
				return
			}

			// Verify that logic has not changed due to changes
			handleLog = ""
			checkSameAsHistoricalDispatch(*tt.message)
			if tt.expectedError != "" {
				require.False(t, checkSameAsHistoricalDispatchFilter(*tt.message))
			} else {
				require.True(t, checkSameAsHistoricalDispatchFilter(*tt.message))
				require.Equal(t, tt.expectedHandleLog, handleLog)
			}
		})
	}
}

func checkSameAsHistoricalDispatchFilter(msg model.Message) bool {
	group := msg.GetGroup()
	return group == message.ResourceGroupName || group == modules.TwinGroup ||
		group == message.FuncGroupName || group == message.UserGroupName
}

func checkSameAsHistoricalDispatch(msg model.Message) {
	group := msg.GetGroup()
	md := ""
	switch group {
	case message.ResourceGroupName:
		md = modules.MetaGroup
	case modules.TwinGroup:
		md = modules.TwinGroup
	case message.FuncGroupName:
		md = modules.MetaGroup
	case message.UserGroupName:
		md = modules.BusGroup
	}

	if group == modules.TwinGroup {
		beehiveContext.SendToGroup(md, msg)
		return
	}

	if msg.GetParentID() != "" {
		beehiveContext.SendResp(msg)
		return
	}
	if group == message.UserGroupName && msg.GetSource() == "router_eventbus" {
		beehiveContext.Send(modules.EventBusModuleName, msg)
	} else if group == message.UserGroupName && msg.GetSource() == "router_servicebus" {
		beehiveContext.Send(modules.ServiceBusModuleName, msg)
	} else {
		beehiveContext.SendToGroup(md, msg)
	}
}

// TestRouteToEdge() is used to test whether the message received from websocket is dispatched to the required modules
func TestRouteToEdge(t *testing.T) {
	mockCtrl := gomock.NewController(t)
	defer mockCtrl.Finish()
	mockAdapter := edgehub.NewMockAdapter(mockCtrl)
	hub := &hubSession{}
	hub.chClient = mockAdapter

	tests := []struct {
		name         string
		hub          *hubSession
		receiveTimes int
	}{
		{
			name:         "Route to edge with proper input",
			hub:          hub,
			receiveTimes: 0,
		},
		{
			name:         "Receive Error in route to edge",
			hub:          hub,
			receiveTimes: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockAdapter.EXPECT().Receive().
				Return(*model.NewMessage("test").BuildRouter(modules.EdgeHubModuleName, modules.EdgedGroup, "", ""), nil).
				Times(tt.receiveTimes)
			mockAdapter.EXPECT().Receive().
				Return(*model.NewMessage("test").BuildRouter(modules.EdgeHubModuleName, modules.TwinGroup, "", ""), nil).
				Times(tt.receiveTimes)
			mockAdapter.EXPECT().Receive().
				Return(*model.NewMessage(""), errors.New("Connection Refused")).
				Times(1)
			tt.hub.disconnected = make(chan struct{})
			go tt.hub.routeToEdge()
			select {
			case <-tt.hub.disconnected:
			case <-time.After(time.Second):
				t.Fatal("reader did not signal transport failure")
			}
		})
	}
}

// TestSendToCloud() tests whether the send to cloud functionality works properly
func TestSendToCloud(t *testing.T) {
	mockCtrl := gomock.NewController(t)
	defer mockCtrl.Finish()
	mockAdapter := edgehub.NewMockAdapter(mockCtrl)

	msg := model.NewMessage("").BuildHeader("test_id", "", 1)
	msg.Header.Sync = true
	tests := []struct {
		name            string
		hub             *hubSession
		message         model.Message
		expectedError   string
		mockError       error
		HeartbeatPeriod int32
	}{
		{
			name: "send to cloud with proper input",
			hub: &hubSession{
				chClient: mockAdapter,
			},
			HeartbeatPeriod: 6,
			message:         *msg,
			expectedError:   "",
			mockError:       nil,
		},
		{
			name: "Wait Error in send to cloud",
			hub: &hubSession{
				chClient: mockAdapter,
			},
			HeartbeatPeriod: 3,
			message:         *msg,
			expectedError:   "",
			mockError:       nil,
		},
		{
			name: "Send Failure in send to cloud",
			hub: &hubSession{
				chClient: mockAdapter,
			},
			HeartbeatPeriod: 3,
			message:         model.Message{},
			expectedError:   "failed to send message, error: Connection Refused",
			mockError:       errors.New("Connection Refused"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockAdapter.EXPECT().Send(gomock.Any()).Return(tt.mockError).Times(1)
			config.Config.Heartbeat = tt.HeartbeatPeriod
			err := tt.hub.sendToCloud(tt.message)
			if tt.expectedError != "" {
				require.ErrorContains(t, err, tt.expectedError)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestRouteToCloud(t *testing.T) {
	ctrl := gomock.NewController(t)
	client := edgehub.NewMockAdapter(ctrl)
	hub := hubSession{chClient: client}
	out := make(chan model.Message, 1)
	msg := *model.NewMessage("").BuildHeader("test_id", "", 1)
	out <- msg
	gomock.InOrder(
		client.EXPECT().Send(gomock.Any()).Return(nil),
		client.EXPECT().Send(msg).Return(errors.New("connection refused")),
	)
	hub.routeToCloud(out, nil, time.Hour)
}

func TestKeepalive(t *testing.T) {
	ctrl := gomock.NewController(t)
	client := edgehub.NewMockAdapter(ctrl)
	hub := hubSession{chClient: client}
	count := 0
	client.EXPECT().Send(gomock.Any()).DoAndReturn(func(msg model.Message) error {
		require.Equal(t, message.OperationKeepalive, msg.GetOperation())
		require.Equal(t, "ping", msg.GetContent())
		count++
		if count == 2 {
			return errors.New("heartbeat write failed")
		}
		return nil
	}).Times(2)
	hub.routeToCloud(nil, nil, 10*time.Millisecond)
}

func TestSessionDisconnectIsolation(t *testing.T) {
	ctrl := gomock.NewController(t)
	client := edgehub.NewMockAdapter(ctrl)
	old := hubSession{chClient: client, disconnected: make(chan struct{})}
	next := hubSession{chClient: client, disconnected: make(chan struct{})}
	client.EXPECT().Receive().Return(model.Message{}, errors.New("old read failed"))
	old.routeToEdge()
	client.EXPECT().Send(gomock.Any()).Return(nil).Times(2)
	out := make(chan model.Message)
	done := make(chan struct{})
	go func() {
		defer close(done)
		next.routeToCloud(out, nil, time.Hour)
	}()
	select {
	case out <- *model.NewMessage(""):
	case <-time.After(time.Second):
		t.Fatal("old reader interrupted new connection")
	}
	close(next.disconnected)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("writer blocked on empty outgoing queue")
	}
}

func TestReconnectBackoff(t *testing.T) {
	delay := time.Duration(0)
	for _, seconds := range []int{1, 2, 4, 8, 16, 30, 30} {
		delay = nextBackoff(delay)
		require.Equal(t, time.Duration(seconds)*time.Second, delay)
	}
}
