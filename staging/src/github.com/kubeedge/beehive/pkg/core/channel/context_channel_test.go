package channel

import (
	"runtime"
	"testing"
	"time"

	"github.com/kubeedge/beehive/pkg/core/model"
)

func TestSendSyncRetainsImmediateResponse(t *testing.T) {
	// Keep the receiver running after it hands off the request. The requester
	// cannot first enter the receive select on another scheduler thread.
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	req := make(chan model.Message)
	ctx := &Context{
		channels:     map[string]chan model.Message{"peer": req},
		anonChannels: make(map[string]chan model.Message),
	}
	done := make(chan error, 1)
	go func() {
		resp, err := ctx.SendSync("peer", *model.NewMessage(""), 200*time.Millisecond)
		if err == nil && resp.GetContent() != "first" {
			t.Errorf("got response %v, want first", resp.GetContent())
		}
		done <- err
	}()
	// Let the sender block on the unbuffered request channel first.
	runtime.Gosched()
	select {
	case msg := <-req:
		ctx.SendResp(*model.NewMessage(msg.GetID()).FillBody("first"))
		ctx.SendResp(*model.NewMessage(msg.GetID()).FillBody("duplicate"))
	case <-time.After(time.Second):
		t.Fatal("request was not received")
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
