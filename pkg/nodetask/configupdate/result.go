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
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/kubeedge/api/apis/common/constants"
	"github.com/kubeedge/kubeedge/pkg/nodetask/message"
	"github.com/kubeedge/kubeedge/pkg/util/files"
)

// Job identifies the CloudCore task to which a configuration change belongs.
type Job struct {
	Reference string
	Node      string
}

func (j Job) Validate() error {
	if _, _, err := message.ParseJobReference(j.Reference); err != nil {
		return err
	}
	if j.Node == "" || strings.ContainsAny(j.Reference+j.Node, "/\\") {
		return fmt.Errorf("invalid configuration update job or node name")
	}
	return nil
}

func (j Job) Key() string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(j.Reference+"\x00"+j.Node)))
}

func ResultsDir() string {
	return filepath.Join(constants.KubeEdgePath, "config-update-results")
}

func (j Job) ResultPath(dir string) string {
	return filepath.Join(dir, j.Key()+".json")
}

func (j Job) AcknowledgedPath(dir string) string {
	return filepath.Join(dir, j.Key()+".done")
}

// HasResult prevents a duplicate dispatch from applying an already executed job.
func (j Job) HasResult(dir string) bool {
	for _, path := range []string{j.ResultPath(dir), j.AcknowledgedPath(dir)} {
		if _, err := os.Stat(path); err == nil {
			return true
		}
	}
	return false
}

// ResultRetention allows upload after a reconnect even for jobs with a very
// short cloud-side deadline. CloudCore owns the terminal timeout decision.
func ResultRetention(timeout time.Duration) time.Duration {
	return max(10*time.Minute, timeout)
}

// Result survives EdgeCore restarting while keadm is applying a configuration.
type Result struct {
	Job       Job
	ExpiresAt time.Time
	Actions   []message.UpstreamMessage
}

func (r Result) Write(dir string) error {
	if err := r.Job.Validate(); err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return files.AtomicWriteFile(r.Job.ResultPath(dir), data, 0600)
}
