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
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	"github.com/google/uuid"
	"github.com/kubeedge/kubeedge/pkg/util/files"
)

// StartupProbe ties the ready notification to one restart and its new process.
type StartupProbe struct {
	Token       string
	PreviousPID int
	ReadyPID    int
}

const (
	requestName = "startup.request"
	readyName   = "startup.ready"
)

func BeginStartupProbe(dir string, previousPID int) (StartupProbe, error) {
	probe := StartupProbe{Token: uuid.NewString(), PreviousPID: previousPID}
	return probe, writeStartupProbe(dir, requestName, probe)
}

func (probe StartupProbe) IsReady(dir string, runningPID int) (bool, error) {
	report, err := readStartupProbe(dir, readyName)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return runningPID > 0 && runningPID != probe.PreviousPID &&
		report.Token == probe.Token && report.ReadyPID == runningPID, nil
}

func MarkReady(dir string, pid int) error {
	probe, err := readStartupProbe(dir, requestName)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if pid <= 0 || pid == probe.PreviousPID {
		return nil
	}
	probe.ReadyPID = pid
	return writeStartupProbe(dir, readyName, probe)
}

func (probe StartupProbe) Cleanup(dir string) {
	_ = os.Remove(filepath.Join(dir, requestName))
	_ = os.Remove(filepath.Join(dir, readyName))
}

func readStartupProbe(dir, name string) (StartupProbe, error) {
	data, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		return StartupProbe{}, err
	}
	var probe StartupProbe
	err = json.Unmarshal(data, &probe)
	return probe, err
}

func writeStartupProbe(dir, name string, probe StartupProbe) error {
	data, err := json.Marshal(probe)
	if err != nil {
		return err
	}
	return files.AtomicWriteFile(filepath.Join(dir, name), data, 0600)
}
