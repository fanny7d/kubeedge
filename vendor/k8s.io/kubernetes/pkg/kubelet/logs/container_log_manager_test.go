/*
Copyright 2026 The Kubernetes Authors.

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

package logs

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
	critest "k8s.io/cri-api/pkg/apis/testing"
)

func cleanTestLog(t *testing.T, root, path string) {
	t.Helper()
	runtimeService := critest.NewFakeRuntimeService()
	runtimeService.SetFakeContainers([]*critest.FakeContainer{{
		ContainerStatus: runtimeapi.ContainerStatus{
			Id: "container", State: runtimeapi.ContainerState_CONTAINER_EXITED, LogPath: path,
		},
	}})
	manager := &containerLogManager{runtimeService: runtimeService, podLogsDirectory: root}
	if err := manager.Clean(context.Background(), "container"); err != nil {
		t.Fatalf("Clean() error = %v", err)
	}
}

func createTestLog(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("test log"), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestCleanSkipsUnsafeLogPathsWithoutBlockingContainerRemoval(t *testing.T) {
	root := t.TempDir()
	outside := filepath.Join(t.TempDir(), "0.log")
	createTestLog(t, outside)
	for _, path := range []string{"", ".", "relative.log", root, outside} {
		cleanTestLog(t, root, path)
	}
	if _, err := os.Stat(outside); err != nil {
		t.Fatalf("outside log was modified: %v", err)
	}
}

func TestCleanRemovesOnlyLogsUnderPodLogsDirectory(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "pod", "container", "0.log")
	rotated := path + ".rotated.gz"
	other := filepath.Join(filepath.Dir(path), "1.log")
	for _, file := range []string{path, rotated, other} {
		createTestLog(t, file)
	}
	cleanTestLog(t, root, path)
	for _, file := range []string{path, rotated} {
		if _, err := os.Stat(file); !os.IsNotExist(err) {
			t.Fatalf("expected %q removed, got %v", file, err)
		}
	}
	if _, err := os.Stat(other); err != nil {
		t.Fatalf("unrelated log was modified: %v", err)
	}
}

func TestCleanRejectsSymlinkedLogParent(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	logPath := filepath.Join(outside, "0.log")
	createTestLog(t, logPath)
	link := filepath.Join(root, "container")
	if err := os.Symlink(outside, link); err != nil {
		t.Skipf("cannot create directory symlink: %v", err)
	}
	cleanTestLog(t, root, filepath.Join(link, "0.log"))
	if _, err := os.Stat(logPath); err != nil {
		t.Fatalf("log outside the configured root was modified: %v", err)
	}
}
