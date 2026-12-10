//go:build !linux && !darwin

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

package logs

import (
	"fmt"
	"os"
	"path/filepath"
)

func openContainerLogDirectory(root, relative string) (*os.File, error) {
	realRoot, err := filepath.EvalSymlinks(root)
	if err != nil {
		return nil, err
	}
	path := filepath.Join(realRoot, relative)
	if err := checkContainerLogDirectory(path); err != nil {
		return nil, err
	}
	return os.Open(path)
}

func removeContainerLogEntry(directory *os.File, name string) error {
	if err := checkContainerLogDirectory(directory.Name()); err != nil {
		return err
	}
	return os.Remove(filepath.Join(directory.Name(), name))
}

func checkContainerLogDirectory(path string) error {
	realPath, err := filepath.EvalSymlinks(path)
	if err != nil {
		return err
	}
	// The resolved root is trusted, but child directory links and junctions
	// are not.
	if realPath != path {
		return fmt.Errorf("%w: %q", errUnsafeLogDirectory, path)
	}
	return nil
}
