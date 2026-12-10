//go:build linux || darwin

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
	"strings"

	"golang.org/x/sys/unix"
)

// Keep a directory descriptor while walking and unlinking. No child component
// may resolve through a symlink, even if it changes during cleanup.
func openContainerLogDirectory(root, relative string) (*os.File, error) {
	flags := unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC
	fd, err := unix.Open(root, flags, 0)
	if err != nil {
		return nil, err
	}
	if relative != "." {
		for _, component := range strings.Split(relative, string(filepath.Separator)) {
			next, err := unix.Openat(fd, component, flags|unix.O_NOFOLLOW, 0)
			_ = unix.Close(fd)
			if err == unix.ELOOP || err == unix.ENOTDIR {
				return nil, fmt.Errorf("%w: %q", errUnsafeLogDirectory, relative)
			}
			if err != nil {
				return nil, err
			}
			fd = next
		}
	}
	return os.NewFile(uintptr(fd), filepath.Join(root, relative)), nil
}

func removeContainerLogEntry(directory *os.File, name string) error {
	return unix.Unlinkat(int(directory.Fd()), name, 0)
}
