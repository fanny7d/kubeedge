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

package files

import (
	"errors"
	"fmt"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

func preserveFileAccess(destination, source *os.File, info os.FileInfo) error {
	owner := info.Sys().(*syscall.Stat_t)
	current, err := destination.Stat()
	if err != nil {
		return err
	}
	created := current.Sys().(*syscall.Stat_t)
	if created.Uid != owner.Uid || created.Gid != owner.Gid {
		if err := destination.Chown(int(owner.Uid), int(owner.Gid)); err != nil {
			return err
		}
	}
	if err := destination.Chmod(info.Mode()); err != nil {
		return err
	}
	for _, attribute := range []string{"system.posix_acl_access", "security.selinux"} {
		if err := copyAccessAttribute(int(destination.Fd()), int(source.Fd()), attribute); err != nil {
			return fmt.Errorf("preserve %s: %w", attribute, err)
		}
	}
	return nil
}

func copyAccessAttribute(destination, source int, name string) error {
	size, err := unix.Fgetxattr(source, name, nil)
	if errors.Is(err, unix.ENOTSUP) {
		return nil
	}
	if errors.Is(err, unix.ENODATA) {
		// The directory default ACL can be inherited by the temporary inode.
		if name != "system.posix_acl_access" {
			return nil
		}
		err := unix.Fremovexattr(destination, name)
		if errors.Is(err, unix.ENODATA) || errors.Is(err, unix.ENOTSUP) {
			return nil
		}
		return err
	}
	if err != nil {
		return err
	}
	attribute := make([]byte, size)
	size, err = unix.Fgetxattr(source, name, attribute)
	if err != nil {
		return err
	}
	return unix.Fsetxattr(destination, name, attribute[:size], 0)
}
