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
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestAtomicReplaceFilePreservesOwnerAndACL(t *testing.T) {
	path := filepath.Join(t.TempDir(), "edgecore.yaml")
	require.NoError(t, os.WriteFile(path, []byte("before"), 0640))
	if os.Geteuid() == 0 {
		require.NoError(t, os.Chown(path, 4000, 4001))
	}
	// Linux POSIX ACL v2: base access entries and a named read-only user.
	acl := binary.LittleEndian.AppendUint32(nil, 2)
	for _, entry := range []struct {
		tag, perm uint16
		id        uint32
	}{
		{1, 6, ^uint32(0)}, {2, 4, 4002}, {4, 4, ^uint32(0)}, {16, 4, ^uint32(0)}, {32, 0, ^uint32(0)},
	} {
		acl = binary.LittleEndian.AppendUint16(acl, entry.tag)
		acl = binary.LittleEndian.AppendUint16(acl, entry.perm)
		acl = binary.LittleEndian.AppendUint32(acl, entry.id)
	}
	const accessACL = "system.posix_acl_access"
	err := unix.Setxattr(path, accessACL, acl, 0)
	if errors.Is(err, unix.ENOTSUP) {
		t.Skip("test filesystem does not support POSIX ACLs")
	}
	require.NoError(t, err)
	original, err := os.Open(path)
	require.NoError(t, err)
	defer original.Close()
	before, err := original.Stat()
	require.NoError(t, err)

	for _, content := range []string{"updated", "restored"} {
		require.NoError(t, AtomicReplaceFile(path, []byte(content), original))
		current, err := os.Stat(path)
		require.NoError(t, err)
		require.Equal(t, before.Mode(), current.Mode())
		require.Equal(t, before.Sys().(*syscall.Stat_t).Uid, current.Sys().(*syscall.Stat_t).Uid)
		require.Equal(t, before.Sys().(*syscall.Stat_t).Gid, current.Sys().(*syscall.Stat_t).Gid)
		buffer := make([]byte, len(acl))
		length, err := unix.Getxattr(path, accessACL, buffer)
		require.NoError(t, err)
		require.Equal(t, acl, buffer[:length])
	}
}
