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

package dbclient

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"

	"github.com/kubeedge/kubeedge/edge/pkg/metamanager/dao/models"
)

func TestAuthorizationDeletionRequiresMatchingUIDAndVersion(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "meta.db")), &gorm.Config{})
	require.NoError(t, err)
	rawDB, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = rawDB.Close() })
	require.NoError(t, db.AutoMigrate(&models.Meta{}))

	service := &MetaService{db: db}
	const key = "apps/serviceaccountaccess/agent"
	put := func(uid, version string) {
		require.NoError(t, service.InsertOrUpdate(&models.Meta{
			Key: key, Type: "serviceaccountaccess",
			Value: fmt.Sprintf(`{"metadata":{"uid":%q,"resourceVersion":%q}}`, uid, version),
		}))
	}
	checkCount := func(want int) {
		values, err := service.QueryMeta("key", key)
		require.NoError(t, err)
		require.Len(t, *values, want)
	}

	put("new-uid", "18446744073709551614")
	require.NoError(t, service.DeleteServiceAccountAccess(key, "old-uid", ""))
	checkCount(1)
	require.NoError(t, service.DeleteServiceAccountAccess(key, "new-uid", "18446744073709551613"))
	checkCount(1)
	require.NoError(t, service.DeleteServiceAccountAccess(key, "new-uid", "18446744073709551614"))
	checkCount(0)

	put("current-uid", "12")
	require.NoError(t, service.DeleteServiceAccountAccess(key, "current-uid", ""))
	checkCount(0)
}
