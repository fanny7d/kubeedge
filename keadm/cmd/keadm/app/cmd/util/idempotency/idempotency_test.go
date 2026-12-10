/*
Copyright 2025 The KubeEdge Authors.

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

package idempotency

import (
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestIdemptencyRecord(t *testing.T) {
	src := idempotencyRecord
	idempotencyRecord = filepath.Join(t.TempDir(), "idempotency_record")

	defer func() {
		idempotencyRecord = src
	}()

	b, err := Occupy()
	assert.False(t, b)
	assert.NoError(t, err)

	b, err = Occupy()
	assert.True(t, b)
	assert.NoError(t, err)

	err = Release()
	assert.NoError(t, err)
	assert.False(t, IsOccupied())
}

func TestOccupyHasSingleOwner(t *testing.T) {
	old := idempotencyRecord
	idempotencyRecord = filepath.Join(t.TempDir(), "idempotency_record")
	t.Cleanup(func() { idempotencyRecord = old })

	results := make(chan bool, 16)
	var workers sync.WaitGroup
	for range cap(results) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			occupied, err := Occupy()
			assert.NoError(t, err)
			results <- !occupied && err == nil
		}()
	}
	workers.Wait()
	close(results)
	owners := 0
	for owner := range results {
		if owner {
			owners++
		}
	}
	assert.Equal(t, 1, owners)
	assert.NoError(t, Release())
}
