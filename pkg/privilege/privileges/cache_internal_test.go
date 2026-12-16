// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package privileges

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/ngaut/pools"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/stretchr/testify/require"
)

func TestEnsureActiveUserSingleflight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var loads atomic.Int32
		release := make(chan struct{})
		pool := util.NewSessionPool(1, func() (pools.Resource, error) {
			loads.Add(1)
			<-release
			return nil, context.DeadlineExceeded
		}, nil, nil, nil)
		defer pool.Close()
		h := NewHandle(pool, nil)
		results := make(chan error, 8)
		for range cap(results) {
			go func() { results <- h.ensureActiveUser(t.Context(), "alice") }()
		}
		synctest.Wait()
		close(release)
		for range cap(results) {
			require.ErrorIs(t, <-results, context.DeadlineExceeded)
		}
		require.Equal(t, int32(1), loads.Load())
	})
}
