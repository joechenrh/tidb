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

package multiks

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/tidb/pkg/bindinfo"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/kv"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/stretchr/testify/require"
)

// BootstrapOptionsForTest keeps mock-store hydration on the manager's cache policy.
func (m *Manager) BootstrapOptionsForTest(store kv.Storage) session.MultiKSBootstrapOptions {
	return session.MultiKSBootstrapOptions{
		PodServerID:  m.ServerID(),
		RunDDL:       true,
		LazyDDL:      true,
		PlanCache:    m.scopedPlanCache(store),
		BindingCache: &multiKSBindingCache{},
	}
}

func TestScopedInstancePlanCacheIsolationAndCleanup(t *testing.T) {
	m := NewManager(Config{SharedPlanCacheMB: 1})
	defer m.Close()
	pcA := &scopedInstancePlanCache{shared: m.planCache, prefix: "ks_alpha\x00"}
	pcB := &scopedInstancePlanCache{shared: m.planCache, prefix: "ks_beta\x00"}
	vA := &plannercore.PlanCacheValue{Memory: 128}
	vB := &plannercore.PlanCacheValue{Memory: 256}
	require.True(t, pcA.Put("same-sql-key", vA, nil))
	require.True(t, pcB.Put("same-sql-key", vB, nil))

	gotA, ok := pcA.Get("same-sql-key", nil)
	require.True(t, ok)
	require.Same(t, vA, gotA)

	gotB, ok := pcB.Get("same-sql-key", nil)
	require.True(t, ok)
	require.Same(t, vB, gotB)

	require.Len(t, pcA.All(), 1)
	require.Len(t, pcB.All(), 1)

	other := NewManager(Config{SharedPlanCacheMB: 1})
	defer other.Close()
	require.Zero(t, other.planCache.Size())
	require.True(t, other.planCache.Put(pcA.prefix+"same-sql-key", vB, nil))

	// Evicting ks_alpha must remove only ks_alpha's entries while keeping ks_beta intact.
	_, n := pcA.Evict(true)
	require.Equal(t, 1, n)
	_, ok = pcA.Get("same-sql-key", nil)
	require.False(t, ok)
	gotB, ok = pcB.Get("same-sql-key", nil)
	require.True(t, ok)
	require.Same(t, vB, gotB)

	m.Close()
	require.Zero(t, pcB.Size())
	require.Zero(t, m.planCache.MemUsage())
	require.Equal(t, int64(1), other.planCache.Size())
}

func TestMultiKSBindingCacheBasicOperations(t *testing.T) {
	c := &multiKSBindingCache{maxCost: 1 << 20}
	defer c.Close()

	require.Equal(t, 0, c.Size())
	require.Nil(t, c.GetBinding("d1"))
	require.Nil(t, c.GetAllBindings())

	b1 := &bindinfo.Binding{SQLDigest: "d1", BindSQL: "SELECT /*+ use_index(t, idx) */ * FROM t"}
	b2 := &bindinfo.Binding{SQLDigest: "d2", BindSQL: "SELECT * FROM t2"}
	require.NoError(t, c.SetBinding("d1", b1))
	require.NoError(t, c.SetBinding("d2", b2))
	require.Equal(t, 2, c.Size())
	require.Equal(t, b1, c.GetBinding("d1"))
	require.Len(t, c.GetAllBindings(), 2)

	c.RemoveBinding("d1")
	require.Nil(t, c.GetBinding("d1"))
	require.Equal(t, 1, c.Size())
	require.Equal(t, int64(b2.Size()), c.GetMemUsage())
	require.NoError(t, c.SetBinding("d2", b2))
	require.Equal(t, int64(b2.Size()), c.GetMemUsage())
	c.SetMemCapacity(1)
	require.Zero(t, c.GetMemUsage())
	require.NoError(t, c.SetBinding("d2", b2))
	require.Zero(t, c.Size())
}

func TestAuditMultiKSBindingCacheEnforcesMaxCost(t *testing.T) {
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.MultiKeyspace.Enabled = true
	})

	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	dom, err := session.BootstrapSessionMultiKS(context.Background(), store, session.MultiKSBootstrapOptions{BindingCache: &multiKSBindingCache{}, RunDDL: true, LazyDDL: true})
	require.NoError(t, err)
	defer dom.Close()

	se, err := session.CreateSessionWithDomain(store, dom)
	require.NoError(t, err)
	defer se.Close()
	_, err = se.Execute(context.Background(), "CREATE DATABASE IF NOT EXISTS btest")
	require.NoError(t, err)
	_, err = se.Execute(context.Background(), "CREATE TABLE btest.t (id INT PRIMARY KEY, v INT, INDEX idx_v(v))")
	require.NoError(t, err)

	_, err = se.Execute(context.Background(), "USE btest")
	require.NoError(t, err)

	prevQuota := vardef.MemQuotaBindingCache.Load()
	vardef.MemQuotaBindingCache.Store(2048) // 2 KB cap
	defer vardef.MemQuotaBindingCache.Store(prevQuota)

	bh := dom.BindingHandle()
	require.NotNil(t, bh)
	bh.SetMemCapacity(2048)

	for i := 0; i < 40; i++ {
		extra := strings.Repeat(" + 1", i+1)
		orig := fmt.Sprintf("SELECT * FROM btest.t WHERE v = 1 AND id > 0%s", extra)
		bound := fmt.Sprintf("SELECT /*+ USE_INDEX(t, idx_v) */ * FROM btest.t WHERE v = 1 AND id > 0%s", extra)
		_, err := se.Execute(context.Background(), fmt.Sprintf("CREATE GLOBAL BINDING FOR %s USING %s", orig, bound))
		require.NoError(t, err)
	}
	require.LessOrEqual(t, bh.GetMemUsage(), int64(2048), "multiKSBindingCache must enforce maxCost memory cap")

	// Shrinking capacity dynamically must also evict existing cached bindings down to the new cap.
	bh.SetMemCapacity(600)
	require.LessOrEqual(t, bh.GetMemUsage(), int64(600), "SetMemCapacity must evict cached bindings down to new maxCost")
}

func TestAuditScopedInstancePlanCacheLimitsAndKeyspaceIncarnations(t *testing.T) {
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.MultiKeyspace.Enabled = true
		conf.MultiKeyspace.SharedPlanCacheMB = 16
	})

	m := NewManager(ConfigFromGlobal())
	defer m.Close()
	// Incarnation 1 of "sandbox_ks" (KeyspaceID=10) vs Incarnation 2 of "sandbox_ks" (KeyspaceID=11)
	st1, err := mockstore.NewMockStore(
		mockstore.WithStoreType(mockstore.MockTiKV),
		mockstore.WithPath(t.TempDir()),
		mockstore.WithCurrentKeyspaceMeta(&keyspacepb.KeyspaceMeta{
			Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 10},
			Name:     "sandbox_ks",
			State:    keyspacepb.KeyspaceState_ENABLED,
		}),
	)
	require.NoError(t, err)
	defer func() { _ = st1.Close() }()
	st2, err := mockstore.NewMockStore(
		mockstore.WithStoreType(mockstore.MockTiKV),
		mockstore.WithPath(t.TempDir()),
		mockstore.WithCurrentKeyspaceMeta(&keyspacepb.KeyspaceMeta{
			Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 11},
			Name:     "sandbox_ks",
			State:    keyspacepb.KeyspaceState_ENABLED,
		}),
	)
	require.NoError(t, err)
	defer func() { _ = st2.Close() }()

	dom1, err := session.BootstrapSessionMultiKS(context.Background(), st1, m.BootstrapOptionsForTest(st1))
	require.NoError(t, err)
	closeFirst := sync.OnceFunc(dom1.Close)
	defer closeFirst()

	dom2, err := session.BootstrapSessionMultiKS(context.Background(), st2, m.BootstrapOptionsForTest(st2))
	require.NoError(t, err)
	defer dom2.Close()

	pc1 := dom1.GetInstancePlanCache()
	pc2 := dom2.GetInstancePlanCache()
	require.NotNil(t, pc1)
	require.NotNil(t, pc2)

	// Calling SetLimits on one tenant's scoped view must NOT clobber the global shared cache budget!
	origSoft, origHard := pc2.GetLimits()
	require.Equal(t, int64(16<<20), origHard)
	pc1.SetLimits(123, 456)
	afterSoft, afterHard := pc2.GetLimits()
	require.Equal(t, origSoft, afterSoft)
	require.Equal(t, origHard, afterHard, "tenant SetLimits must not overwrite shared plan cache budget")

	require.True(t, pc1.Put("key", &plannercore.PlanCacheValue{Memory: 128}, nil))
	require.True(t, pc2.Put("key", &plannercore.PlanCacheValue{Memory: 256}, nil))
	closeFirst()
	require.Zero(t, pc1.Size())
	require.Equal(t, int64(1), pc2.Size())
	require.Equal(t, int64(1), m.planCache.Size())
}
