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

package multiks_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/multiks"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/stretchr/testify/require"
)

// FuzzMultiKSManagerDeterministicOps fuzzes arbitrary interleaved Acquire,
// Release, EvictIdleNow, AcquireHydratedForRPC, SnapshotStatus, and hydration
// errors across bounded MaxActive pools, verifying reference-count invariants,
// zero double-close, and zero cross-keyspace RPC leakage.
func FuzzMultiKSManagerDeterministicOps(f *testing.F) {
	f.Add([]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11})
	f.Add([]byte{1, 1, 2, 2, 3, 4, 5, 0, 1, 2, 6, 7, 8, 9, 255, 128})

	f.Fuzz(func(t *testing.T, ops []byte) {
		var mu sync.Mutex
		liveStores := make(map[kv.Storage]string)
		closedStores := make(map[kv.Storage]bool)
		var doubleClosed atomic.Bool

		ksNames := []string{"ks_a", "ks_b", "ks_c", "ks_d"}
		var failToggle atomic.Uint32

		mgr := multiks.NewManager(
			multiks.Config{
				IdleTimeout:    time.Hour,
				DDLIdleTimeout: time.Hour,
				MaxActive:      2,
			},
			multiks.WithHydrateFunc(func(ctx context.Context, ks string) (kv.Storage, *domain.Domain, error) {
				if failToggle.Add(1)%7 == 0 {
					return nil, nil, fmt.Errorf("injected hydrate failure for %s", ks)
				}
				st, err := mockstore.NewMockStore(
					mockstore.WithStoreType(mockstore.MockTiKV),
					mockstore.WithCurrentKeyspaceMeta(&keyspacepb.KeyspaceMeta{
						Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: uint32(ks[len(ks)-1])},
						Name:     ks,
						State:    keyspacepb.KeyspaceState_ENABLED,
					}),
				)
				if err != nil {
					return nil, nil, err
				}
				mu.Lock()
				liveStores[st] = ks
				mu.Unlock()
				return st, domain.NewMockDomain(), nil
			}),
			multiks.WithCloseRuntimeFunc(func(st kv.Storage, _ *domain.Domain) {
				mu.Lock()
				if closedStores[st] {
					doubleClosed.Store(true)
				}
				closedStores[st] = true
				delete(liveStores, st)
				mu.Unlock()
				_ = st.Close()
			}),
		)

		var held []*multiks.Handle
		for i, b := range ops {
			if i >= 64 {
				break
			}
			ks := ksNames[int(b)%len(ksNames)]
			switch (b >> 2) % 6 {
			case 0, 1: // Acquire
				h, err := mgr.Acquire(context.Background(), ks)
				if err == nil {
					require.Equal(t, ks, h.Keyspace())
					held = append(held, h)
				}
			case 2: // Release one handle (and double-release idempotency check)
				if len(held) > 0 {
					idx := int(b) % len(held)
					h := held[idx]
					held = append(held[:idx], held[idx+1:]...)
					h.Release()
					h.Release()
				}
			case 3: // EvictIdleNow
				mgr.EvictIdleNow()
			case 4: // SnapshotStatus invariants
				snap := mgr.SnapshotStatus()
				require.LessOrEqual(t, snap.TotalHydrated, 2)
				require.Equal(t, snap.TotalHydrated, snap.ActiveKeyspaces+snap.WarmIdleKeyspaces)
			case 5: // AcquireHydratedForRPC MUST NEVER cross-route when a specific keyspace is requested!
				h, ok := mgr.AcquireHydratedForRPC(ks, 0)
				if ok {
					require.Equal(t, ks, h.Keyspace(), "AcquireHydratedForRPC(%q) returned wrong keyspace %q!", ks, h.Keyspace())
					h.Release()
				}
				wantID := uint32(ks[len(ks)-1])
				h2, ok2 := mgr.AcquireHydratedForRPC("", wantID)
				if ok2 {
					require.Equal(t, ks, h2.Keyspace(), "AcquireHydratedForRPC(id=%d) returned wrong keyspace %q!", wantID, h2.Keyspace())
					h2.Release()
				}
			}
		}

		for _, h := range held {
			h.Release()
		}
		mgr.Close()

		mu.Lock()
		require.False(t, doubleClosed.Load(), "double close of keyspace store")
		require.Empty(t, liveStores, "all hydrated stores must be closed after Manager.Close")
		mu.Unlock()
	})
}

func TestAuditAcquireHydratedForRPCNeverCrossRoutesTenants(t *testing.T) {
	enableMultiKSConfigForTest(t)

	ksIDs := map[string]uint32{"ks_101": 101, "ks_202": 202}
	mgr := multiks.NewManager(
		multiks.Config{IdleTimeout: time.Minute, MaxActive: 10},
		multiks.WithHydrateFunc(func(ctx context.Context, ks string) (kv.Storage, *domain.Domain, error) {
			st, err := mockstore.NewMockStore(
				mockstore.WithStoreType(mockstore.MockTiKV),
				mockstore.WithCurrentKeyspaceMeta(&keyspacepb.KeyspaceMeta{
					Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: ksIDs[ks]},
					Name:     ks,
					State:    keyspacepb.KeyspaceState_ENABLED,
				}),
			)
			if err != nil {
				return nil, nil, err
			}
			dom, err := session.BootstrapThinKeyspaceSession(ctx, st, session.ThinBootstrapOptions{RunDDL: true, LazyDDL: true})
			if err != nil {
				_ = st.Close()
				return nil, nil, err
			}
			return st, dom, nil
		}),
		multiks.WithCloseRuntimeFunc(func(st kv.Storage, dom *domain.Domain) {
			if dom != nil {
				dom.Close()
			}
			if st != nil {
				_ = st.Close()
			}
		}),
	)
	defer mgr.Close()

	h1, err := mgr.Acquire(context.Background(), "ks_101")
	require.NoError(t, err)
	defer h1.Release()

	// Requesting unhydrated ks_202 by name or ID MUST return (nil, false), NEVER ks_101!
	rpcByName, ok := mgr.AcquireHydratedForRPC("ks_202", 0)
	require.False(t, ok, "must not fall back to ks_101 when ks_202 is requested by name")
	require.Nil(t, rpcByName)

	rpcByID, ok := mgr.AcquireHydratedForRPC("", 202)
	require.False(t, ok, "must not fall back to ks_101 when keyspaceID=202 is requested")
	require.Nil(t, rpcByID)

	h2, err := mgr.Acquire(context.Background(), "ks_202")
	require.NoError(t, err)
	defer h2.Release()

	unscoped, ok := mgr.AcquireHydratedForRPC("", 0)
	require.False(t, ok)
	require.Nil(t, unscoped)

	mismatched, ok := mgr.AcquireHydratedForRPC("ks_202", 999)
	require.False(t, ok)
	require.Nil(t, mismatched)

	matched, ok := mgr.AcquireHydratedForRPC("ks_202", 202)
	require.True(t, ok)
	require.Equal(t, "ks_202", matched.Keyspace())
	matched.Release()
}

func TestAuditThinQueryClassifierCatchesHeavySelectVariants(t *testing.T) {
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.MultiKeyspace.Enabled = true
		conf.MultiKeyspace.PerKeyspaceMaxConcurrency = 1
	})

	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	dom, err := session.BootstrapThinKeyspaceSession(context.Background(), store, session.ThinBootstrapOptions{RunDDL: true, LazyDDL: true})
	require.NoError(t, err)
	defer dom.Close()

	sInit, err := session.CreateSessionWithDomain(store, dom)
	require.NoError(t, err)
	_, err = sInit.Execute(context.Background(), "CREATE DATABASE IF NOT EXISTS qtest")
	require.NoError(t, err)
	_, err = sInit.Execute(context.Background(), "CREATE TABLE qtest.t (id INT PRIMARY KEY, v INT)")
	require.NoError(t, err)
	_, err = sInit.Execute(context.Background(), "INSERT INTO qtest.t VALUES (1, 10), (2, 20), (3, 30)")
	require.NoError(t, err)
	sInit.Close()

	// Saturate the single heavy slot (max-concurrency=1).
	releaseHeavy, err := dom.AcquireThinQuerySlot(context.Background(), true)
	require.NoError(t, err)
	defer releaseHeavy()

	// All of the following heavy SQL shapes MUST be classified as heavy and block on ksHeavyQuerySem:
	// 1) Full-table aggregation without GROUP BY: SELECT SUM(v), COUNT(*) FROM qtest.t
	// 2) Scalar subquery in SELECT projection: SELECT (SELECT SUM(v) FROM qtest.t)
	// 3) UNION / SetOprStmt: SELECT id FROM qtest.t UNION ALL SELECT id FROM qtest.t
	heavySQLs := []string{
		"SELECT SUM(v), COUNT(*) FROM qtest.t",
		"SELECT (SELECT SUM(v) FROM qtest.t)",
		"SELECT id FROM qtest.t UNION ALL SELECT id FROM qtest.t",
	}
	p := parser.New()
	for _, sqlStr := range heavySQLs {
		_, err := p.ParseOneStmt(sqlStr, "", "")
		require.NoError(t, err)
		se, err := session.CreateSessionWithDomain(store, dom)
		require.NoError(t, err)
		ctxTimeout, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		_, execErr := se.Execute(ctxTimeout, sqlStr)
		cancel()
		se.Close()
		require.Error(t, execErr, "heavy SQL %q bypassed ksHeavyQuerySem when heavy slot was saturated!", sqlStr)
	}

	// Meanwhile a true fast point lookup MUST still succeed via reserved fast headroom!
	seFast, err := session.CreateSessionWithDomain(store, dom)
	require.NoError(t, err)
	defer seFast.Close()
	ctxFast, cancelFast := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelFast()
	rs, err := seFast.Execute(ctxFast, "SELECT v FROM qtest.t WHERE id = 1")
	require.NoError(t, err)
	rows, err := session.ResultSetToStringSlice(ctxFast, seFast, rs[0])
	require.NoError(t, err)
	require.Equal(t, [][]string{{"10"}}, rows)
}

func TestAuditThinBindingCacheEnforcesMaxCost(t *testing.T) {
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.MultiKeyspace.Enabled = true
	})

	// Create a thin binding cache via Domain or bindinfo with a small 4 KB budget.
	store, err := mockstore.NewMockStore()
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	dom, err := session.BootstrapThinKeyspaceSession(context.Background(), store, session.ThinBootstrapOptions{RunDDL: true, LazyDDL: true})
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
	require.LessOrEqual(t, bh.GetMemUsage(), int64(2048), "thinBindingCache must enforce maxCost memory cap")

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

	dom1, err := session.BootstrapThinKeyspaceSession(context.Background(), st1, session.ThinBootstrapOptions{RunDDL: true, LazyDDL: true})
	require.NoError(t, err)
	defer dom1.Close()

	dom2, err := session.BootstrapThinKeyspaceSession(context.Background(), st2, session.ThinBootstrapOptions{RunDDL: true, LazyDDL: true})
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
}
