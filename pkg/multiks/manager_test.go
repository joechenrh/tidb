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
	"crypto/ed25519"
	"crypto/x509"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pingcap/log"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/sessionctx/sessionstates"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestManagerSingleflightAndRefcount(t *testing.T) {
	var hydrateCount atomic.Int32
	var closeCount atomic.Int32

	mgr := NewManager(
		Config{IdleTimeout: 0, MaxActive: 10},
		WithHydrateFunc(func(_ context.Context, _ string) (kv.Storage, *domain.Domain, error) {
			hydrateCount.Add(1)
			time.Sleep(30 * time.Millisecond)
			return nil, nil, nil
		}),
		WithCloseRuntimeFunc(func(kv.Storage, *domain.Domain) {
			closeCount.Add(1)
		}),
	)
	defer mgr.Close()

	const workers = 16
	handles := make([]*Handle, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			handles[idx], errs[idx] = mgr.Acquire(context.Background(), "ks_alpha")
		}(i)
	}
	wg.Wait()
	for _, err := range errs {
		require.NoError(t, err)
	}

	require.Equal(t, int32(1), hydrateCount.Load(), "concurrent cold acquires must coalesce via singleflight")
	snap := mgr.SnapshotStatus()
	require.Equal(t, 1, snap.ActiveKeyspaces)
	require.Equal(t, int64(workers), snap.Runtimes[0].ActiveConns)

	for _, h := range handles {
		h.Release()
		h.Release() // idempotent
	}
	snap = mgr.SnapshotStatus()
	require.Equal(t, 0, snap.ActiveKeyspaces)
	require.Equal(t, 1, snap.WarmIdleKeyspaces)
	require.Equal(t, int64(0), snap.Runtimes[0].ActiveConns)
	require.Equal(t, int32(0), closeCount.Load())
}

func TestManagerIdleTTLEvictionAndRehydration(t *testing.T) {
	var hydrateCount atomic.Int32
	var closeCount atomic.Int32

	mgr := NewManager(
		Config{
			IdleTimeout:   80 * time.Millisecond,
			SweepInterval: 20 * time.Millisecond,
			MaxActive:     10,
		},
		WithHydrateFunc(func(_ context.Context, _ string) (kv.Storage, *domain.Domain, error) {
			hydrateCount.Add(1)
			return nil, nil, nil
		}),
		WithCloseRuntimeFunc(func(kv.Storage, *domain.Domain) {
			closeCount.Add(1)
		}),
	)
	defer mgr.Close()

	h1, err := mgr.Acquire(context.Background(), "ks_ttl")
	require.NoError(t, err)
	require.Equal(t, int32(1), hydrateCount.Load())

	// Active connection must prevent eviction beyond IdleTimeout.
	time.Sleep(130 * time.Millisecond)
	require.Equal(t, int32(0), closeCount.Load())

	// Releasing allows the sweeper to evict the runtime.
	h1.Release()
	require.Eventually(t, func() bool {
		return closeCount.Load() == 1
	}, 2*time.Second, 15*time.Millisecond)

	snap := mgr.SnapshotStatus()
	require.Equal(t, 0, snap.TotalHydrated)
	require.Equal(t, int64(1), snap.TotalEvictions)

	// Acquiring again cleanly re-hydrates.
	h2, err := mgr.Acquire(context.Background(), "ks_ttl")
	require.NoError(t, err)
	require.Equal(t, int32(2), hydrateCount.Load())
	h2.Release()
}

func TestManagerAcquireRejectsInvalidKeyspaceNames(t *testing.T) {
	var hydrateCount atomic.Int32
	mgr := NewManager(
		Config{MaxActive: 4},
		WithHydrateFunc(func(_ context.Context, _ string) (kv.Storage, *domain.Domain, error) {
			hydrateCount.Add(1)
			return nil, nil, nil
		}),
	)
	defer mgr.Close()

	_, err := mgr.Acquire(context.Background(), "")
	require.ErrorIs(t, err, errEmptyKeyspace)

	for _, sysName := range []string{"SYSTEM", "system", "System"} {
		_, err = mgr.Acquire(context.Background(), sysName)
		require.ErrorIs(t, err, errInvalidKeyspace)
		require.ErrorContains(t, err, "SYSTEM keyspace cannot be acquired in multi-keyspace pool mode")
	}

	for _, badName := range []string{"ks#frag", "ks&x=1", "ks?a=b", "ks/path", "ks space", "123456789012345678901"} {
		_, err = mgr.Acquire(context.Background(), badName)
		require.ErrorIs(t, err, errInvalidKeyspace, "expected rejection for %q", badName)
	}

	require.Zero(t, hydrateCount.Load())
}

func TestManagerEvictKeyspace(t *testing.T) {
	mgr := NewManager(Config{MaxActive: 3},
		WithHydrateFunc(func(context.Context, string) (kv.Storage, *domain.Domain, error) {
			return nil, nil, nil
		}),
		WithCloseRuntimeFunc(func(kv.Storage, *domain.Domain) {}),
	)
	defer mgr.Close()

	for _, ks := range []string{"ks_a", "ks_b", "ks_c"} {
		h, err := mgr.Acquire(t.Context(), ks)
		require.NoError(t, err)
		require.False(t, mgr.EvictKeyspace(ks))
		h.Release()
	}
	require.True(t, mgr.EvictKeyspace("ks_b"))
	require.False(t, mgr.EvictKeyspace("ks_b"))
	require.Equal(t, 2, mgr.SnapshotStatus().WarmIdleKeyspaces)

	for _, want := range []int{1, 0} {
		rec := httptest.NewRecorder()
		mgr.EvictHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/multi-keyspace/evict?keyspace=ks_c", nil))
		require.Equal(t, http.StatusOK, rec.Code)
		var result struct {
			Evicted int            `json:"evicted"`
			Status  StatusSnapshot `json:"status"`
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &result))
		require.Equal(t, want, result.Evicted)
		require.Empty(t, result.Status.Runtimes)
		require.Equal(t, 1, result.Status.TotalHydrated)
		require.Equal(t, int64(2), result.Status.TotalEvictions)
	}
}

func TestManagerLRUCapacityEviction(t *testing.T) {
	mgr := NewManager(
		Config{IdleTimeout: 0, MaxActive: 2},
		WithHydrateFunc(func(_ context.Context, _ string) (kv.Storage, *domain.Domain, error) {
			return nil, nil, nil
		}),
		WithCloseRuntimeFunc(func(kv.Storage, *domain.Domain) {}),
	)
	defer mgr.Close()

	h1, err := mgr.Acquire(context.Background(), "ks_1")
	require.NoError(t, err)
	h2, err := mgr.Acquire(context.Background(), "ks_2")
	require.NoError(t, err)

	// Both active: 3rd keyspace must fail cleanly with capacity error.
	_, err = mgr.Acquire(context.Background(), "ks_3")
	require.ErrorIs(t, err, errMaxActiveKeyspacesReached)

	// Release ks_1 first, then ks_2 so ks_1 is LRU idle.
	h1.Release()
	time.Sleep(5 * time.Millisecond)
	h2.Release()

	// Acquiring ks_3 must evict ks_1 (LRU) and keep ks_2.
	h3, err := mgr.Acquire(context.Background(), "ks_3")
	require.NoError(t, err)
	defer h3.Release()

	snap := mgr.SnapshotStatus()
	require.Equal(t, 2, snap.TotalHydrated)
	require.Equal(t, int64(1), snap.TotalEvictions)
	names := []string{snap.Runtimes[0].Keyspace, snap.Runtimes[1].Keyspace}
	require.Equal(t, []string{"ks_2", "ks_3"}, names)

	// Verify HTTP status & evict handlers.
	rec := httptest.NewRecorder()
	mgr.StatusHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/multi-keyspace/status", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	var httpSnap StatusSnapshot
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &httpSnap))
	require.Equal(t, 2, httpSnap.TotalHydrated)

	rec2 := httptest.NewRecorder()
	mgr.EvictHandler().ServeHTTP(rec2, httptest.NewRequest(http.MethodPost, "/multi-keyspace/evict", nil))
	require.Equal(t, http.StatusOK, rec2.Code)
	require.Equal(t, 1, mgr.SnapshotStatus().TotalHydrated, "only ks_3 (active) should remain after evicting idle")
}

func TestManagerMultiKSDomainEndToEndIsolation(t *testing.T) {
	// Keep persistent backing mockstores per logical keyspace so eviction and
	// re-hydration verify true state persistence across runtime lifecycles.
	stores := make(map[string]kv.Storage)
	var mu sync.Mutex
	for _, ks := range []string{"ks_a", "ks_b"} {
		st, err := mockstore.NewMockStore(mockstore.WithStoreType(mockstore.EmbedUnistore))
		require.NoError(t, err)
		stores[ks] = st
		t.Cleanup(func() { _ = st.Close() })
	}

	mgr := NewManager(
		Config{IdleTimeout: 0, MaxActive: 10, RunDDL: true},
		WithHydrateFunc(func(ctx context.Context, ks string) (kv.Storage, *domain.Domain, error) {
			mu.Lock()
			st := stores[ks]
			mu.Unlock()
			dom, err := session.BootstrapSessionMultiKS(ctx, st, session.MultiKSBootstrapOptions{RunDDL: true, LazyDDL: true, QueryGuard: newTenantGuard(ks, nil)})
			if err != nil {
				return nil, nil, err
			}
			return st, dom, nil
		}),
		WithCloseRuntimeFunc(func(_ kv.Storage, dom *domain.Domain) {
			if dom != nil {
				dom.Close()
			}
		}),
	)
	defer mgr.Close()

	execSQL := func(h *Handle, sql string) [][]string {
		se, err := session.CreateSessionWithDomain(h.Store(), h.Domain())
		require.NoError(t, err)
		require.Same(t, h.Domain(), domain.GetDomain(se))
		defer se.Close()
		rss, err := se.Execute(context.Background(), sql)
		require.NoError(t, err)
		var out [][]string
		for _, rs := range rss {
			chk := rs.NewChunk(nil)
			for {
				require.NoError(t, rs.Next(context.Background(), chk))
				if chk.NumRows() == 0 {
					break
				}
				for i := range chk.NumRows() {
					row := chk.GetRow(i)
					vals := make([]string, chk.NumCols())
					for c := range chk.NumCols() {
						d := row.GetDatum(c, &rs.Fields()[c].Column.FieldType)
						vals[c] = d.GetString()
					}
					out = append(out, vals)
				}
			}
			require.NoError(t, rs.Close())
		}
		return out
	}

	// Hydrate two independent keyspaces simultaneously in the same process.
	ha, err := mgr.Acquire(context.Background(), "ks_a")
	require.NoError(t, err)
	hb, err := mgr.Acquire(context.Background(), "ks_b")
	require.NoError(t, err)

	// Both create identically named databases and tables with different secrets.
	execSQL(ha, "CREATE DATABASE app")
	execSQL(ha, "CREATE TABLE app.memories (id INT PRIMARY KEY, secret VARCHAR(64))")
	execSQL(ha, "INSERT INTO app.memories VALUES (1, 'alpha-only')")

	execSQL(hb, "CREATE DATABASE app")
	execSQL(hb, "CREATE TABLE app.memories (id INT PRIMARY KEY, secret VARCHAR(64))")
	execSQL(hb, "INSERT INTO app.memories VALUES (1, 'beta-only')")

	require.Equal(t, [][]string{{"alpha-only"}}, execSQL(ha, "SELECT secret FROM app.memories"))
	require.Equal(t, [][]string{{"beta-only"}}, execSQL(hb, "SELECT secret FROM app.memories"))

	dom := ha.Domain()
	total, heavy := ha.entry.guard.queryTotals()
	release, err := ha.entry.guard.acquire(t.Context(), true)
	require.NoError(t, err)
	if release != nil {
		release()
	}
	st := mgr.SnapshotStatus().Runtimes[0]
	require.Equal(t, "ks_a", st.Keyspace)
	require.Equal(t, total+1, st.TotalQueries)
	require.Equal(t, heavy+1, st.HeavyQueries)
	bytes, cached, tables := dom.InfoCache().Data.CacheStats()
	require.Positive(t, bytes)
	require.Positive(t, tables)
	require.Equal(t, bytes, st.ISV2Bytes)
	require.Equal(t, cached, st.ISV2CachedTables)
	require.Equal(t, tables, st.ISV2Tables)
	require.Equal(t, 1, st.ISV2UserTables)
	for range 3 {
		execSQL(ha, "CREATE TABLE app.scratch (id INT)")
		require.Equal(t, 2, mgr.SnapshotStatus().Runtimes[0].ISV2UserTables)
		execSQL(ha, "DROP TABLE app.scratch")
		require.Equal(t, 1, mgr.SnapshotStatus().Runtimes[0].ISV2UserTables)
	}

	// Evict both runtimes and verify clean re-hydration with data intact.
	ha.Release()
	hb.Release()
	require.Equal(t, 2, mgr.EvictIdleNow())
	require.Equal(t, 0, mgr.SnapshotStatus().TotalHydrated)

	ha2, err := mgr.Acquire(context.Background(), "ks_a")
	require.NoError(t, err)
	defer ha2.Release()
	require.Equal(t, [][]string{{"alpha-only"}}, execSQL(ha2, "SELECT secret FROM app.memories"))
}

func TestMultiKSDomainLazyDDLActivationAndSlimSessionDefaults(t *testing.T) {
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.MultiKeyspace.Enabled = true
		conf.MultiKeyspace.LazyDDL = true
	})

	st, err := mockstore.NewMockStore(mockstore.WithStoreType(mockstore.EmbedUnistore))
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })

	core, logs := observer.New(zap.InfoLevel)
	defer log.ReplaceGlobals(zap.New(core), &log.ZapProperties{Level: zap.NewAtomicLevelAt(zap.InfoLevel)})()
	dom, err := session.BootstrapSessionMultiKS(context.Background(), st, session.MultiKSBootstrapOptions{RunDDL: true, LazyDDL: true})
	require.NoError(t, err)
	defer dom.Close()

	for _, loop := range []string{"loadSchemaInLoop", "mdlCheckLoop", "infoSyncerKeeper"} {
		events := logs.FilterField(zap.String("process", loop)).All()
		require.NotEmpty(t, events, loop)
		require.Equal(t, "background process started", events[len(events)-1].Message, loop)
	}
	// Before any DDL runs, DDL workers must stay dormant.
	require.Equal(t, "dormant", dom.MultiKSDDLState(), "lazy DDL must stay dormant before first DDL statement")

	se, err := session.CreateSessionWithDomain(st, dom)
	require.NoError(t, err)
	defer se.Close()

	// Simple reads and slim session defaults must work without waking DDL.
	rss, err := se.Execute(context.Background(), "SELECT 1")
	require.NoError(t, err)
	for _, rs := range rss {
		require.NoError(t, rs.Close())
	}
	require.Equal(t, "dormant", dom.MultiKSDDLState(), "SELECT must not trigger lazy DDL activation")
	require.Equal(t, vardef.DefInitChunkSize, se.GetSessionVars().BatchSize.InitChunkSize)
	require.Equal(t, vardef.DefMaxChunkSize, se.GetSessionVars().BatchSize.MaxChunkSize)
	require.Equal(t, 4, se.GetSessionVars().Concurrency.DistSQLScanConcurrency())
	require.Equal(t, 2, se.GetSessionVars().Concurrency.ExecutorConcurrency)
	require.Equal(t, int64(64<<20), se.GetSessionVars().MemQuota.MemQuotaQuery)
	require.True(t, se.GetSessionVars().EnablePreparedPlanCache)
	require.False(t, se.GetSessionVars().EnableNonPreparedPlanCache)

	// First DDL statement must transparently activate DDL and succeed.
	_, err = se.Execute(context.Background(), "CREATE TABLE test.lazy_ddl_t (id INT PRIMARY KEY, v VARCHAR(32))")
	require.NoError(t, err)
	require.Equal(t, "active", dom.MultiKSDDLState(), "first DDL must activate MultiKS DDL runtime")

	_, err = se.Execute(context.Background(), "INSERT INTO test.lazy_ddl_t VALUES (1, 'ok')")
	require.NoError(t, err)
	rss, err = se.Execute(context.Background(), "SELECT v FROM test.lazy_ddl_t WHERE id = 1")
	require.NoError(t, err)
	require.Len(t, rss, 1)
	chk := rss[0].NewChunk(nil)
	require.NoError(t, rss[0].Next(context.Background(), chk))
	require.Equal(t, 1, chk.NumRows())
	require.Equal(t, "ok", chk.GetRow(0).GetString(0))
	require.NoError(t, rss[0].Close())
}

func TestMultiKSDomainLazyStats(t *testing.T) {
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.MultiKeyspace.Enabled = true
		conf.MultiKeyspace.LazyDDL = true
		conf.MultiKeyspace.LazyStats = true
		conf.MultiKeyspace.PerQueryMemQuotaMB = 64
		conf.MultiKeyspace.PerKeyspaceMemQuotaMB = 1
		conf.MultiKeyspace.PerKeyspaceMaxConcurrency = 2
		conf.MultiKeyspace.SharedPlanCacheMB = 16
	})

	st, err := mockstore.NewMockStore(mockstore.WithStoreType(mockstore.EmbedUnistore))
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })

	dom, err := session.BootstrapSessionMultiKS(context.Background(), st, session.MultiKSBootstrapOptions{RunDDL: true, LazyDDL: true, QueryGuard: newTenantGuard("test", nil)})
	require.NoError(t, err)

	// Create table, seed skewed rows, run ANALYZE TABLE, then evict & re-hydrate to test Lazy Stats on cold start.
	se, err := session.CreateSessionWithDomain(st, dom)
	require.NoError(t, err)
	_, err = se.Execute(context.Background(), "CREATE TABLE test.orders (id INT PRIMARY KEY, cust_id INT, status VARCHAR(16), amount INT, KEY idx_cust(cust_id), KEY idx_status(status))")
	require.NoError(t, err)
	_, err = se.Execute(context.Background(), "INSERT INTO test.orders VALUES (1,10,'vip',100),(2,10,'vip',200),(3,20,'done',300),(4,30,'done',400),(5,30,'done',500),(6,30,'done',600),(7,30,'done',700),(8,30,'done',800)")
	require.NoError(t, err)
	_, err = se.Execute(context.Background(), "ANALYZE TABLE test.orders")
	require.NoError(t, err)
	se.Close()
	dom.Close()

	// Re-hydrate cold MultiKS domain: stats cache starts completely empty (0 TiKV reads on cold wake).
	dom2, err := session.BootstrapSessionMultiKS(context.Background(), st, session.MultiKSBootstrapOptions{RunDDL: true, LazyDDL: true, QueryGuard: newTenantGuard("test", nil)})
	require.NoError(t, err)
	defer dom2.Close()

	tbl, err := dom2.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("orders"))
	require.NoError(t, err)
	tblInfo := tbl.Meta()
	require.True(t, dom2.StatsHandle().GetPhysicalTableStats(tblInfo.ID, tblInfo).Pseudo,
		"stats must stay unloaded at cold-wake before CBO runs")

	// Running EXPLAIN on a selective indexed predicate triggers lazy on-demand single-table stats load
	// and produces real cardinality (estRows=2.00) instead of pseudo stats (10.00).
	se2, err := session.CreateSessionWithDomain(st, dom2)
	require.NoError(t, err)
	defer se2.Close()
	rss, err := se2.Execute(context.Background(), "EXPLAIN SELECT id, amount FROM test.orders WHERE status = 'vip'")
	require.NoError(t, err)
	require.Equal(t, int64(vardef.DefTiDBStatsLoadSyncWait), se2.GetSessionVars().StatsLoadSyncWait.Load())
	require.Empty(t, se2.GetSessionVars().StmtCtx.StatsLoad.NeededItems, "MultiKS sessions must load inline without queueing onto absent sync-load workers")
	var explainEstRows string
	for _, rs := range rss {
		chk := rs.NewChunk(nil)
		for {
			require.NoError(t, rs.Next(context.Background(), chk))
			if chk.NumRows() == 0 {
				break
			}
			for i := range chk.NumRows() {
				row := chk.GetRow(i)
				if strings.Contains(row.GetString(3), "idx_status") || strings.Contains(row.GetString(0), "Selection") {
					explainEstRows = row.GetString(1)
				}
			}
		}
		require.NoError(t, rs.Close())
	}

	loadedStats := dom2.StatsHandle().GetPhysicalTableStats(tblInfo.ID, tblInfo)
	require.False(t, loadedStats.Pseudo, "lazy stats loader must populate real stats on first CBO compile")
	require.Equal(t, int64(8), loadedStats.RealtimeCount)
	require.Equal(t, "2.00", explainEstRows, "cold-wake EXPLAIN must use real TopN/histogram selectivity instead of pseudo 10.00")
}

func TestManagerHydrationAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := make(chan string, 3)
		release := make(chan struct{})
		m := NewManager(Config{}, WithHydrateFunc(func(ctx context.Context, ks string) (kv.Storage, *domain.Domain, error) {
			started <- ks
			select {
			case <-release:
				return nil, nil, nil
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			}
		}), WithCloseRuntimeFunc(func(kv.Storage, *domain.Domain) {}))
		defer m.Close()
		m.hydrateSem = make(chan struct{}, 1)
		acquire := func(ctx context.Context, ks string) <-chan error {
			result := make(chan error, 1)
			go func() {
				h, err := m.Acquire(ctx, ks)
				if err == nil {
					h.Release()
				}
				result <- err
			}()
			synctest.Wait()
			return result
		}

		first := acquire(t.Context(), "first")
		require.Equal(t, "first", <-started)
		ctx, cancel := context.WithCancel(t.Context())
		caller := acquire(ctx, "second")
		peer := acquire(t.Context(), "second")
		cancel()
		require.ErrorIs(t, <-caller, context.Canceled)
		require.Empty(t, started)
		release <- struct{}{}
		require.NoError(t, <-first)
		require.Equal(t, "second", <-started)

		release <- struct{}{}
		require.NoError(t, <-peer)

		running := acquire(t.Context(), "third")
		require.Equal(t, "third", <-started)
		queued := acquire(t.Context(), "fourth")
		m.Close()
		require.ErrorIs(t, <-running, context.Canceled)
		require.ErrorIs(t, <-queued, errManagerClosed)
		require.Empty(t, started)
		require.Empty(t, m.hydrating)
	})
}

func TestPodRuntimeSigningCert(t *testing.T) {
	dir := t.TempDir()
	cert, key := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	require.NoError(t, util.CreateCertificates(cert, key, 2048, x509.RSA, x509.UnknownSignatureAlgorithm))
	t.Cleanup(config.RestoreFunc())
	config.UpdateGlobal(func(c *config.Config) {
		c.Security.SessionTokenSigningCert = cert
		c.Security.SessionTokenSigningKey = key
	})
	synctest.Test(t, func(t *testing.T) {
		pod, podErr := NewPodRuntime(Config{})
		require.NoError(t, podErr)
		defer pod.Close()
		id := uint32(1)
		first, err := sessionstates.CreateSessionTokenForKeyspace("root", "%", &id)
		require.NoError(t, err)
		require.Len(t, first.Signature, 2048/8)

		require.NoError(t, util.CreateCertificates(cert, key, 0, x509.Ed25519, x509.UnknownSignatureAlgorithm))
		time.Sleep(sessionstates.GetLoadCertInterval())
		synctest.Wait()
		rotated, err := sessionstates.CreateSessionTokenForKeyspace("root", "%", &id)
		require.NoError(t, err)
		require.Len(t, rotated.Signature, ed25519.SignatureSize)
	})
}

func TestManagerConnectionCap(t *testing.T) {
	m := NewManager(Config{PerKeyspaceMaxConnections: 1}, WithHydrateFunc(func(context.Context, string) (kv.Storage, *domain.Domain, error) { return nil, nil, nil }))
	defer m.Close()
	ctx := t.Context()
	var wg sync.WaitGroup
	handles := make([]*Handle, 8)
	errs := make([]error, len(handles))
	for i := range handles {
		wg.Go(func() { handles[i], errs[i] = m.Acquire(ctx, "a") })
	}
	wg.Wait()
	var winner *Handle
	for i, h := range handles {
		if h == nil {
			require.ErrorContains(t, errs[i], "per-keyspace-max-connections=1")
			continue
		}
		require.Nil(t, winner)
		winner = h
	}
	require.NotNil(t, winner)
	_, err := m.Reserve(ctx, CloudTenantContext{KeyspaceName: "a"}, false, true)
	require.NoError(t, err)
	other, err := m.Acquire(ctx, "b")
	require.NoError(t, err)
	other.Release()
	winner.Release()
	h, err := m.Acquire(ctx, "a")
	require.NoError(t, err)
	h.Release()
}

func TestFreezeMetadata(t *testing.T) {
	ctx := t.Context()
	st, err := mockstore.NewMockStore(mockstore.WithStoreType(mockstore.EmbedUnistore))
	require.NoError(t, err)
	mgr := NewManager(Config{RunDDL: true}, WithHydrateFunc(func(ctx context.Context, _ string) (kv.Storage, *domain.Domain, error) {
		dom, err := session.BootstrapSessionMultiKS(ctx, st, session.MultiKSBootstrapOptions{RunDDL: true, LazyDDL: true})
		return st, dom, err
	}))
	defer mgr.Close()
	const ks = "ks_freeze"
	h, err := mgr.Acquire(ctx, ks)
	require.NoError(t, err)
	dom := h.Domain()
	se, err := session.CreateSessionWithDomain(st, dom)
	require.NoError(t, err)
	defer se.Close()
	exec := func(sql string) {
		rss, err := se.Execute(ctx, sql)
		require.NoError(t, err)
		for _, rs := range rss {
			chk := rs.NewChunk(nil)
			require.NoError(t, rs.Next(ctx, chk))
			require.Equal(t, 1, chk.NumRows())
			require.Equal(t, int64(42), chk.GetRow(0).GetInt64(0))
			require.NoError(t, rs.Close())
		}
	}
	exec("create table test.cold(id bigint primary key auto_increment, v bigint)")
	exec("insert into test.cold(v) values (42)")
	exec("create table test.other(id int)")
	exec("select v from test.cold where id=1")
	cold, err := dom.InfoSchema().TableByName(ctx, ast.NewCIStr("test"), ast.NewCIStr("cold"))
	require.NoError(t, err)
	id, dbID := cold.Meta().ID, cold.Meta().DBID
	require.Positive(t, dbID)
	cached := func(id int64) bool {
		return dom.InfoSchema().(interface{ TableIsCached(int64) bool }).TableIsCached(id)
	}
	require.True(t, cached(id))
	require.False(t, mgr.FreezeKeyspace(ks))
	h.Release()
	require.Zero(t, mgr.freezeIdle(time.Hour))
	require.Equal(t, 1, mgr.FreezeIdleNow())
	require.False(t, mgr.FreezeKeyspace(ks))
	snap := mgr.SnapshotStatus()
	require.Equal(t, 1, snap.FrozenKeyspaces)
	require.Zero(t, snap.WarmIdleKeyspaces)
	rt := snap.Runtimes[0]
	require.Equal(t, "frozen", rt.RuntimeState)
	require.Equal(t, rt.RuntimeState, rt.State)
	require.Zero(t, rt.ISV2CachedTables)
	require.Positive(t, rt.FrozenBytes)
	require.Positive(t, rt.FrozenTables)
	h, err = mgr.Acquire(ctx, ks)
	require.NoError(t, err)
	rt = mgr.SnapshotStatus().Runtimes[0]
	require.NotEqual(t, "frozen", rt.State)
	require.Equal(t, int64(1), rt.ThawCount)
	require.Zero(t, rt.FrozenBytes)
	require.Positive(t, rt.ISV2CachedTables)
	require.True(t, cached(id))
	restored, ok := dom.InfoSchema().TableByID(ctx, id)
	require.True(t, ok)
	require.NotSame(t, cold, restored)
	require.Equal(t, dbID, restored.Meta().DBID)
	exec("select v from test.cold where id=1")
	exec("insert into test.cold(v) values (42)")
	h.Release()

	for _, method := range []string{http.MethodGet, http.MethodPost} {
		rec := httptest.NewRecorder()
		mgr.FreezeHandler().ServeHTTP(rec, httptest.NewRequest(method, "/multi-keyspace/freeze?keyspace="+ks, nil))
		if method == http.MethodGet {
			require.Equal(t, http.StatusMethodNotAllowed, rec.Code)
			continue
		}
		require.Equal(t, http.StatusOK, rec.Code)
		var result struct {
			Frozen int `json:"frozen"`
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &result))
		require.Equal(t, 1, result.Frozen)
	}

	// Run DDL outside the manager to simulate a schema change while frozen.
	ver := dom.InfoSchema().SchemaMetaVersion()
	exec("alter table test.cold add column added bigint default 42")
	require.Greater(t, dom.InfoSchema().SchemaMetaVersion(), ver)
	require.True(t, dom.IsMultiKSMetadataFrozen())
	before := mgr.SnapshotStatus().Runtimes[0].ISV2CachedTables
	h, ok = mgr.AcquireHydratedForRPC(ks, 0)
	require.True(t, ok)
	require.False(t, dom.IsMultiKSMetadataFrozen())
	rt = mgr.SnapshotStatus().Runtimes[0]
	require.Equal(t, int64(2), rt.ThawCount)
	require.Equal(t, before, rt.ISV2CachedTables)
	require.Zero(t, rt.FrozenBytes)
	exec("select added from test.cold where id=1")
	h.Release()

	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() {
			for range 30 {
				h, err := mgr.Acquire(ctx, ks)
				if err != nil {
					t.Error(err)
					return
				}
				if dom.IsMultiKSMetadataFrozen() || mgr.FreezeKeyspace(ks) {
					t.Error("froze an active tenant")
				}
				h.Release()
			}
		})
	}
	for range 30 {
		mgr.FreezeIdleNow()
		mgr.SnapshotStatus()
	}
	wg.Wait()
}
