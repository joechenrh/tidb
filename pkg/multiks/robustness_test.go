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
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/multiks"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/stretchr/testify/require"
)

func TestMultiKSManagerCoalescedHydrationCancelIsolation(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var hydrations atomic.Int32
	var closedCount atomic.Int32

	mgr := multiks.NewManager(
		multiks.Config{IdleTimeout: time.Minute, MaxActive: 10},
		multiks.WithHydrateFunc(func(ctx context.Context, ks string) (kv.Storage, *domain.Domain, error) {
			hydrations.Add(1)
			close(started)
			select {
			case <-release:
				return nil, nil, nil
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			}
		}),
		multiks.WithCloseRuntimeFunc(func(kv.Storage, *domain.Domain) {
			closedCount.Add(1)
		}),
	)
	defer mgr.Close()

	// Caller 1 initiates hydration with a cancelable context.
	ctx1, cancel1 := context.WithCancel(context.Background())
	err1Ch := make(chan error, 1)
	go func() {
		_, err := mgr.Acquire(ctx1, "ks_coalesce")
		err1Ch <- err
	}()
	<-started

	// Caller 2 joins the same cold keyspace hydration.
	h2Ch := make(chan *multiks.Handle, 1)
	err2Ch := make(chan error, 1)
	go func() {
		h, err := mgr.Acquire(context.Background(), "ks_coalesce")
		if err != nil {
			err2Ch <- err
			return
		}
		h2Ch <- h
	}()
	time.Sleep(20 * time.Millisecond)

	// Canceling Caller 1 must NOT abort Caller 2's coalesced hydration.
	cancel1()
	require.ErrorIs(t, <-err1Ch, context.Canceled)

	close(release)
	select {
	case err := <-err2Ch:
		require.NoError(t, err)
	case h2 := <-h2Ch:
		require.NotNil(t, h2)
		h2.Release()
	case <-time.After(3 * time.Second):
		t.Fatal("caller 2 timed out waiting for coalesced hydration")
	}
	require.Equal(t, int32(1), hydrations.Load())
}

func TestMultiKSManagerConcurrencyChaos(t *testing.T) {
	var opened, closed atomic.Int64
	mgr := multiks.NewManager(
		multiks.Config{
			IdleTimeout:   15 * time.Millisecond,
			SweepInterval: 5 * time.Millisecond,
			MaxActive:     5,
		},
		multiks.WithHydrateFunc(func(ctx context.Context, ks string) (kv.Storage, *domain.Domain, error) {
			time.Sleep(time.Duration(rand.Intn(4)) * time.Millisecond)
			opened.Add(1)
			return nil, nil, nil
		}),
		multiks.WithCloseRuntimeFunc(func(kv.Storage, *domain.Domain) {
			closed.Add(1)
		}),
	)

	const (
		numKeyspaces = 12
		numWorkers   = 20
	)
	stopAt := time.Now().Add(400 * time.Millisecond)
	var wg sync.WaitGroup
	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(id + 1)))
			for time.Now().Before(stopAt) {
				ks := fmt.Sprintf("chaos_ks_%02d", rng.Intn(numKeyspaces))
				ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
				h, err := mgr.Acquire(ctx, ks)
				cancel()
				if err == nil {
					time.Sleep(time.Duration(rng.Intn(3)) * time.Millisecond)
					h.Release()
				}
				switch rng.Intn(5) {
				case 0:
					_ = mgr.SnapshotStatus()
				case 1:
					_ = mgr.EvictIdleNow()
				case 2:
					if rh, ok := mgr.AcquireHydratedForRPC(ks, 0); ok {
						rh.Release()
					}
				}
			}
		}(w)
	}
	wg.Wait()
	mgr.Close()

	require.Greater(t, opened.Load(), int64(0))
	require.Equal(t, opened.Load(), closed.Load(), "every opened runtime must be closed cleanly without leaks")
}

func TestMultiKSManagerEvictRehydrateSerialization(t *testing.T) {
	var inClose atomic.Bool
	var overlap atomic.Int32
	closeEntered := make(chan struct{})
	releaseClose := make(chan struct{})

	mgr := multiks.NewManager(
		multiks.Config{IdleTimeout: time.Minute, MaxActive: 4},
		multiks.WithHydrateFunc(func(ctx context.Context, ks string) (kv.Storage, *domain.Domain, error) {
			if inClose.Load() {
				overlap.Add(1)
			}
			return nil, nil, nil
		}),
		multiks.WithCloseRuntimeFunc(func(kv.Storage, *domain.Domain) {
			inClose.Store(true)
			select {
			case <-closeEntered:
			default:
				close(closeEntered)
			}
			<-releaseClose
			inClose.Store(false)
		}),
	)
	defer mgr.Close()

	h, err := mgr.Acquire(context.Background(), "ks_serial")
	require.NoError(t, err)
	h.Release()

	// Start eviction in background and wait until teardown is mid-flight.
	evictDone := make(chan int, 1)
	go func() {
		evictDone <- mgr.EvictIdleNow()
	}()
	<-closeEntered

	// Re-acquire the SAME keyspace while teardown is mid-flight: must block
	// until close finishes rather than racing teardown against re-hydration.
	reacqDone := make(chan error, 1)
	go func() {
		h2, e := mgr.Acquire(context.Background(), "ks_serial")
		if e == nil {
			h2.Release()
		}
		reacqDone <- e
	}()

	time.Sleep(30 * time.Millisecond)
	select {
	case err := <-reacqDone:
		t.Fatalf("re-acquire completed before eviction finished: %v", err)
	default:
	}

	close(releaseClose)
	require.Equal(t, 1, <-evictDone)
	require.NoError(t, <-reacqDone)
	require.Equal(t, int32(0), overlap.Load(), "re-hydration must never overlap with eviction teardown for the same keyspace")
}

func TestThinDDLIdleSleepAndWake(t *testing.T) {
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.MultiKeyspace.Enabled = true
		conf.MultiKeyspace.LazyDDL = true
		conf.MultiKeyspace.DDLIdleTimeout = "10s"
	})

	st, err := mockstore.NewMockStore(mockstore.WithStoreType(mockstore.EmbedUnistore))
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })

	dom, err := session.BootstrapThinKeyspaceSessionWithLazyDDL(context.Background(), st, true, true)
	require.NoError(t, err)
	defer dom.Close()

	require.Equal(t, "dormant", dom.ThinDDLState())

	se, err := session.CreateSession(st)
	require.NoError(t, err)
	defer se.Close()

	// First DDL wakes DDL runtime -> active.
	_, err = se.Execute(context.Background(), "CREATE TABLE test.sleep_ddl_t (id INT PRIMARY KEY, v INT)")
	require.NoError(t, err)
	require.Equal(t, "active", dom.ThinDDLState())

	// Put idle DDL runtime to sleep.
	time.Sleep(5 * time.Millisecond)
	require.True(t, dom.SleepThinDDLIfIdle(time.Millisecond))
	require.Equal(t, "sleeping", dom.ThinDDLState())

	// DML while DDL is sleeping works and keeps DDL sleeping.
	_, err = se.Execute(context.Background(), "INSERT INTO test.sleep_ddl_t VALUES (1, 42)")
	require.NoError(t, err)
	rss, err := se.Execute(context.Background(), "SELECT v FROM test.sleep_ddl_t WHERE id = 1")
	require.NoError(t, err)
	for _, rs := range rss {
		require.NoError(t, rs.Close())
	}
	require.Equal(t, "sleeping", dom.ThinDDLState())

	// Subsequent DDL transparently wakes DDL runtime and succeeds.
	_, err = se.Execute(context.Background(), "ALTER TABLE test.sleep_ddl_t ADD COLUMN extra VARCHAR(16) DEFAULT 'hi'")
	require.NoError(t, err)
	require.Equal(t, "active", dom.ThinDDLState())

	rss, err = se.Execute(context.Background(), "SELECT extra FROM test.sleep_ddl_t WHERE id = 1")
	require.NoError(t, err)
	require.Len(t, rss, 1)
	chk := rss[0].NewChunk(nil)
	require.NoError(t, rss[0].Next(context.Background(), chk))
	require.Equal(t, 1, chk.NumRows())
	require.Equal(t, "hi", chk.GetRow(0).GetString(0))
	require.NoError(t, rss[0].Close())
}

func TestIntraTenantFastVsHeavyQueryIsolation(t *testing.T) {
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.MultiKeyspace.Enabled = true
		conf.MultiKeyspace.LazyDDL = true
		conf.MultiKeyspace.PerKeyspaceMaxConcurrency = 2
	})

	st, err := mockstore.NewMockStore(mockstore.WithStoreType(mockstore.EmbedUnistore))
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })

	dom, err := session.BootstrapThinKeyspaceSessionWithLazyDDL(context.Background(), st, true, true)
	require.NoError(t, err)
	defer dom.Close()

	// Saturate heavy slots (cap = 2).
	h1, err := dom.AcquireThinQuerySlotForClass(context.Background(), true)
	require.NoError(t, err)
	h2, err := dom.AcquireThinQuerySlotForClass(context.Background(), true)
	require.NoError(t, err)

	// 3rd heavy query must block and time out.
	shortCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	_, err = dom.AcquireThinQuerySlotForClass(shortCtx, true)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	// Fast OLTP queries within the SAME keyspace must still succeed immediately!
	f1, err := dom.AcquireThinQuerySlotForClass(context.Background(), false)
	require.NoError(t, err)
	f2, err := dom.AcquireThinQuerySlotForClass(context.Background(), false)
	require.NoError(t, err)

	activeQ, rejectedQ, _ := dom.ThinMetrics()
	require.Equal(t, int64(4), activeQ)
	require.Equal(t, int64(1), rejectedQ)

	f1()
	f2()
	h1()
	h2()
	activeQ, _, _ = dom.ThinMetrics()
	require.Equal(t, int64(0), activeQ)
}

func TestThinSetGlobalAndSetInstanceGuard(t *testing.T) {
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.MultiKeyspace.Enabled = true
		conf.MultiKeyspace.LazyDDL = true
	})

	st, err := mockstore.NewMockStore(mockstore.WithStoreType(mockstore.EmbedUnistore))
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })

	dom, err := session.BootstrapThinKeyspaceSessionWithLazyDDL(context.Background(), st, true, true)
	require.NoError(t, err)
	defer dom.Close()

	se, err := session.CreateSession(st)
	require.NoError(t, err)
	defer se.Close()

	origChunkSize := vardef.DefMaxChunkSize
	// Process-global / Pod-scoped SET GLOBAL must be strictly rejected.
	_, err = se.Execute(context.Background(), "SET GLOBAL tidb_mem_oom_action = 'LOG'")
	require.Error(t, err)
	require.Contains(t, err.Error(), "multi-keyspace pool mode")

	// Tenant-scoped dual-scope and KeyspaceVars SET GLOBAL succeed safely.
	_, err = se.Execute(context.Background(), "SET GLOBAL tidb_ddl_reorg_worker_cnt = 4")
	require.NoError(t, err)
	_, err = se.Execute(context.Background(), "SET GLOBAL tidb_super_read_only = OFF")
	require.NoError(t, err)

	// SET INSTANCE must be rejected.
	_, err = se.Execute(context.Background(), "SET INSTANCE tidb_slow_log_threshold = 123")
	require.Error(t, err)
	require.Contains(t, err.Error(), "multi-keyspace pool mode")

	// Session-level SET continues to work normally.
	_, err = se.Execute(context.Background(), "SET SESSION sql_mode = ''")
	require.NoError(t, err)
	_ = origChunkSize
}

func TestThinLazyStatsNonIndexedColumnHistogram(t *testing.T) {
	restore := config.RestoreFunc()
	defer restore()
	config.UpdateGlobal(func(conf *config.Config) {
		conf.MultiKeyspace.Enabled = true
		conf.MultiKeyspace.LazyDDL = true
		conf.MultiKeyspace.LazyStats = true
	})

	st, err := mockstore.NewMockStore(mockstore.WithStoreType(mockstore.EmbedUnistore))
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })

	dom, err := session.BootstrapThinKeyspaceSessionWithLazyDDL(context.Background(), st, true, true)
	require.NoError(t, err)

	se, err := session.CreateSession(st)
	require.NoError(t, err)
	_, err = se.Execute(context.Background(), "CREATE TABLE test.nonidx_t (id INT PRIMARY KEY, cat INT)")
	require.NoError(t, err)
	// Insert 100 rows: 90 with cat=1, 10 with cat=2 (non-indexed column).
	var vals []string
	for i := 1; i <= 100; i++ {
		cat := 1
		if i > 90 {
			cat = 2
		}
		vals = append(vals, fmt.Sprintf("(%d, %d)", i, cat))
	}
	_, err = se.Execute(context.Background(), "INSERT INTO test.nonidx_t VALUES "+strings.Join(vals, ","))
	require.NoError(t, err)
	_, err = se.Execute(context.Background(), "ANALYZE TABLE test.nonidx_t ALL COLUMNS")
	require.NoError(t, err)
	se.Close()
	dom.Close()

	// Cold-wake fresh thin Domain with empty stats cache and zero background stats workers.
	dom2, err := session.BootstrapThinKeyspaceSessionWithLazyDDL(context.Background(), st, true, true)
	require.NoError(t, err)
	defer dom2.Close()

	se2, err := session.CreateSession(st)
	require.NoError(t, err)
	defer se2.Close()

	rss, err := se2.Execute(context.Background(), "EXPLAIN SELECT id FROM test.nonidx_t WHERE cat = 2")
	require.NoError(t, err)
	var selectionEstRows float64
	for _, rs := range rss {
		chk := rs.NewChunk(nil)
		for {
			require.NoError(t, rs.Next(context.Background(), chk))
			if chk.NumRows() == 0 {
				break
			}
			for i := range chk.NumRows() {
				row := chk.GetRow(i)
				if strings.Contains(row.GetString(0), "Selection") {
					v, perr := strconv.ParseFloat(row.GetString(1), 64)
					require.NoError(t, perr)
					selectionEstRows = v
				}
			}
		}
		require.NoError(t, rs.Close())
	}
	// With inline non-indexed column histogram loading, CBO should estimate ~10 rows
	// (matching the actual 10/100 rows with cat=2), rather than pseudo/NDV fallback.
	require.InDelta(t, 10.0, selectionEstRows, 2.0, "expected real non-indexed column histogram estimate (~10), got %v", selectionEstRows)
}
