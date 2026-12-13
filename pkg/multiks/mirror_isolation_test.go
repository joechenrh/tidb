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
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
	"weak"

	"github.com/pingcap/errors"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/deploymode"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/domain/infosync"
	"github.com/pingcap/tidb/pkg/extworkload"
	"github.com/pingcap/tidb/pkg/keyspace"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/multiks"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/session/sessionapi"
	"github.com/pingcap/tidb/pkg/session/txninfo"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/util/collate"
	"github.com/pingcap/tidb/pkg/util/deadlockhistory"
	"github.com/pingcap/tidb/pkg/util/logutil"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/pingcap/tidb/pkg/util/stmtsummary"
	stmtsummaryv2 "github.com/pingcap/tidb/pkg/util/stmtsummary/v2"
	"github.com/pingcap/tidb/pkg/util/syncutil"
	"github.com/stretchr/testify/require"
	pd "github.com/tikv/pd/client"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func mustExecSQL(ctx context.Context, t *testing.T, se sessionapi.Session, sql string) {
	t.Helper()
	rs, err := se.Execute(ctx, sql)
	require.NoError(t, err, "SQL failed: %s", sql)
	for _, r := range rs {
		require.NoError(t, r.Close())
	}
}

func execSQLErr(ctx context.Context, se sessionapi.Session, sql string) error {
	rs, err := se.Execute(ctx, sql)
	if err != nil {
		return err
	}
	for _, r := range rs {
		_, drainErr := sqlexec.DrainRecordSet(ctx, r, 8)
		closeErr := r.Close()
		if drainErr != nil {
			return drainErr
		}
		if closeErr != nil {
			return closeErr
		}
	}
	return nil
}

func mustQuerySingleString(ctx context.Context, t *testing.T, se sessionapi.Session, sql string) string {
	t.Helper()
	rs, err := se.Execute(ctx, sql)
	require.NoError(t, err, "SQL failed: %s", sql)
	require.Len(t, rs, 1)
	defer func() { _ = rs[0].Close() }()
	fields := rs[0].Fields()
	rows, err := sqlexec.DrainRecordSet(ctx, rs[0], 8)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	d := rows[0].GetDatum(0, &fields[0].Column.FieldType)
	val, err := d.ToString()
	require.NoError(t, err)
	return val
}

func mockStoreTypeForKeyspaceTest() mockstore.StoreType {
	if kerneltype.IsNextGen() {
		return mockstore.EmbedUnistore
	}
	return mockstore.MockTiKV
}

func enableMultiKSConfigForTest(t *testing.T) {
	t.Helper()
	origCfg := *config.GetGlobalConfig()
	t.Cleanup(func() {
		cfg := origCfg
		config.StoreGlobalConfig(&cfg)
	})
	cfg := origCfg
	cfg.MultiKeyspace.Enabled = true
	cfg.MultiKeyspace.RunDDL = true
	cfg.MultiKeyspace.LazyDDL = true
	cfg.MultiKeyspace.LazyStats = true
	config.StoreGlobalConfig(&cfg)
}

// TestMirrorKeyspaceGlobalVariableIsolation verifies that two co-hosted
// TenantRuntimes inside a single PodRuntime can configure completely opposite
// Layer-1 (GLOBAL|SESSION) and Layer-2 (KeyspaceVars GLOBAL) system variables,
// enforce them independently on concurrent SQL workloads, survive eviction and
// cold re-hydration from mysql.global_variables, and leave zero retained
// Domain/KeyspaceVars pointers after eviction (verified via Go weak pointers).
func TestMirrorKeyspaceGlobalVariableIsolation(t *testing.T) {
	enableMultiKSConfigForTest(t)
	ctx := context.Background()

	backingPaths := map[string]string{
		"ks_alpha": t.TempDir(),
		"ks_beta":  t.TempDir(),
	}
	ksIDs := map[string]uint32{
		"ks_alpha": 101,
		"ks_beta":  102,
	}

	origRedact := errors.RedactLogEnabled.Load()
	t.Cleanup(func() {
		errors.RedactLogEnabled.Store(origRedact)
	})

	pod := multiks.NewPodRuntime(
		multiks.Config{
			IdleTimeout: time.Hour,
			MaxActive:   16,
			RunDDL:      true,
			LazyDDL:     true,
		},
		multiks.WithHydrateFunc(func(hCtx context.Context, ks string) (kv.Storage, *domain.Domain, error) {
			st, err := mockstore.NewMockStore(
				mockstore.WithStoreType(mockStoreTypeForKeyspaceTest()),
				mockstore.WithPath(backingPaths[ks]),
				mockstore.WithCurrentKeyspaceMeta(&keyspacepb.KeyspaceMeta{
					Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: ksIDs[ks]},
					Name:     ks,
					State:    keyspacepb.KeyspaceState_ENABLED,
				}),
			)
			if err != nil {
				return nil, nil, err
			}
			dom, err := session.BootstrapThinKeyspaceSessionWithLazyDDL(hCtx, st, true, true)
			if err != nil {
				_ = st.Close()
				return nil, nil, err
			}
			return st, dom, nil
		}),
	)
	defer pod.Close()

	hAlpha, err := pod.Manager().Acquire(ctx, "ks_alpha")
	require.NoError(t, err)
	hBeta, err := pod.Manager().Acquire(ctx, "ks_beta")
	require.NoError(t, err)

	trAlpha := hAlpha.TenantRuntime()
	trBeta := hBeta.TenantRuntime()
	require.Same(t, pod, trAlpha.Pod())
	require.Same(t, pod, trBeta.Pod())
	require.NotSame(t, trAlpha.Vars(), trBeta.Vars())
	require.NotSame(t, trAlpha.Vars(), vardef.DefaultKeyspaceVars())
	require.Equal(t, uint32(101), trAlpha.KeyspaceID())
	require.Equal(t, uint32(102), trBeta.KeyspaceID())

	seAlphaAdmin, err := session.CreateSession(hAlpha.Store())
	require.NoError(t, err)
	seBetaAdmin, err := session.CreateSession(hBeta.Store())
	require.NoError(t, err)

	// Prepare identical schema and non-SUPER writer users in both tenants BEFORE
	// turning on validate_password and tidb_super_read_only in ks_alpha.
	for _, se := range []sessionapi.Session{seAlphaAdmin, seBetaAdmin} {
		mustExecSQL(ctx, t, se, "CREATE DATABASE IF NOT EXISTS mirror_db")
		mustExecSQL(ctx, t, se, "CREATE TABLE mirror_db.items (id INT PRIMARY KEY, v VARCHAR(32))")
		mustExecSQL(ctx, t, se, "CREATE USER 'u_writer'@'%'")
		mustExecSQL(ctx, t, se, "GRANT SELECT, INSERT, UPDATE, DELETE ON mirror_db.* TO 'u_writer'@'%'")
		mustExecSQL(ctx, t, se, "FLUSH PRIVILEGES")
	}

	// Configure opposite Layer-1 (GLOBAL|SESSION) variables.
	mustExecSQL(ctx, t, seAlphaAdmin, "SET GLOBAL tidb_opt_fix_control = '44262:ON'")
	mustExecSQL(ctx, t, seBetaAdmin, "SET GLOBAL tidb_opt_fix_control = '44262:OFF'")

	mustExecSQL(ctx, t, seAlphaAdmin, "SET GLOBAL tidb_partition_prune_mode = 'static'")
	mustExecSQL(ctx, t, seBetaAdmin, "SET GLOBAL tidb_partition_prune_mode = 'dynamic'")

	mustExecSQL(ctx, t, seAlphaAdmin, "SET GLOBAL tidb_redact_log = 'MARKER'")
	mustExecSQL(ctx, t, seBetaAdmin, "SET GLOBAL tidb_redact_log = 'OFF'")
	// Process-wide errors.RedactLogEnabled singleton must NOT be mutated.
	require.Equal(t, origRedact, errors.RedactLogEnabled.Load())

	mustExecSQL(ctx, t, seAlphaAdmin, "SET GLOBAL tidb_ddl_reorg_worker_cnt = 12")
	mustExecSQL(ctx, t, seBetaAdmin, "SET GLOBAL tidb_ddl_reorg_worker_cnt = 2")

	mustExecSQL(ctx, t, seAlphaAdmin, "SET GLOBAL tidb_stats_load_sync_wait = 250")
	mustExecSQL(ctx, t, seBetaAdmin, "SET GLOBAL tidb_stats_load_sync_wait = 0")

	// Configure opposite Layer-2 (KeyspaceVars GLOBAL) variables.
	mustExecSQL(ctx, t, seAlphaAdmin, "SET GLOBAL max_prepared_stmt_count = 2")
	mustExecSQL(ctx, t, seBetaAdmin, "SET GLOBAL max_prepared_stmt_count = 50")

	mustExecSQL(ctx, t, seAlphaAdmin, "SET GLOBAL validate_password.enable = ON")
	mustExecSQL(ctx, t, seAlphaAdmin, "SET GLOBAL validate_password.length = 14")
	mustExecSQL(ctx, t, seBetaAdmin, "SET GLOBAL validate_password.enable = ON")
	mustExecSQL(ctx, t, seBetaAdmin, "SET GLOBAL validate_password.length = 8")

	mustExecSQL(ctx, t, seAlphaAdmin, "SET GLOBAL tidb_enable_noop_variables = OFF")
	mustExecSQL(ctx, t, seBetaAdmin, "SET GLOBAL tidb_enable_noop_variables = ON")

	mustExecSQL(ctx, t, seAlphaAdmin, "SET GLOBAL tidb_enable_fast_create_table = OFF")
	mustExecSQL(ctx, t, seBetaAdmin, "SET GLOBAL tidb_enable_fast_create_table = ON")

	mustExecSQL(ctx, t, seAlphaAdmin, "SET GLOBAL tidb_ignore_inlist_plan_digest = ON")
	mustExecSQL(ctx, t, seBetaAdmin, "SET GLOBAL tidb_ignore_inlist_plan_digest = OFF")

	// Enforce password policy BEFORE locking ks_alpha into super_read_only:
	// 8-char password fails on ks_alpha (length>=14) and succeeds on ks_beta (length>=8).
	err = execSQLErr(ctx, seAlphaAdmin, "CREATE USER 'u_pwd_test'@'%' IDENTIFIED BY 'Abcdef1!'")
	require.Error(t, err, "8-char password must fail in ks_alpha with validate_password.length=14")
	mustExecSQL(ctx, t, seAlphaAdmin, "CREATE USER 'u_pwd_test'@'%' IDENTIFIED BY 'Abcdefghijkl1!'")
	mustExecSQL(ctx, t, seBetaAdmin, "CREATE USER 'u_pwd_test'@'%' IDENTIFIED BY 'Abcdef1!'")

	// Lock ks_alpha into tidb_super_read_only = ON while ks_beta stays writable.
	mustExecSQL(ctx, t, seAlphaAdmin, "SET GLOBAL tidb_super_read_only = ON")
	mustExecSQL(ctx, t, seBetaAdmin, "SET GLOBAL tidb_super_read_only = OFF")

	// Verify brand-new sessions inherit tenant-isolated GLOBAL defaults and enforce
	// read-only & prepared-stmt quotas concurrently without cross-talk.
	writerIdentity := auth.UserIdentity{Username: "u_writer", Hostname: "%"}
	seAlphaUser, err := session.CreateSession(hAlpha.Store())
	require.NoError(t, err)
	require.NoError(t, seAlphaUser.Auth(&writerIdentity, nil, nil, nil))

	seBetaUser, err := session.CreateSession(hBeta.Store())
	require.NoError(t, err)
	require.NoError(t, seBetaUser.Auth(&writerIdentity, nil, nil, nil))

	// 1. Session inheritance checks on fresh sessions.
	require.Equal(t, "44262:ON", mustQuerySingleString(ctx, t, seAlphaUser, "SELECT @@SESSION.tidb_opt_fix_control"))
	require.Equal(t, "44262:OFF", mustQuerySingleString(ctx, t, seBetaUser, "SELECT @@SESSION.tidb_opt_fix_control"))
	require.Equal(t, "static", mustQuerySingleString(ctx, t, seAlphaUser, "SELECT @@SESSION.tidb_partition_prune_mode"))
	require.Equal(t, "dynamic", mustQuerySingleString(ctx, t, seBetaUser, "SELECT @@SESSION.tidb_partition_prune_mode"))
	require.Equal(t, "MARKER", mustQuerySingleString(ctx, t, seAlphaUser, "SELECT @@GLOBAL.tidb_redact_log"))
	require.Equal(t, "OFF", mustQuerySingleString(ctx, t, seBetaUser, "SELECT @@GLOBAL.tidb_redact_log"))
	require.Equal(t, "MARKER", seAlphaUser.GetSessionVars().EnableRedactLog)
	require.Equal(t, "OFF", seBetaUser.GetSessionVars().EnableRedactLog)
	require.Equal(t, "12", mustQuerySingleString(ctx, t, seAlphaUser, "SELECT @@SESSION.tidb_ddl_reorg_worker_cnt"))
	require.Equal(t, "2", mustQuerySingleString(ctx, t, seBetaUser, "SELECT @@SESSION.tidb_ddl_reorg_worker_cnt"))
	require.Equal(t, "250", mustQuerySingleString(ctx, t, seAlphaUser, "SELECT @@GLOBAL.tidb_stats_load_sync_wait"))
	require.Equal(t, "0", mustQuerySingleString(ctx, t, seBetaUser, "SELECT @@GLOBAL.tidb_stats_load_sync_wait"))

	// 2. SuperReadOnly enforcement under concurrent execution: ks_alpha rejects DML,
	//    ks_beta commits DML cleanly.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := range 10 {
			wErr := execSQLErr(ctx, seAlphaUser, fmt.Sprintf("INSERT INTO mirror_db.items VALUES (%d, 'blocked')", i))
			require.Error(t, wErr)
			require.Contains(t, wErr.Error(), "read-only")
		}
	}()
	go func() {
		defer wg.Done()
		for i := range 10 {
			mustExecSQL(ctx, t, seBetaUser, fmt.Sprintf("INSERT INTO mirror_db.items VALUES (%d, 'ok')", i))
		}
	}()
	wg.Wait()
	require.Equal(t, "0", mustQuerySingleString(ctx, t, seAlphaUser, "SELECT COUNT(*) FROM mirror_db.items"))
	require.Equal(t, "10", mustQuerySingleString(ctx, t, seBetaUser, "SELECT COUNT(*) FROM mirror_db.items"))

	// 3. Per-tenant prepared statement quota isolation: ks_beta opens 5 prepared
	//    statements first; ks_alpha (max=2) still succeeds on 2 and fails on the 3rd.
	for i := 1; i <= 5; i++ {
		mustExecSQL(ctx, t, seBetaUser, fmt.Sprintf("PREPARE p%d FROM 'SELECT ?'", i))
	}
	mustExecSQL(ctx, t, seAlphaUser, "PREPARE p1 FROM 'SELECT ?'")
	mustExecSQL(ctx, t, seAlphaUser, "PREPARE p2 FROM 'SELECT ?'")
	err = execSQLErr(ctx, seAlphaUser, "PREPARE p3 FROM 'SELECT ?'")
	require.Error(t, err, "3rd prepared statement must exceed ks_alpha max_prepared_stmt_count=2")
	mustExecSQL(ctx, t, seBetaUser, "PREPARE p6 FROM 'SELECT ?'")

	// 4. Eviction + weak.Pointer GC proof + Cold Re-hydration persistence check!
	weakDomAlpha := weak.Make(hAlpha.Domain())
	weakVarsAlpha := weak.Make(trAlpha.Vars())

	seAlphaUser.Close()
	seBetaUser.Close()
	seAlphaAdmin.Close()
	seBetaAdmin.Close()
	seAlphaUser = nil
	seBetaUser = nil
	seAlphaAdmin = nil
	seBetaAdmin = nil
	hAlpha.Release()
	hBeta.Release()
	trAlpha = nil
	trBeta = nil

	evicted := pod.Manager().EvictIdleNow()
	require.Equal(t, 2, evicted)
	// Even while local variables hAlpha/hBeta still exist after Release+Evict,
	// TenantRuntime.close nilled out dom/vars/store so nothing retains them!
	// Note: under -tags=deadlock, sasha-s/go-deadlock's global lock-order table
	// intentionally retains interface{} pointers to syncutil.Mutex instances.
	if !syncutil.EnableDeadlock {
		require.Eventually(t, func() bool {
			runtime.GC()
			return weakDomAlpha.Value() == nil && weakVarsAlpha.Value() == nil
		}, 5*time.Second, 50*time.Millisecond, "evicted Domain and KeyspaceVars must be 100%% reclaimed by Go GC with zero global references")
	}

	// Cold-rehydrate both keyspaces and verify persisted GLOBAL settings in
	// mysql.global_variables repopulate KeyspaceVars and sysVarCache without cross-talk!
	hAlpha2, err := pod.Manager().Acquire(ctx, "ks_alpha")
	require.NoError(t, err)
	defer hAlpha2.Release()
	hBeta2, err := pod.Manager().Acquire(ctx, "ks_beta")
	require.NoError(t, err)
	defer hBeta2.Release()

	require.True(t, hAlpha2.TenantRuntime().Vars().SuperReadOnly.Load())
	require.False(t, hBeta2.TenantRuntime().Vars().SuperReadOnly.Load())
	require.Equal(t, int64(2), hAlpha2.TenantRuntime().Vars().MaxPreparedStmtCountValue.Load())
	require.Equal(t, int64(50), hBeta2.TenantRuntime().Vars().MaxPreparedStmtCountValue.Load())
	require.Equal(t, int32(14), hAlpha2.TenantRuntime().Vars().PasswordValidationLength.Load())
	require.Equal(t, int32(8), hBeta2.TenantRuntime().Vars().PasswordValidationLength.Load())

	seAlphaRehydrated, err := session.CreateSession(hAlpha2.Store())
	require.NoError(t, err)
	defer seAlphaRehydrated.Close()
	require.NoError(t, seAlphaRehydrated.Auth(&writerIdentity, nil, nil, nil))
	require.Equal(t, "44262:ON", mustQuerySingleString(ctx, t, seAlphaRehydrated, "SELECT @@SESSION.tidb_opt_fix_control"))
	err = execSQLErr(ctx, seAlphaRehydrated, "INSERT INTO mirror_db.items VALUES (99, 'still_readonly')")
	require.Error(t, err)
	require.Contains(t, err.Error(), "read-only")
}

// TestHeterogeneousKeyspaceAdmissionFailClosed verifies that hydrating a legacy
// keyspace whose persisted MDL=OFF or new_collation_enabled mismatches the Pod
// baseline is strictly rejected (Fail-Closed) without mutating process-wide
// vardef.IsMDLEnabled() or collate.NewCollationEnabled().
func TestHeterogeneousKeyspaceAdmissionFailClosed(t *testing.T) {
	enableMultiKSConfigForTest(t)
	ctx := context.Background()

	paths := map[string]string{
		"ks_good":          t.TempDir(),
		"ks_legacy_no_mdl": t.TempDir(),
		"ks_legacy_oldcol": t.TempDir(),
	}
	ids := map[string]uint32{
		"ks_good":          201,
		"ks_legacy_no_mdl": 202,
		"ks_legacy_oldcol": 203,
	}

	openStore := func(ks string) (kv.Storage, error) {
		return mockstore.NewMockStore(
			mockstore.WithStoreType(mockstore.MockTiKV),
			mockstore.WithPath(paths[ks]),
			mockstore.WithCurrentKeyspaceMeta(&keyspacepb.KeyspaceMeta{
				Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: ids[ks]},
				Name:     ks,
				State:    keyspacepb.KeyspaceState_ENABLED,
			}),
		)
	}

	// Pre-seed ks_legacy_no_mdl with persisted metadata_lock = false, and
	// ks_legacy_oldcol with persisted new_collation_enabled = 'False'.
	{
		stNoMDL, err := openStore("ks_legacy_no_mdl")
		require.NoError(t, err)
		domTmp, err := session.BootstrapThinKeyspaceSessionWithLazyDDL(ctx, stNoMDL, true, true)
		require.NoError(t, err)
		domTmp.Close()
		err = kv.RunInNewTxn(kv.WithInternalSourceType(ctx, kv.InternalTxnDDL), stNoMDL, true, func(_ context.Context, txn kv.Transaction) error {
			return meta.NewMutator(txn).SetMetadataLock(false)
		})
		require.NoError(t, err)
		require.NoError(t, stNoMDL.Close())
	}
	{
		stOldCol, err := openStore("ks_legacy_oldcol")
		require.NoError(t, err)
		domTmp, err := session.BootstrapThinKeyspaceSessionWithLazyDDL(ctx, stOldCol, true, true)
		require.NoError(t, err)
		seTmp, err := session.CreateSession(stOldCol)
		require.NoError(t, err)
		mustExecSQL(ctx, t, seTmp, "UPDATE mysql.tidb SET VARIABLE_VALUE = 'False' WHERE VARIABLE_NAME = 'new_collation_enabled'")
		seTmp.Close()
		domTmp.Close()
		require.NoError(t, stOldCol.Close())
	}

	pod := multiks.NewPodRuntime(
		multiks.Config{
			IdleTimeout: time.Hour,
			MaxActive:   16,
			RunDDL:      true,
			LazyDDL:     true,
		},
		multiks.WithHydrateFunc(func(hCtx context.Context, ks string) (kv.Storage, *domain.Domain, error) {
			st, err := openStore(ks)
			if err != nil {
				return nil, nil, err
			}
			dom, err := session.BootstrapThinKeyspaceSessionWithLazyDDL(hCtx, st, true, true)
			if err != nil {
				_ = st.Close()
				return nil, nil, err
			}
			return st, dom, nil
		}),
	)
	defer pod.Close()

	// 1. Normal keyspace hydrates cleanly.
	hGood, err := pod.Manager().Acquire(ctx, "ks_good")
	require.NoError(t, err)
	defer hGood.Release()
	require.True(t, vardef.IsMDLEnabled())
	require.True(t, collate.NewCollationEnabled())

	// 2. Legacy MDL=OFF keyspace is rejected and does NOT flip vardef.IsMDLEnabled().
	if !kerneltype.IsNextGen() {
		_, err = pod.Manager().Acquire(ctx, "ks_legacy_no_mdl")
		require.Error(t, err)
		require.Contains(t, err.Error(), "tidb_enable_metadata_lock is OFF")
		require.True(t, vardef.IsMDLEnabled(), "Pod MDL baseline must remain enabled after rejecting heterogeneous keyspace")
	}

	// 3. Legacy new_collation_enabled=False keyspace is rejected and does NOT flip collate.NewCollationEnabled().
	_, err = pod.Manager().Acquire(ctx, "ks_legacy_oldcol")
	require.Error(t, err)
	require.Contains(t, err.Error(), "new_collation_enabled=false mismatches pod baseline true")
	require.True(t, collate.NewCollationEnabled(), "Pod new_collation baseline must remain true after rejecting heterogeneous keyspace")

	// 4. Fail-Closed context lookups: unhydrated keyspaces and nil stores must NOT
	//    fall back to ks_good's InfoSyncer or Domain!
	isGood, err := infosync.GetInfoSyncerByKeyspace("ks_good")
	require.NoError(t, err)
	require.NotNil(t, isGood)
	_, err = infosync.GetInfoSyncerByKeyspace("ks_never_hydrated")
	require.Error(t, err)
	if isFallback, fbErr := infosync.GetInfoSyncerByKeyspace(""); fbErr == nil {
		require.NotSame(t, isGood, isFallback, "empty-keyspace fallback must be tenant-free Pod InfoSyncer, never a tenant's InfoSyncer")
	}
	_, err = session.CreateSession(nil)
	require.Error(t, err)
}

// TestPodScopedVariablesStrictRejectionAndShowGlobalVariables verifies that
// Pod-scoped, shared-transport, PD GlobalConfig, and ScopeInstance variables
// remain strictly rejected (Fail-Closed) under SET GLOBAL / SET INSTANCE, while
// SHOW GLOBAL VARIABLES succeeds cleanly across every registered sysvar.
func TestPodScopedVariablesStrictRejectionAndShowGlobalVariables(t *testing.T) {
	enableMultiKSConfigForTest(t)
	ctx := context.Background()

	st, err := mockstore.NewMockStore(
		mockstore.WithStoreType(mockstore.MockTiKV),
		mockstore.WithPath(t.TempDir()),
		mockstore.WithCurrentKeyspaceMeta(&keyspacepb.KeyspaceMeta{
			Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 301},
			Name:     "ks_guard",
			State:    keyspacepb.KeyspaceState_ENABLED,
		}),
	)
	require.NoError(t, err)
	defer func() { _ = st.Close() }()

	dom, err := session.BootstrapThinKeyspaceSessionWithLazyDDL(ctx, st, true, true)
	require.NoError(t, err)
	defer dom.Close()

	se, err := session.CreateSession(st)
	require.NoError(t, err)
	defer se.Close()

	podScopedStmts := []string{
		"SET GLOBAL max_connections = 2048",
		"SET INSTANCE max_connections = 2048",
		"SET GLOBAL tidb_server_memory_limit = '4GB'",
		"SET INSTANCE tidb_enable_slow_log = OFF",
		"SET GLOBAL tidb_enable_top_sql = ON",
		"SET GLOBAL tidb_source_id = 2",
		"SET GLOBAL tidb_mem_oom_action = 'LOG'",
		"SET GLOBAL tidb_store_limit = 100",
		"SET GLOBAL tidb_enable_gogc_tuner = OFF",
		"SET GLOBAL tidb_external_ts = 100",
		"SET GLOBAL tidb_gc_max_wait_time = 1200",
		"SET GLOBAL tidb_enable_stmt_summary = OFF",
	}
	if !kerneltype.IsNextGen() {
		podScopedStmts = append(podScopedStmts, "SET GLOBAL tidb_enable_metadata_lock = OFF")
	}
	for _, sql := range podScopedStmts {
		sErr := execSQLErr(ctx, se, sql)
		require.Error(t, sErr, "expected strict rejection for Pod-scoped statement: %s", sql)
		require.Contains(t, sErr.Error(), "Access denied", "unexpected error for %s: %v", sql, sErr)
	}

	// SHOW GLOBAL VARIABLES iterates GetGlobalFromHook across every non-session
	// sysvar — verify zero nil-callback panics when initDomainSysVars is skipped.
	mustExecSQL(ctx, t, se, "SHOW GLOBAL VARIABLES")
}

func mustQuerySecondColString(ctx context.Context, t *testing.T, se sessionapi.Session, sql string) string {
	t.Helper()
	rs, err := se.Execute(ctx, sql)
	require.NoError(t, err, "SQL failed: %s", sql)
	require.Len(t, rs, 1)
	defer func() { _ = rs[0].Close() }()
	fields := rs[0].Fields()
	rows, err := sqlexec.DrainRecordSet(ctx, rs[0], 8)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	d := rows[0].GetDatum(1, &fields[1].Column.FieldType)
	val, err := d.ToString()
	require.NoError(t, err)
	return val
}

// TestThinKeyspaceLazyUpgradeAndFaultIsolation verifies that:
//  1. An older-version keyspace lazily runs per-keyspace system-table upgrade
//     on first hydration inside PodRuntime and serves traffic cleanly;
//  2. A corrupted keyspace failing mid-upgrade (previously triggering
//     log.Fatal / terror.MustNil and killing the entire Pod) returns a normal
//     error with zero blast radius on healthy co-hosted keyspaces;
//  3. An upgrading legacy keyspace with MDL=OFF is rejected Fail-Closed before
//     mutating process-wide MDL state;
//  4. SHOW STATUS (e.g. ddl_schema_version) is isolated per tenant without
//     leaking through the process-wide statisticsList.
func TestThinKeyspaceLazyUpgradeAndFaultIsolation(t *testing.T) {
	enableMultiKSConfigForTest(t)
	ctx := context.Background()

	paths := map[string]string{
		"ks_healthy":         t.TempDir(),
		"ks_upgrade":         t.TempDir(),
		"ks_corrupt_upgrade": t.TempDir(),
		"ks_upgrade_no_mdl":  t.TempDir(),
	}
	ids := map[string]uint32{
		"ks_healthy":         401,
		"ks_upgrade":         402,
		"ks_corrupt_upgrade": 403,
		"ks_upgrade_no_mdl":  404,
	}

	openStore := func(ks string) (kv.Storage, error) {
		return mockstore.NewMockStore(
			mockstore.WithStoreType(mockStoreTypeForKeyspaceTest()),
			mockstore.WithPath(paths[ks]),
			mockstore.WithCurrentKeyspaceMeta(&keyspacepb.KeyspaceMeta{
				Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: ids[ks]},
				Name:     ks,
				State:    keyspacepb.KeyspaceState_ENABLED,
			}),
		)
	}

	const oldVer int64 = 318

	// Seed ks_upgrade at bootstrap version 318 (missing mysql.analyze_options.ndv_rate).
	{
		stUpg, err := openStore("ks_upgrade")
		require.NoError(t, err)
		domTmp, err := session.BootstrapThinKeyspaceSessionWithLazyDDL(ctx, stUpg, true, true)
		require.NoError(t, err)
		seTmp, err := session.CreateSession(stUpg)
		require.NoError(t, err)
		mustExecSQL(ctx, t, seTmp, "ALTER TABLE mysql.analyze_options DROP COLUMN ndv_rate")
		mustExecSQL(ctx, t, seTmp, fmt.Sprintf("UPDATE mysql.tidb SET VARIABLE_VALUE = '%d' WHERE VARIABLE_NAME = 'tidb_server_version'", oldVer))
		seTmp.Close()
		domTmp.Close()
		err = kv.RunInNewTxn(kv.WithInternalSourceType(ctx, kv.InternalTxnDDL), stUpg, true, func(_ context.Context, txn kv.Transaction) error {
			return meta.NewMutator(txn).FinishBootstrap(oldVer)
		})
		require.NoError(t, err)
		require.NoError(t, stUpg.Close())
	}

	// Seed ks_corrupt_upgrade at bootstrap version 318 with missing mysql.analyze_options
	// table metadata so upgradeToVer319's doReentrantDDL fails mid-upgrade.
	{
		stCorrupt, err := openStore("ks_corrupt_upgrade")
		require.NoError(t, err)
		domTmp, err := session.BootstrapThinKeyspaceSessionWithLazyDDL(ctx, stCorrupt, true, true)
		require.NoError(t, err)
		mysqlDB, ok := domTmp.InfoSchema().SchemaByName(ast.NewCIStr("mysql"))
		require.True(t, ok)
		analyzeOptTbl, err := domTmp.InfoSchema().TableByName(ctx, ast.NewCIStr("mysql"), ast.NewCIStr("analyze_options"))
		require.NoError(t, err)
		seTmp, err := session.CreateSession(stCorrupt)
		require.NoError(t, err)
		mustExecSQL(ctx, t, seTmp, fmt.Sprintf("UPDATE mysql.tidb SET VARIABLE_VALUE = '%d' WHERE VARIABLE_NAME = 'tidb_server_version'", oldVer))
		seTmp.Close()
		domTmp.Close()
		err = kv.RunInNewTxn(kv.WithInternalSourceType(ctx, kv.InternalTxnDDL), stCorrupt, true, func(_ context.Context, txn kv.Transaction) error {
			m := meta.NewMutator(txn)
			if err := m.DropTableOrView(mysqlDB.ID, analyzeOptTbl.Meta().ID); err != nil {
				return err
			}
			return m.FinishBootstrap(oldVer)
		})
		require.NoError(t, err)
		require.NoError(t, stCorrupt.Close())
	}

	// Seed ks_upgrade_no_mdl at bootstrap version 318 with persisted MDL=OFF.
	if !kerneltype.IsNextGen() {
		stNoMDL, err := openStore("ks_upgrade_no_mdl")
		require.NoError(t, err)
		domTmp, err := session.BootstrapThinKeyspaceSessionWithLazyDDL(ctx, stNoMDL, true, true)
		require.NoError(t, err)
		seTmp, err := session.CreateSession(stNoMDL)
		require.NoError(t, err)
		mustExecSQL(ctx, t, seTmp, fmt.Sprintf("UPDATE mysql.tidb SET VARIABLE_VALUE = '%d' WHERE VARIABLE_NAME = 'tidb_server_version'", oldVer))
		seTmp.Close()
		domTmp.Close()
		err = kv.RunInNewTxn(kv.WithInternalSourceType(ctx, kv.InternalTxnDDL), stNoMDL, true, func(_ context.Context, txn kv.Transaction) error {
			m := meta.NewMutator(txn)
			if mErr := m.SetMetadataLock(false); mErr != nil {
				return mErr
			}
			return m.FinishBootstrap(oldVer)
		})
		require.NoError(t, err)
		require.NoError(t, stNoMDL.Close())
	}

	pod := multiks.NewPodRuntime(
		multiks.Config{
			IdleTimeout: time.Hour,
			MaxActive:   16,
			RunDDL:      true,
			LazyDDL:     true,
		},
		multiks.WithHydrateFunc(func(hCtx context.Context, ks string) (kv.Storage, *domain.Domain, error) {
			st, err := openStore(ks)
			if err != nil {
				return nil, nil, err
			}
			dom, err := session.BootstrapThinKeyspaceSessionWithLazyDDL(hCtx, st, true, true)
			if err != nil {
				_ = st.Close()
				return nil, nil, err
			}
			return st, dom, nil
		}),
	)
	defer pod.Close()

	// 1. Hydrate healthy keyspace and create user schema.
	hHealthy, err := pod.Manager().Acquire(ctx, "ks_healthy")
	require.NoError(t, err)
	defer hHealthy.Release()
	seHealthy, err := session.CreateSession(hHealthy.Store())
	require.NoError(t, err)
	defer seHealthy.Close()
	mustExecSQL(ctx, t, seHealthy, "CREATE DATABASE healthy_db")
	mustExecSQL(ctx, t, seHealthy, "CREATE TABLE healthy_db.t1 (id INT PRIMARY KEY, v VARCHAR(32))")
	mustExecSQL(ctx, t, seHealthy, "CREATE TABLE healthy_db.t2 (id INT PRIMARY KEY)")
	mustExecSQL(ctx, t, seHealthy, "INSERT INTO healthy_db.t1 VALUES (1, 'alive')")

	// 2. Acquire ks_upgrade: automatically runs lazy upgrade from 318 -> latest.
	hUpg, err := pod.Manager().Acquire(ctx, "ks_upgrade")
	require.NoError(t, err)
	defer hUpg.Release()
	seUpg, err := session.CreateSession(hUpg.Store())
	require.NoError(t, err)
	defer seUpg.Close()
	// Verify ndv_rate column was restored by upgradeToVer319.
	require.Equal(t, "0", mustQuerySingleString(ctx, t, seUpg, "SELECT COUNT(ndv_rate) FROM mysql.analyze_options"))

	// 3. Acquire ks_corrupt_upgrade: mid-upgrade DDL error must return an error
	//    instead of calling log.Fatal, leaving ks_healthy & ks_upgrade unaffected!
	_, err = pod.Manager().Acquire(ctx, "ks_corrupt_upgrade")
	require.Error(t, err)
	require.Contains(t, err.Error(), "analyze_options")

	// 4. Acquire ks_upgrade_no_mdl: rejected Fail-Closed before upgrade without
	//    flipping Pod-wide IsMDLEnabled().
	if !kerneltype.IsNextGen() {
		_, err = pod.Manager().Acquire(ctx, "ks_upgrade_no_mdl")
		require.Error(t, err)
		require.Contains(t, err.Error(), "tidb_enable_metadata_lock is OFF")
		require.True(t, vardef.IsMDLEnabled())
	}

	// Verify healthy sibling tenants remain 100% operational and SHOW STATUS
	// reflects each tenant's own ddl_schema_version rather than a global singleton.
	mustExecSQL(ctx, t, seHealthy, "INSERT INTO healthy_db.t1 VALUES (2, 'still_alive')")
	require.Equal(t, "2", mustQuerySingleString(ctx, t, seHealthy, "SELECT COUNT(*) FROM healthy_db.t1"))

	healthySchemaVer := mustQuerySecondColString(ctx, t, seHealthy, "SHOW STATUS LIKE 'ddl_schema_version'")
	upgSchemaVer := mustQuerySecondColString(ctx, t, seUpg, "SHOW STATUS LIKE 'ddl_schema_version'")
	require.NotEqual(t, healthySchemaVer, upgSchemaVer, "SHOW STATUS ddl_schema_version must be isolated per tenant")
}

type recordingCloudExtWorkloadMgr struct {
	mu                  sync.Mutex
	meta                *keyspacepb.KeyspaceMeta
	closed              bool
	initGCV2LifeTimes   []time.Duration
	updateGCLifeTimes   []time.Duration
	ttlEnableUpdates    []bool
	registeredTTLTables []registeredTTLTableCall
	deletedTTLTables    []int64
}

type registeredTTLTableCall struct {
	tableID      int64
	ttlJobEnable bool
}

func (m *recordingCloudExtWorkloadMgr) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	return nil
}

func (*recordingCloudExtWorkloadMgr) Role() config.ExternalWorkloadRole {
	return config.RoleMaster
}

func (m *recordingCloudExtWorkloadMgr) Meta() *keyspacepb.KeyspaceMeta {
	return m.meta
}

func (m *recordingCloudExtWorkloadMgr) InitializeGCV2(_ context.Context, gcLifeTime time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.initGCV2LifeTimes = append(m.initGCV2LifeTimes, gcLifeTime)
	return nil
}

func (*recordingCloudExtWorkloadMgr) AbortGCV2(context.Context) error { return nil }
func (*recordingCloudExtWorkloadMgr) RegisterGCV2(context.Context, uint64, time.Duration) error {
	return nil
}
func (*recordingCloudExtWorkloadMgr) RecycleGCV2(context.Context, uint64) error { return nil }

func (m *recordingCloudExtWorkloadMgr) UpdateGCLifeTime(_ context.Context, gcLifeTime time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.updateGCLifeTimes = append(m.updateGCLifeTimes, gcLifeTime)
	return nil
}

func (m *recordingCloudExtWorkloadMgr) RegisterTTLTableInfo(_ context.Context, tableID int64, ttlJobEnable bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.registeredTTLTables = append(m.registeredTTLTables, registeredTTLTableCall{
		tableID:      tableID,
		ttlJobEnable: ttlJobEnable,
	})
	return nil
}

func (m *recordingCloudExtWorkloadMgr) DeleteTTLTableInfo(_ context.Context, tableID int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.deletedTTLTables = append(m.deletedTTLTables, tableID)
	return nil
}

func (*recordingCloudExtWorkloadMgr) RecycleTTLTask(context.Context, uint64) error { return nil }

func (m *recordingCloudExtWorkloadMgr) UpdateTTLJobEnable(_ context.Context, ttlJobEnable bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ttlEnableUpdates = append(m.ttlEnableUpdates, ttlJobEnable)
	return nil
}

func (*recordingCloudExtWorkloadMgr) RegisterAutoAnalyze(context.Context, uint64) error { return nil }
func (*recordingCloudExtWorkloadMgr) RecycleAutoAnalyze(context.Context, uint64) error  { return nil }

// TestThinCloudExternalWorkloadIsolation verifies that co-hosted cloud tenants
// independently coordinate GCV2, TTL, and Auto-Analyze settings with their own
// per-keyspace extworkload.Manager instances (zero cross-tenant global leakage)
// and deterministically close their external workload managers upon eviction.
func TestThinCloudExternalWorkloadIsolation(t *testing.T) {
	enableMultiKSConfigForTest(t)
	ctx := context.Background()

	ksIDs := map[string]uint32{"ks_cloud_a": 501, "ks_cloud_b": 502}
	mgrs := make(map[string]*recordingCloudExtWorkloadMgr, 2)
	var mu sync.Mutex

	pod := multiks.NewPodRuntime(
		multiks.Config{
			IdleTimeout: time.Hour,
			MaxActive:   8,
			RunDDL:      true,
			LazyDDL:     true,
		},
		multiks.WithHydrateFunc(func(hCtx context.Context, ks string) (kv.Storage, *domain.Domain, error) {
			meta := &keyspacepb.KeyspaceMeta{
				Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: ksIDs[ks]},
				Name:     ks,
				State:    keyspacepb.KeyspaceState_ENABLED,
				Config: map[string]string{
					pd.KeyspaceConfigGCManagementType: pd.KeyspaceConfigGCManagementTypeKeyspaceLevel,
				},
			}
			st, err := mockstore.NewMockStore(
				mockstore.WithStoreType(mockstore.MockTiKV),
				mockstore.WithPath(t.TempDir()),
				mockstore.WithCurrentKeyspaceMeta(meta),
			)
			if err != nil {
				return nil, nil, err
			}
			recMgr := &recordingCloudExtWorkloadMgr{meta: meta}
			extworkload.SetManagerForStore(st, recMgr)
			mu.Lock()
			mgrs[ks] = recMgr
			mu.Unlock()

			dom, err := session.BootstrapThinKeyspaceSessionWithLazyDDL(hCtx, st, true, true)
			if err != nil {
				extworkload.SetManagerForStore(st, nil)
				_ = recMgr.Close()
				_ = st.Close()
				return nil, nil, err
			}
			return st, dom, nil
		}),
		multiks.WithCloseRuntimeFunc(func(st kv.Storage, dom *domain.Domain) {
			if dom != nil {
				dom.Close()
			}
			if mgr := extworkload.GetManagerFromStore(st); mgr != nil {
				extworkload.SetManagerForStore(st, nil)
				_ = mgr.Close()
			}
			if st != nil {
				_ = st.Close()
			}
		}),
	)
	defer pod.Close()

	hA, err := pod.Manager().Acquire(ctx, "ks_cloud_a")
	require.NoError(t, err)
	hB, err := pod.Manager().Acquire(ctx, "ks_cloud_b")
	require.NoError(t, err)

	mgrA := mgrs["ks_cloud_a"]
	mgrB := mgrs["ks_cloud_b"]
	require.Equal(t, []time.Duration{10 * time.Minute}, mgrA.initGCV2LifeTimes)
	require.Equal(t, []time.Duration{10 * time.Minute}, mgrB.initGCV2LifeTimes)

	seA, err := session.CreateSession(hA.Store())
	require.NoError(t, err)
	seB, err := session.CreateSession(hB.Store())
	require.NoError(t, err)

	// Tenant A customizes GCV2 lifetime, disables TTL job scheduling, enables auto-analyze,
	// and creates a TTL table -> notifies ONLY mgrA with ttlJobEnable=false!
	mustExecSQL(ctx, t, seA, "SET GLOBAL tidb_gc_life_time = '25m'")
	mustExecSQL(ctx, t, seA, "SET GLOBAL tidb_ttl_job_enable = OFF")
	mustExecSQL(ctx, t, seA, "SET GLOBAL tidb_enable_auto_analyze = ON")
	mustExecSQL(ctx, t, seA, "CREATE DATABASE cloud_db")
	mustExecSQL(ctx, t, seA, "CREATE TABLE cloud_db.t_ttl (id INT PRIMARY KEY, ts TIMESTAMP) TTL = `ts` + INTERVAL 1 DAY")

	// Tenant B keeps defaults (tidb_gc_life_time='10m0s', tidb_ttl_job_enable=ON,
	// tidb_enable_auto_analyze=OFF in intest) and creates + drops a TTL table -> notifies ONLY mgrB!
	require.Equal(t, "1", mustQuerySingleString(ctx, t, seA, "SELECT @@GLOBAL.tidb_enable_auto_analyze"))
	require.Equal(t, "10m0s", mustQuerySingleString(ctx, t, seB, "SELECT @@GLOBAL.tidb_gc_life_time"))
	require.Equal(t, "1", mustQuerySingleString(ctx, t, seB, "SELECT @@GLOBAL.tidb_ttl_job_enable"))
	require.Equal(t, "0", mustQuerySingleString(ctx, t, seB, "SELECT @@GLOBAL.tidb_enable_auto_analyze"))
	mustExecSQL(ctx, t, seB, "CREATE DATABASE cloud_db")
	mustExecSQL(ctx, t, seB, "CREATE TABLE cloud_db.t_ttl (id INT PRIMARY KEY, ts TIMESTAMP) TTL = `ts` + INTERVAL 1 DAY")
	mustExecSQL(ctx, t, seB, "DROP TABLE cloud_db.t_ttl")

	require.Equal(t, []time.Duration{25 * time.Minute}, mgrA.updateGCLifeTimes)
	require.Empty(t, mgrB.updateGCLifeTimes)
	require.Equal(t, []bool{false}, mgrA.ttlEnableUpdates)
	require.Empty(t, mgrB.ttlEnableUpdates)
	require.Len(t, mgrA.registeredTTLTables, 1)
	require.False(t, mgrA.registeredTTLTables[0].ttlJobEnable)
	require.Empty(t, mgrA.deletedTTLTables)
	require.Len(t, mgrB.registeredTTLTables, 1)
	require.True(t, mgrB.registeredTTLTables[0].ttlJobEnable)
	require.Len(t, mgrB.deletedTTLTables, 1)

	seA.Close()
	hA.Release()

	require.Equal(t, 1, pod.Manager().EvictIdleNow())
	require.True(t, mgrA.closed)
	require.False(t, mgrB.closed)

	seB.Close()
	hB.Release()
	require.Equal(t, 1, pod.Manager().EvictIdleNow())
	require.True(t, mgrB.closed)
}

func TestThinSQLRegressionBugFixes(t *testing.T) {
	enableMultiKSConfigForTest(t)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.MultiKeyspace.SharedPlanCacheMB = 16
		conf.MultiKeyspace.LazyStats = true
	})
	session.ResetThinPodBaselineForTest()

	ctx := context.Background()
	var uniDriver mockstore.EmbedUnistoreDriver
	pod := multiks.NewPodRuntime(
		multiks.Config{
			MaxActive:   8,
			IdleTimeout: time.Hour,
			RunDDL:      true,
			LazyDDL:     true,
		},
		multiks.WithHydrateFunc(func(hCtx context.Context, ks string) (kv.Storage, *domain.Domain, error) {
			st, err := uniDriver.Open("unistore://" + t.TempDir() + "?keyspaceName=" + ks)
			if err != nil {
				return nil, nil, err
			}
			dom, err := session.BootstrapThinKeyspaceSessionWithLazyDDL(hCtx, st, true, true)
			if err != nil {
				_ = st.Close()
				return nil, nil, err
			}
			return st, dom, nil
		}),
	)
	defer pod.Close()

	hA, err := pod.Manager().Acquire(ctx, "ks_reg_a")
	require.NoError(t, err)
	defer hA.Release()
	hB, err := pod.Manager().Acquire(ctx, "ks_reg_b")
	require.NoError(t, err)
	defer hB.Release()

	seA, err := session.CreateSession(hA.Store())
	require.NoError(t, err)
	defer seA.Close()
	seB, err := session.CreateSession(hB.Store())
	require.NoError(t, err)
	defer seB.Close()

	// 1. ADMIN SHOW SLOW returns empty immediately without blocking on dormant slowQuery loop.
	slowCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	mustExecSQL(slowCtx, t, seA, "ADMIN SHOW SLOW TOP 3")

	// 2. Pod baseline collation syncs gbk_chinese_ci / gb18030_chinese_ci default collations.
	require.Equal(t, "gbk_chinese_ci", mustQuerySingleString(ctx, t, seA,
		"SELECT default_collate_name FROM information_schema.character_sets WHERE character_set_name = 'gbk'"))

	// 3. Per-tenant CHECK and FOREIGN KEY global toggles remain isolated across tenants.
	mustExecSQL(ctx, t, seA, "CREATE DATABASE reg_db")
	mustExecSQL(ctx, t, seB, "CREATE DATABASE reg_db")
	mustExecSQL(ctx, t, seB, "SET GLOBAL tidb_enable_check_constraint = ON")
	mustExecSQL(ctx, t, seA, "SET GLOBAL tidb_enable_foreign_key = OFF")
	require.Equal(t, "0", mustQuerySingleString(ctx, t, seA, "SELECT @@GLOBAL.tidb_enable_check_constraint"))
	require.Equal(t, "1", mustQuerySingleString(ctx, t, seB, "SELECT @@GLOBAL.tidb_enable_check_constraint"))
	require.Equal(t, "0", mustQuerySingleString(ctx, t, seA, "SELECT @@GLOBAL.tidb_enable_foreign_key"))
	require.Equal(t, "1", mustQuerySingleString(ctx, t, seB, "SELECT @@GLOBAL.tidb_enable_foreign_key"))

	seA2, err := session.CreateSession(hA.Store())
	require.NoError(t, err)
	defer seA2.Close()
	seB2, err := session.CreateSession(hB.Store())
	require.NoError(t, err)
	defer seB2.Close()
	mustExecSQL(ctx, t, seA2, "CREATE TABLE reg_db.chk_t (id INT PRIMARY KEY, v INT, CHECK (v > 0))")
	mustExecSQL(ctx, t, seB2, "CREATE TABLE reg_db.chk_t (id INT PRIMARY KEY, v INT, CHECK (v > 0))")
	// Tenant A has CHECK constraint disabled -> v=-1 succeeds; Tenant B enabled it -> v=-1 fails!
	mustExecSQL(ctx, t, seA2, "INSERT INTO reg_db.chk_t VALUES (1, -1)")
	require.Error(t, execSQLErr(ctx, seB2, "INSERT INTO reg_db.chk_t VALUES (1, -1)"))

	// 4. Literal PK and unique-index PointGet under ScopedInstancePlanCache + PlanReplayerCapture does not panic.
	mustExecSQL(ctx, t, seA, "CREATE TABLE reg_db.pt (id INT PRIMARY KEY, uk INT UNIQUE, v INT)")
	mustExecSQL(ctx, t, seA, "INSERT INTO reg_db.pt VALUES (1, 100, 42)")
	mustExecSQL(ctx, t, seA, "SET @@tidb_enable_plan_replayer_capture = 1")
	mustExecSQL(ctx, t, seA, "PREPARE s_pk FROM 'SELECT v FROM reg_db.pt WHERE id = 1'")
	require.Equal(t, "42", mustQuerySingleString(ctx, t, seA, "EXECUTE s_pk"))
	require.Equal(t, "42", mustQuerySingleString(ctx, t, seA, "EXECUTE s_pk"))
	mustExecSQL(ctx, t, seA, "PREPARE s_uk FROM 'SELECT v FROM reg_db.pt WHERE uk = 100'")
	require.Equal(t, "42", mustQuerySingleString(ctx, t, seA, "EXECUTE s_uk"))
	require.Equal(t, "42", mustQuerySingleString(ctx, t, seA, "EXECUTE s_uk"))

	// 5. ANALYZE TABLE preserves allLoaded histograms without EnsureThinTableStatsLoaded clobbering them to allEvicted.
	mustExecSQL(ctx, t, seA, "CREATE TABLE reg_db.t_int (id INT PRIMARY KEY, v INT)")
	mustExecSQL(ctx, t, seA, "CREATE TABLE reg_db.t_varchar (id VARCHAR(20) PRIMARY KEY, v INT)")
	mustExecSQL(ctx, t, seA, "INSERT INTO reg_db.t_int VALUES (1,10),(2,20),(3,30),(100,100),(0,0)")
	mustExecSQL(ctx, t, seA, "INSERT INTO reg_db.t_varchar VALUES ('1',10),('2',20),('4',40),('1.5',15),('abc',99),('100',100),('0',0)")
	mustExecSQL(ctx, t, seA, "ANALYZE TABLE reg_db.t_int")
	mustExecSQL(ctx, t, seA, "ANALYZE TABLE reg_db.t_varchar")
	explainRS, err := seA.Execute(ctx, "EXPLAIN FORMAT = 'brief' SELECT * FROM reg_db.t_int JOIN reg_db.t_varchar ON reg_db.t_int.id = reg_db.t_varchar.id")
	require.NoError(t, err)
	explainRows, err := sqlexec.DrainRecordSet(ctx, explainRS[0], 16)
	require.NoError(t, err)
	require.NoError(t, explainRS[0].Close())
	var sawHashJoin bool
	for _, row := range explainRows {
		if row.Len() > 0 && (row.GetString(0) == "└─HashJoin" || row.GetString(0) == "HashJoin") {
			sawHashJoin = true
		}
	}
	require.True(t, sawHashJoin, "expected HashJoin after ANALYZE without stats clobbering")

	histRS, err := seA.Execute(ctx, "SHOW STATS_HISTOGRAMS WHERE Db_name = 'reg_db' AND Table_name = 't_varchar' AND Column_name = 'id'")
	require.NoError(t, err)
	histRows, err := sqlexec.DrainRecordSet(ctx, histRS[0], 8)
	require.NoError(t, err)
	require.NoError(t, histRS[0].Close())
	require.Len(t, histRows, 1)
	require.Equal(t, "allLoaded", histRows[0].GetString(10))
}

type lockedSlowLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedSlowLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedSlowLogBuffer) Sync() error {
	return nil
}

func (b *lockedSlowLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestR1KeyspaceObservabilityAndServerInfo verifies that statement summary
// KeyspaceName/KeyspaceID, slow log # Keyspace_name/# Keyspace_ID,
// ServerInfo.Keyspace, and keyspace-parameterized Starter username policy are
// resolved from each tenant's Storage/Domain rather than global config.
func TestR1KeyspaceObservabilityAndServerInfo(t *testing.T) {
	enableMultiKSConfigForTest(t)
	config.UpdateGlobal(func(conf *config.Config) {
		conf.KeyspaceName = "unrelated_global_ks"
		conf.Instance.SlowThreshold = 0
	})

	slowBuf := &lockedSlowLogBuffer{}
	origSlowLogger := logutil.SlowQueryLogger
	logutil.SlowQueryLogger = zap.New(zapcore.NewCore(
		zapcore.NewConsoleEncoder(zapcore.EncoderConfig{
			TimeKey:          "t",
			MessageKey:       "m",
			ConsoleSeparator: "\n",
			EncodeTime: func(ts time.Time, enc zapcore.PrimitiveArrayEncoder) {
				enc.AppendString("# Time: " + ts.Format(logutil.SlowLogTimeFormat))
			},
		}),
		slowBuf,
		zapcore.WarnLevel,
	))
	t.Cleanup(func() {
		logutil.SlowQueryLogger = origSlowLogger
	})

	ctx := context.Background()
	ksIDs := map[string]uint32{
		"ks_alpha": 101,
		"ks_beta":  102,
	}

	pod := multiks.NewPodRuntime(
		multiks.Config{
			IdleTimeout: time.Hour,
			MaxActive:   8,
			RunDDL:      true,
			LazyDDL:     true,
		},
		multiks.WithHydrateFunc(func(hCtx context.Context, ks string) (kv.Storage, *domain.Domain, error) {
			st, err := mockstore.NewMockStore(
				mockstore.WithStoreType(mockStoreTypeForKeyspaceTest()),
				mockstore.WithPath(t.TempDir()),
				mockstore.WithCurrentKeyspaceMeta(&keyspacepb.KeyspaceMeta{
					Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: ksIDs[ks]},
					Name:     ks,
					State:    keyspacepb.KeyspaceState_ENABLED,
				}),
			)
			if err != nil {
				return nil, nil, err
			}
			dom, err := session.BootstrapThinKeyspaceSessionWithLazyDDL(hCtx, st, true, true)
			if err != nil {
				_ = st.Close()
				return nil, nil, err
			}
			return st, dom, nil
		}),
	)
	defer pod.Close()

	hAlpha, err := pod.Manager().Acquire(ctx, "ks_alpha")
	require.NoError(t, err)
	defer hAlpha.Release()
	hBeta, err := pod.Manager().Acquire(ctx, "ks_beta")
	require.NoError(t, err)
	defer hBeta.Release()

	// 1. Explicit Store keyspace helpers.
	require.Equal(t, "", kv.StoreKeyspaceName(nil))
	nilName, nilID := kv.StoreKeyspaceInfo(nil)
	require.Equal(t, "", nilName)
	require.Equal(t, uint32(0), nilID)
	require.Nil(t, kv.StoreKeyspaceBytes(nil))

	alphaName, alphaID := kv.StoreKeyspaceInfo(hAlpha.Store())
	require.Equal(t, "ks_alpha", alphaName)
	require.Equal(t, uint32(101), alphaID)
	require.Equal(t, []byte("ks_alpha"), kv.StoreKeyspaceBytes(hAlpha.Store()))

	betaName, betaID := kv.StoreKeyspaceInfo(hBeta.Store())
	require.Equal(t, "ks_beta", betaName)
	require.Equal(t, uint32(102), betaID)
	require.Equal(t, []byte("ks_beta"), kv.StoreKeyspaceBytes(hBeta.Store()))

	// 2. ServerInfo.Keyspace per tenant InfoSyncer (and empty on pod-shared InfoSyncer).
	require.Equal(t, "ks_alpha", hAlpha.Domain().InfoSyncer().ServerInfoSyncer().GetLocalServerInfo().Keyspace)
	require.Equal(t, "ks_beta", hBeta.Domain().InfoSyncer().ServerInfoSyncer().GetLocalServerInfo().Keyspace)
	if podIS, err := infosync.GetInfoSyncerByKeyspace(""); err == nil {
		require.Equal(t, "", podIS.ServerInfoSyncer().GetLocalServerInfo().Keyspace)
	}

	// 3. StmtSummary KeyspaceName/KeyspaceID and SlowLog # Keyspace_name/# Keyspace_ID.
	rootIdentity := auth.UserIdentity{Username: "root", Hostname: "%"}
	seAlpha, err := session.CreateSession(hAlpha.Store())
	require.NoError(t, err)
	defer seAlpha.Close()
	require.NoError(t, seAlpha.Auth(&rootIdentity, nil, nil, nil))
	seBeta, err := session.CreateSession(hBeta.Store())
	require.NoError(t, err)
	defer seBeta.Close()
	require.NoError(t, seBeta.Auth(&rootIdentity, nil, nil, nil))

	require.Equal(t, "alpha_r1_probe", mustQuerySingleString(ctx, t, seAlpha, "SELECT 'alpha_r1_probe'"))
	require.Equal(t, "beta_r1_probe", mustQuerySingleString(ctx, t, seBeta, "SELECT 'beta_r1_probe'"))

	require.NotNil(t, seAlpha.GetSessionVars().CacheStmtExecInfo)
	require.Equal(t, "ks_alpha", seAlpha.GetSessionVars().CacheStmtExecInfo.KeyspaceName)
	require.Equal(t, uint32(101), seAlpha.GetSessionVars().CacheStmtExecInfo.KeyspaceID)

	require.NotNil(t, seBeta.GetSessionVars().CacheStmtExecInfo)
	require.Equal(t, "ks_beta", seBeta.GetSessionVars().CacheStmtExecInfo.KeyspaceName)
	require.Equal(t, uint32(102), seBeta.GetSessionVars().CacheStmtExecInfo.KeyspaceID)

	slowText := slowBuf.String()
	require.Contains(t, slowText, "# Keyspace_name: ks_alpha\n# Keyspace_ID: 101")
	require.Contains(t, slowText, "# Keyspace_name: ks_beta\n# Keyspace_ID: 102")

	// 4. Starter username policy isolation on SQL user management.
	if kerneltype.IsNextGen() {
		origMode := deploymode.Get()
		t.Cleanup(func() {
			require.NoError(t, deploymode.Set(origMode))
		})
		require.NoError(t, deploymode.Set(deploymode.Starter))

		require.Error(t, execSQLErr(ctx, seAlpha, "CREATE USER 'ks_beta.only'@'%'"))
		mustExecSQL(ctx, t, seAlpha, "CREATE USER 'ks_alpha.only'@'%'")
		mustExecSQL(ctx, t, seBeta, "CREATE USER 'ks_beta.only'@'%'")
		require.Empty(t, keyspace.GetUsernamePolicyForKeyspace("ks_alpha").ValidateUsername("ks_alpha.only"))
		require.Error(t, keyspace.GetUsernamePolicyForKeyspace("ks_alpha").ValidateUsername("ks_beta.only"))
	}
}

func mustQueryAllRowsStrings(ctx context.Context, t *testing.T, se sessionapi.Session, sql string) [][]string {
	t.Helper()
	rs, err := se.Execute(ctx, sql)
	require.NoError(t, err, "SQL failed: %s", sql)
	require.Len(t, rs, 1)
	defer func() { _ = rs[0].Close() }()
	fields := rs[0].Fields()
	rows, err := sqlexec.DrainRecordSet(ctx, rs[0], 32)
	require.NoError(t, err)
	out := make([][]string, 0, len(rows))
	for _, r := range rows {
		cols := make([]string, len(fields))
		for i := range fields {
			d := r.GetDatum(i, &fields[i].Column.FieldType)
			if d.IsNull() {
				cols[i] = "<nil>"
				continue
			}
			s, err := d.ToString()
			require.NoError(t, err)
			cols[i] = s
		}
		out = append(out, cols)
	}
	return out
}

// TestR2DiagnosticTableIsolationAndImportIntoGuardrail verifies dual-tenant
// isolation on process-wide diagnostic tables (STATEMENTS_SUMMARY* v1/v2,
// SLOW_QUERY, DEADLOCKS, TRX_SUMMARY) and fail-fast IMPORT INTO rejection in
// Thin Multi-Keyspace Pool mode.
func TestR2DiagnosticTableIsolationAndImportIntoGuardrail(t *testing.T) {
	enableMultiKSConfigForTest(t)
	origCfg := *config.GetGlobalConfig()
	t.Cleanup(func() {
		cfg := origCfg
		config.StoreGlobalConfig(&cfg)
	})

	slowBuf := &lockedSlowLogBuffer{}
	origSlowLogger := logutil.SlowQueryLogger
	logutil.SlowQueryLogger = zap.New(zapcore.NewCore(
		zapcore.NewConsoleEncoder(zapcore.EncoderConfig{
			TimeKey:          "t",
			MessageKey:       "m",
			ConsoleSeparator: "\n",
			EncodeTime: func(ts time.Time, enc zapcore.PrimitiveArrayEncoder) {
				enc.AppendString("# Time: " + ts.Format(logutil.SlowLogTimeFormat))
			},
		}),
		slowBuf,
		zapcore.WarnLevel,
	))
	t.Cleanup(func() {
		logutil.SlowQueryLogger = origSlowLogger
	})
	config.UpdateGlobal(func(conf *config.Config) {
		conf.Instance.SlowThreshold = 0
	})

	ctx := context.Background()
	ksIDs := map[string]uint32{
		"ks_alpha": 601,
		"ks_beta":  602,
	}

	newTestPod := func() *multiks.PodRuntime {
		return multiks.NewPodRuntime(
			multiks.Config{
				IdleTimeout: time.Hour,
				MaxActive:   8,
				RunDDL:      true,
				LazyDDL:     true,
			},
			multiks.WithHydrateFunc(func(hCtx context.Context, ks string) (kv.Storage, *domain.Domain, error) {
				st, err := mockstore.NewMockStore(
					mockstore.WithStoreType(mockStoreTypeForKeyspaceTest()),
					mockstore.WithPath(t.TempDir()),
					mockstore.WithCurrentKeyspaceMeta(&keyspacepb.KeyspaceMeta{
						Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: ksIDs[ks]},
						Name:     ks,
						State:    keyspacepb.KeyspaceState_ENABLED,
					}),
				)
				if err != nil {
					return nil, nil, err
				}
				dom, err := session.BootstrapThinKeyspaceSessionWithLazyDDL(hCtx, st, true, true)
				if err != nil {
					_ = st.Close()
					return nil, nil, err
				}
				return st, dom, nil
			}),
		)
	}

	t.Run("v1_slow_query_deadlocks_trx_summary_import_into", func(t *testing.T) {
		pod := newTestPod()
		defer pod.Close()

		hAlpha, err := pod.Manager().Acquire(ctx, "ks_alpha")
		require.NoError(t, err)
		defer hAlpha.Release()
		hBeta, err := pod.Manager().Acquire(ctx, "ks_beta")
		require.NoError(t, err)
		defer hBeta.Release()

		rootIdentity := auth.UserIdentity{Username: "root", Hostname: "%"}
		seAlpha, err := session.CreateSession(hAlpha.Store())
		require.NoError(t, err)
		defer seAlpha.Close()
		require.NoError(t, seAlpha.Auth(&rootIdentity, nil, nil, nil))
		require.True(t, seAlpha.GetSessionVars().InMultiKSThinMode)

		seBeta, err := session.CreateSession(hBeta.Store())
		require.NoError(t, err)
		defer seBeta.Close()
		require.NoError(t, seBeta.Auth(&rootIdentity, nil, nil, nil))
		require.True(t, seBeta.GetSessionVars().InMultiKSThinMode)

		mustExecSQL(ctx, t, seAlpha, "CREATE DATABASE r2_db")
		mustExecSQL(ctx, t, seAlpha, "CREATE TABLE r2_db.t (id INT PRIMARY KEY, v VARCHAR(32))")
		mustExecSQL(ctx, t, seBeta, "CREATE DATABASE r2_db")
		mustExecSQL(ctx, t, seBeta, "CREATE TABLE r2_db.t (id INT PRIMARY KEY, v VARCHAR(32))")

		// 1. STATEMENTS_SUMMARY* (v1 in-memory + eviction isolation).
		require.NoError(t, stmtsummary.StmtSummaryByDigestMap.SetMaxStmtCount(3))
		t.Cleanup(func() {
			_ = stmtsummary.StmtSummaryByDigestMap.SetMaxStmtCount(3000)
			stmtsummary.StmtSummaryByDigestMap.Clear()
		})
		stmtsummary.StmtSummaryByDigestMap.Clear()

		mustExecSQL(ctx, t, seAlpha, "SELECT 'alpha_evict_1'")
		mustExecSQL(ctx, t, seAlpha, "SELECT * FROM r2_db.t WHERE id = 1")
		mustExecSQL(ctx, t, seAlpha, "SELECT COUNT(*) FROM r2_db.t")
		mustExecSQL(ctx, t, seAlpha, "SELECT MAX(id) FROM r2_db.t") // evicts alpha_evict_1 (ks_alpha)
		mustExecSQL(ctx, t, seBeta, "SELECT 'beta_only_probe'")    // evicts ks_alpha WHERE id = 1

		// Query from seBeta first so ks_beta's entry stays un-evicted; every evicted digest belongs to ks_alpha.
		require.Empty(t, mustQueryAllRowsStrings(ctx, t, seBeta, "SELECT * FROM INFORMATION_SCHEMA.STATEMENTS_SUMMARY_EVICTED"))
		require.Empty(t, mustQueryAllRowsStrings(ctx, t, seBeta, "SELECT * FROM INFORMATION_SCHEMA.CLUSTER_STATEMENTS_SUMMARY_EVICTED"))
		require.NotEmpty(t, mustQueryAllRowsStrings(ctx, t, seAlpha, "SELECT * FROM INFORMATION_SCHEMA.STATEMENTS_SUMMARY_EVICTED"))

		betaSumRows := mustQueryAllRowsStrings(ctx, t, seBeta, "SELECT QUERY_SAMPLE_TEXT FROM INFORMATION_SCHEMA.STATEMENTS_SUMMARY")
		for _, r := range betaSumRows {
			require.NotContains(t, r[0], "alpha_evict")
			require.NotContains(t, r[0], "r2_db")
		}
		alphaSumRows := mustQueryAllRowsStrings(ctx, t, seAlpha, "SELECT QUERY_SAMPLE_TEXT FROM INFORMATION_SCHEMA.STATEMENTS_SUMMARY")
		for _, r := range alphaSumRows {
			require.NotContains(t, r[0], "beta_only_probe")
		}

		// 2. SLOW_QUERY isolation (tenant-scoped slow logs + fail-closed on unscoped blocks).
		mustExecSQL(ctx, t, seAlpha, "SELECT 'slow_alpha_secret'")
		mustExecSQL(ctx, t, seBeta, "SELECT 'slow_beta_secret'")
		slowFile := filepath.Join(t.TempDir(), "tidb-slow.log")
		unscopedBlock := "# Time: 2026-01-01T00:00:00.000000Z\n# Query_time: 1.0\nselect 'unscoped_secret';\n"
		require.NoError(t, os.WriteFile(slowFile, []byte(slowBuf.String()+unscopedBlock), 0o600))

		seAlpha.GetSessionVars().SlowQueryFile = slowFile
		seBeta.GetSessionVars().SlowQueryFile = slowFile

		alphaSlowRows := mustQueryAllRowsStrings(ctx, t, seAlpha, "SELECT Query FROM INFORMATION_SCHEMA.SLOW_QUERY ORDER BY Time DESC LIMIT 5")
		require.NotEmpty(t, alphaSlowRows)
		for _, r := range alphaSlowRows {
			require.NotContains(t, r[0], "slow_beta_secret")
			require.NotContains(t, r[0], "unscoped_secret")
		}
		betaSlowRows := mustQueryAllRowsStrings(ctx, t, seBeta, "SELECT Query FROM INFORMATION_SCHEMA.SLOW_QUERY")
		require.NotEmpty(t, betaSlowRows)
		for _, r := range betaSlowRows {
			require.NotContains(t, r[0], "slow_alpha_secret")
			require.NotContains(t, r[0], "unscoped_secret")
		}

		// 3. DEADLOCKS isolation.
		deadlockhistory.GlobalDeadlockHistory.Clear()
		deadlockhistory.GlobalDeadlockHistory.Resize(10)
		t.Cleanup(func() {
			deadlockhistory.GlobalDeadlockHistory.Clear()
			deadlockhistory.GlobalDeadlockHistory.Resize(0)
		})
		deadlockhistory.GlobalDeadlockHistory.Push(&deadlockhistory.DeadlockRecord{
			OccurTime:    time.Now(),
			KeyspaceName: "ks_alpha",
			WaitChain:    []deadlockhistory.WaitChainItem{{TryLockTxn: 111, TxnHoldingLock: 112}},
		})
		deadlockhistory.GlobalDeadlockHistory.Push(&deadlockhistory.DeadlockRecord{
			OccurTime:    time.Now(),
			KeyspaceName: "ks_beta",
			WaitChain:    []deadlockhistory.WaitChainItem{{TryLockTxn: 221, TxnHoldingLock: 222}},
		})
		alphaDL := mustQueryAllRowsStrings(ctx, t, seAlpha, "SELECT TRY_LOCK_TRX_ID FROM INFORMATION_SCHEMA.DEADLOCKS")
		require.Equal(t, [][]string{{"111"}}, alphaDL)
		betaDL := mustQueryAllRowsStrings(ctx, t, seBeta, "SELECT TRY_LOCK_TRX_ID FROM INFORMATION_SCHEMA.DEADLOCKS")
		require.Equal(t, [][]string{{"221"}}, betaDL)

		// 4. TRX_SUMMARY isolation across multiple transactions (resetTxnInfo / changeToInvalid).
		txninfo.Recorder.Clean()
		txninfo.Recorder.ResizeSummaries(16)
		txninfo.Recorder.SetMinDuration(0)
		t.Cleanup(func() {
			txninfo.Recorder.Clean()
			txninfo.Recorder.ResizeSummaries(0)
			txninfo.Recorder.SetMinDuration(time.Second)
		})

		mustExecSQL(ctx, t, seAlpha, "BEGIN")
		mustExecSQL(ctx, t, seAlpha, "INSERT INTO r2_db.t VALUES (1, 'a1')")
		mustExecSQL(ctx, t, seAlpha, "COMMIT")
		mustExecSQL(ctx, t, seAlpha, "BEGIN")
		mustExecSQL(ctx, t, seAlpha, "INSERT INTO r2_db.t VALUES (2, 'a2')")
		mustExecSQL(ctx, t, seAlpha, "DELETE FROM r2_db.t WHERE id = 2")
		mustExecSQL(ctx, t, seAlpha, "COMMIT")

		mustExecSQL(ctx, t, seBeta, "BEGIN")
		mustExecSQL(ctx, t, seBeta, "INSERT INTO r2_db.t VALUES (1, 'b1')")
		mustExecSQL(ctx, t, seBeta, "COMMIT")

		alphaTrxSum := mustQueryAllRowsStrings(ctx, t, seAlpha, "SELECT DIGEST, ALL_SQL_DIGESTS FROM INFORMATION_SCHEMA.TRX_SUMMARY")
		betaTrxSum := mustQueryAllRowsStrings(ctx, t, seBeta, "SELECT DIGEST, ALL_SQL_DIGESTS FROM INFORMATION_SCHEMA.TRX_SUMMARY")

		alphaDigests := make(map[string]bool, len(alphaTrxSum))
		for _, r := range alphaTrxSum {
			alphaDigests[r[0]] = true
		}
		betaDigests := make(map[string]bool, len(betaTrxSum))
		for _, r := range betaTrxSum {
			betaDigests[r[0]] = true
		}
		// Identify ks_alpha's unique 4-stmt txn (BEGIN, INSERT, DELETE, COMMIT) and the
		// shared 3-stmt txn digest present in both ks_alpha and ks_beta.
		var alphaUnique4Stmt string
		var shared3Stmt string
		for d := range alphaDigests {
			if betaDigests[d] {
				shared3Stmt = d
			} else if len(alphaTrxSum) >= 2 {
				// Find the 4-stmt entry in alphaTrxSum.
				for _, r := range alphaTrxSum {
					if r[0] == d && strings.Count(r[1], ",") == 3 {
						alphaUnique4Stmt = d
					}
				}
			}
		}
		require.NotEmpty(t, shared3Stmt, "identical 3-stmt txn digest must appear independently in both ks_alpha and ks_beta")
		require.NotEmpty(t, alphaUnique4Stmt, "ks_alpha 4-stmt txn digest must appear in ks_alpha TRX_SUMMARY")
		require.False(t, betaDigests[alphaUnique4Stmt], "ks_alpha 4-stmt txn must never leak into ks_beta TRX_SUMMARY")

		// Verify the global recorder holds two distinct entries for the shared digest (zero LRU key collision).
		sharedCount := 0
		for _, r := range txninfo.Recorder.DumpTrxSummary() {
			if r[0].GetString() == shared3Stmt {
				sharedCount++
			}
		}
		require.Equal(t, 2, sharedCount)

		// 5. IMPORT INTO & CANCEL IMPORT JOB fail-fast guardrail in Thin Pool mode.
		impErr := execSQLErr(ctx, seAlpha, "IMPORT INTO r2_db.t FROM 's3://bucket/nonexistent.csv'")
		require.Error(t, impErr)
		require.Contains(t, impErr.Error(), "multi-keyspace thin pool mode")
		require.Equal(t, "0", mustQuerySingleString(ctx, t, seAlpha, "SELECT COUNT(*) FROM mysql.tidb_import_jobs"))

		cancelErr := execSQLErr(ctx, seAlpha, "CANCEL IMPORT JOB 1")
		require.Error(t, cancelErr)
		require.Contains(t, cancelErr.Error(), "multi-keyspace thin pool mode")
	})

	t.Run("v2_persistent_stmt_summary", func(t *testing.T) {
		v2Dir := t.TempDir()
		v2LogPath := filepath.Join(v2Dir, "tidb-statements.log")
		prevV2 := stmtsummaryv2.GlobalStmtSummary
		config.UpdateGlobal(func(conf *config.Config) {
			conf.Instance.StmtSummaryEnablePersistent = true
			conf.Instance.StmtSummaryFilename = v2LogPath
		})
		require.NoError(t, stmtsummaryv2.Setup(&stmtsummaryv2.Config{
			Filename:       v2LogPath,
			FileMaxSize:    10,
			FileMaxDays:    1,
			FileMaxBackups: 1,
		}))
		require.NoError(t, stmtsummaryv2.SetMaxStmtCount(3))

		pod := newTestPod()
		t.Cleanup(func() {
			pod.Close()
			if stmtsummaryv2.GlobalStmtSummary != nil && stmtsummaryv2.GlobalStmtSummary != prevV2 {
				stmtsummaryv2.GlobalStmtSummary.Close()
			}
			stmtsummaryv2.GlobalStmtSummary = prevV2
			config.UpdateGlobal(func(conf *config.Config) {
				conf.Instance.StmtSummaryEnablePersistent = false
			})
		})

		hAlpha, err := pod.Manager().Acquire(ctx, "ks_alpha")
		require.NoError(t, err)
		defer hAlpha.Release()
		hBeta, err := pod.Manager().Acquire(ctx, "ks_beta")
		require.NoError(t, err)
		defer hBeta.Release()

		rootIdentity := auth.UserIdentity{Username: "root", Hostname: "%"}
		seAlpha, err := session.CreateSession(hAlpha.Store())
		require.NoError(t, err)
		defer seAlpha.Close()
		require.NoError(t, seAlpha.Auth(&rootIdentity, nil, nil, nil))
		seBeta, err := session.CreateSession(hBeta.Store())
		require.NoError(t, err)
		defer seBeta.Close()
		require.NoError(t, seBeta.Auth(&rootIdentity, nil, nil, nil))

		mustExecSQL(ctx, t, seAlpha, "CREATE DATABASE r2_v2_db")
		mustExecSQL(ctx, t, seAlpha, "CREATE TABLE r2_v2_db.t (id INT PRIMARY KEY)")
		mustExecSQL(ctx, t, seBeta, "CREATE DATABASE r2_v2_db")
		mustExecSQL(ctx, t, seBeta, "CREATE TABLE r2_v2_db.t (id INT PRIMARY KEY)")
		stmtsummaryv2.GlobalStmtSummary.Clear()

		mustExecSQL(ctx, t, seAlpha, "SELECT 'v2_alpha_1'")
		mustExecSQL(ctx, t, seAlpha, "SELECT * FROM r2_v2_db.t WHERE id = 1")
		mustExecSQL(ctx, t, seAlpha, "SELECT COUNT(*) FROM r2_v2_db.t")
		mustExecSQL(ctx, t, seAlpha, "SELECT MAX(id) FROM r2_v2_db.t") // evicts v2_alpha_1 (ks_alpha)
		mustExecSQL(ctx, t, seBeta, "SELECT 'v2_beta_only'")          // evicts ks_alpha WHERE id = 1

		require.Empty(t, mustQueryAllRowsStrings(ctx, t, seBeta, "SELECT * FROM INFORMATION_SCHEMA.STATEMENTS_SUMMARY_EVICTED"))
		require.NotEmpty(t, mustQueryAllRowsStrings(ctx, t, seAlpha, "SELECT * FROM INFORMATION_SCHEMA.STATEMENTS_SUMMARY_EVICTED"))

		betaV2Mem := mustQueryAllRowsStrings(ctx, t, seBeta, "SELECT QUERY_SAMPLE_TEXT FROM INFORMATION_SCHEMA.STATEMENTS_SUMMARY")
		require.NotEmpty(t, betaV2Mem)
		for _, r := range betaV2Mem {
			require.NotContains(t, r[0], "v2_alpha")
			require.NotContains(t, r[0], "r2_v2_db")
		}

		// Rotate window to disk and verify HISTORY isolates both normal & evicted aggregate rows.
		stmtsummaryv2.GlobalStmtSummary.Close()
		betaV2Hist := mustQueryAllRowsStrings(ctx, t, seBeta, "SELECT QUERY_SAMPLE_TEXT FROM INFORMATION_SCHEMA.STATEMENTS_SUMMARY_HISTORY")
		require.NotEmpty(t, betaV2Hist)
		for _, r := range betaV2Hist {
			require.NotContains(t, r[0], "v2_alpha")
			require.NotContains(t, r[0], "r2_v2_db")
		}

		alphaV2Hist := mustQueryAllRowsStrings(ctx, t, seAlpha, "SELECT QUERY_SAMPLE_TEXT FROM INFORMATION_SCHEMA.STATEMENTS_SUMMARY_HISTORY")
		require.GreaterOrEqual(t, len(alphaV2Hist), 2)
		for _, r := range alphaV2Hist {
			require.NotContains(t, r[0], "v2_beta_only")
		}
	})
}
