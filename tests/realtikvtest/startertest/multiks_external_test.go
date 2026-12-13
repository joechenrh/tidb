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

package startertest

import (
	"bytes"
	"context"
	"crypto/sha1"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	mysql "github.com/go-sql-driver/mysql"
	pb "github.com/pingcap/kvproto/pkg/externalworkloadpb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

const (
	envMultiKSPDAddr      = "TIDB_STARTER_MULTIKS_PD_ADDR"
	envMultiKSTiDBBin     = "TIDB_STARTER_MULTIKS_TIDB_BIN"
	envMultiKSKeyspaces   = "TIDB_STARTER_MULTIKS_KEYSPACES"
	envMultiKSWorkerURL   = "TIDB_STARTER_MULTIKS_WORKER_URL"
	envMultiKSPDStatusURL = "TIDB_STARTER_MULTIKS_PD_STATUS_URL"

	multiKSTestPoolName = "starter-test-pool"
)

type multiKSEnv struct {
	pdAddr      string
	pdStatusURL string
	tidbBin     string
	workerURL   string
	keyspaces   []string
}

type multiKSStatusSnapshot struct {
	ActiveKeyspaces   int                    `json:"active_keyspaces"`
	WarmIdleKeyspaces int                    `json:"warm_idle_keyspaces"`
	TotalHydrated     int                    `json:"total_hydrated"`
	MaxActive         int                    `json:"max_active"`
	IdleTimeout       string                 `json:"idle_timeout"`
	SharedTransport   bool                   `json:"shared_transport"`
	TotalHydrations   int64                  `json:"total_hydrations"`
	TotalEvictions    int64                  `json:"total_evictions"`
	Runtimes          []multiKSRuntimeStatus `json:"runtimes"`
}

type multiKSRuntimeStatus struct {
	Keyspace    string `json:"keyspace"`
	State       string `json:"state"`
	DDLState    string `json:"ddl_state"`
	ActiveConns int64  `json:"active_conns"`
}

type recordedExtWorkloadCall struct {
	method       string
	keyspaceName string
	keyspaceID   uint32
	tidbPool     string
	tableID      int64
	ttlJobEnable bool
}

type mockExternalWorkloadController struct {
	pb.UnimplementedExternalWorkloadControllerServer

	mu    sync.Mutex
	calls []recordedExtWorkloadCall
}

func (s *mockExternalWorkloadController) record(method string, hdr *pb.RequestHeader, tableID int64, ttlEnable bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, recordedExtWorkloadCall{
		method:       method,
		keyspaceName: hdr.GetKeyspaceName(),
		keyspaceID:   hdr.GetKeyspaceId(),
		tidbPool:     hdr.GetTidbPool(),
		tableID:      tableID,
		ttlJobEnable: ttlEnable,
	})
}

func (s *mockExternalWorkloadController) snapshotCalls() []recordedExtWorkloadCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]recordedExtWorkloadCall, len(s.calls))
	copy(out, s.calls)
	return out
}

func (s *mockExternalWorkloadController) Ping(_ context.Context, _ *pb.PingRequest) (*pb.Response, error) {
	s.record("Ping", nil, 0, false)
	return &pb.Response{}, nil
}

func (s *mockExternalWorkloadController) RegisterGCV2(_ context.Context, req *pb.RegisterGCV2Request) (*pb.Response, error) {
	s.record("RegisterGCV2", req.GetHeader(), 0, false)
	return &pb.Response{}, nil
}

func (s *mockExternalWorkloadController) RecycleGCV2(_ context.Context, req *pb.RecycleGCV2Request) (*pb.Response, error) {
	s.record("RecycleGCV2", req.GetHeader(), 0, false)
	return &pb.Response{}, nil
}

func (s *mockExternalWorkloadController) UpdateGCLifeTime(_ context.Context, req *pb.UpdateGCLifeTimeRequest) (*pb.Response, error) {
	s.record("UpdateGCLifeTime", req.GetHeader(), 0, false)
	return &pb.Response{}, nil
}

func (s *mockExternalWorkloadController) RegisterTTLTask(_ context.Context, req *pb.RegisterTTLTaskRequest) (*pb.Response, error) {
	s.record("RegisterTTLTask", req.GetHeader(), req.GetTableId(), req.GetTtlJobEnable())
	return &pb.Response{}, nil
}

func (s *mockExternalWorkloadController) DeleteTTLTableInfo(_ context.Context, req *pb.DeleteTTLTableInfoRequest) (*pb.Response, error) {
	s.record("DeleteTTLTableInfo", req.GetHeader(), req.GetTableId(), false)
	return &pb.Response{}, nil
}

func (s *mockExternalWorkloadController) RecycleTTLTask(_ context.Context, req *pb.RecycleTTLTaskRequest) (*pb.Response, error) {
	s.record("RecycleTTLTask", req.GetHeader(), 0, false)
	return &pb.Response{}, nil
}

func (s *mockExternalWorkloadController) UpdateTTLJobEnable(_ context.Context, req *pb.UpdateTTLJobEnableRequest) (*pb.Response, error) {
	s.record("UpdateTTLJobEnable", req.GetHeader(), 0, req.GetTtlJobEnable())
	return &pb.Response{}, nil
}

func (s *mockExternalWorkloadController) RegisterAutoAnalyze(_ context.Context, req *pb.RegisterAutoAnalyzeRequest) (*pb.Response, error) {
	s.record("RegisterAutoAnalyze", req.GetHeader(), 0, false)
	return &pb.Response{}, nil
}

func (s *mockExternalWorkloadController) RecycleAutoAnalyze(_ context.Context, req *pb.RecycleAutoAnalyzeRequest) (*pb.Response, error) {
	s.record("RecycleAutoAnalyze", req.GetHeader(), 0, false)
	return &pb.Response{}, nil
}

func TestExternalStarterMultiKS(t *testing.T) {
	env := requireMultiKSEnv(t)
	ksA, ksB, ksC := env.keyspaces[0], env.keyspaces[1], env.keyspaces[2]

	// Scenario 1: Starter-only gate rejects non-starter deploy-mode.
	t.Run("1_starter_only_gate", func(t *testing.T) {
		tmpDir := t.TempDir()
		cfgPath := filepath.Join(tmpDir, "premium-multiks.toml")
		logPath := filepath.Join(tmpDir, "tidb.log")
		err := os.WriteFile(cfgPath, []byte("deploy-mode = \"premium\"\n[multi-keyspace]\nenabled = true\n"), 0o600)
		require.NoError(t, err)

		sqlPort := reserveFreePort(t)
		statusPort := reserveFreePort(t)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		cmd := exec.CommandContext(ctx, env.tidbBin,
			"-P", strconv.Itoa(sqlPort),
			"-status", strconv.Itoa(statusPort),
			"-host", "127.0.0.1",
			"-store", "tikv",
			"-path", env.pdAddr,
			"-config", cfgPath,
			"-log-file", logPath,
		)
		out, runErr := cmd.CombinedOutput()
		require.Error(t, runErr, "premium deploy-mode with multi-keyspace must fail to start; output=%s", string(out))
		logData, _ := os.ReadFile(logPath)
		combined := string(out) + "\n" + string(logData)
		require.Contains(t, combined, "multi-keyspace can only be configured when deploy-mode is starter")
	})

	// Scenario 2: Start mock ExternalWorkloadControllerServer + Starter multi-keyspace tidb-server.
	controller, grpcAddr := startMockExtWorkloadController(t)
	sqlAddr, statusURL, tidbPID := startStarterMultiKSServer(t, env, grpcAddr)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	// Scenario 3: Multi-keyspace MySQL TCP routing & Starter username policy.
	t.Run("2_mysql_routing_and_username_policy", func(t *testing.T) {
		dbA := openMultiKSDB(t, sqlAddr, ksA+".root", "")
		dbB := openMultiKSDB(t, sqlAddr, ksB+".root", "")

		require.Equal(t, ksA, queryString(ctx, t, dbA, "SELECT KEYSPACE_NAME FROM INFORMATION_SCHEMA.KEYSPACE_META"))
		require.Equal(t, ksB, queryString(ctx, t, dbB, "SELECT KEYSPACE_NAME FROM INFORMATION_SCHEMA.KEYSPACE_META"))

		// connect_attrs keyspace=<ks> routing with bare user.
		gotKS, err := execMySQLQueryWithAttrs(ctx, sqlAddr, "root", "", map[string]string{"keyspace": ksA},
			"SELECT KEYSPACE_NAME FROM INFORMATION_SCHEMA.KEYSPACE_META")
		require.NoError(t, err)
		require.Equal(t, ksA, gotKS)

		// Bare user without keyspace or connect_attrs must fail.
		bareDB := openMultiKSDB(t, sqlAddr, "root", "")
		requireErrorContains(t, bareDB.PingContext(ctx), "keyspace is required in multi-keyspace mode")

		// Starter username policy enforcement and cross-connection propagation via shared etcd watch.
		prefixErr := fmt.Sprintf("User name must start with `%s.`", ksA)
		requireErrorContains(t, execSQL(ctx, dbA, "CREATE USER IF NOT EXISTS 'bare_user'@'%' IDENTIFIED BY 'app_pwd_1'"), prefixErr)

		appUser := ksA + ".appuser"
		require.NoError(t, execSQL(ctx, dbA, fmt.Sprintf("DROP USER IF EXISTS %s@'%%'", quoteSQLIdentifier(appUser))))
		require.NoError(t, execSQL(ctx, dbA, fmt.Sprintf("CREATE USER %s@'%%' IDENTIFIED BY 'app_pwd_1'", quoteSQLIdentifier(appUser))))
		t.Cleanup(func() {
			cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cleanCancel()
			cleanupDB := openMultiKSDB(t, sqlAddr, ksA+".root", "")
			_ = execSQL(cleanCtx, cleanupDB, fmt.Sprintf("DROP USER IF EXISTS %s@'%%'", quoteSQLIdentifier(appUser)))
			_ = cleanupDB.Close()
		})

		require.EventuallyWithT(t, func(collect *assert.CollectT) {
			userDB, openErr := sql.Open("mysql", formatMultiKSDSN(sqlAddr, appUser, "app_pwd_1"))
			if !assert.NoError(collect, openErr) {
				return
			}
			defer userDB.Close()
			var curUser string
			err := userDB.QueryRowContext(ctx, "SELECT CURRENT_USER()").Scan(&curUser)
			assert.NoError(collect, err)
			assert.Equal(collect, appUser+"@%", curUser)
		}, 15*time.Second, 200*time.Millisecond)

		// connect_attrs keyspace=<ksA> with bare "appuser" also resolves to ksA.appuser.
		curUserAttr, err := execMySQLQueryWithAttrs(ctx, sqlAddr, "appuser", "app_pwd_1", map[string]string{"keyspace": ksA},
			"SELECT CURRENT_USER()")
		require.NoError(t, err)
		require.Equal(t, appUser+"@%", curUserAttr)

		// Cross-keyspace mismatch: ks_b.appuser with connect_attrs keyspace=ks_a must fail.
		_, mismatchErr := execMySQLQueryWithAttrs(ctx, sqlAddr, ksB+".appuser", "app_pwd_1", map[string]string{"keyspace": ksA},
			"SELECT 1")
		requireErrorContains(t, mismatchErr, "User name prefix does not match the assigned keyspace")

		require.NoError(t, dbA.Close())
		require.NoError(t, dbB.Close())
	})

	// Scenario 4: Shared RegionCache / TSO / SafeTS / etcd watch & bounded FDs.
	t.Run("3_shared_transport_and_bounded_fds", func(t *testing.T) {
		snap := fetchMultiKSStatus(ctx, t, statusURL)
		require.True(t, snap.SharedTransport, "expected shared_transport=true on /multi-keyspace/status")

		statusCode, metricsBody := getStarterStatusPath(ctx, t, statusURL, "/metrics")
		require.Equal(t, http.StatusOK, statusCode)
		require.NotEmpty(t, metricsBody)

		dbA := openMultiKSDB(t, sqlAddr, ksA+".root", "")
		dbB := openMultiKSDB(t, sqlAddr, ksB+".root", "")
		require.Equal(t, "1", queryString(ctx, t, dbA, "SELECT 1"))
		require.Equal(t, "1", queryString(ctx, t, dbB, "SELECT 1"))

		// Verify SET GLOBAL propagates via shared etcd watch / sysvar cache to fresh connections on ksA, not ksB.
		require.NoError(t, execSQL(ctx, dbA, "SET GLOBAL tidb_opt_fix_control = '44262:ON'"))
		t.Cleanup(func() {
			cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cleanCancel()
			resetDB := openMultiKSDB(t, sqlAddr, ksA+".root", "")
			_ = execSQL(cleanCtx, resetDB, "SET GLOBAL tidb_opt_fix_control = ''")
			_ = resetDB.Close()
		})

		require.EventuallyWithT(t, func(collect *assert.CollectT) {
			freshA, openErr := sql.Open("mysql", formatMultiKSDSN(sqlAddr, ksA+".root", ""))
			if !assert.NoError(collect, openErr) {
				return
			}
			defer freshA.Close()
			var val string
			err := freshA.QueryRowContext(ctx, "SELECT @@SESSION.tidb_opt_fix_control").Scan(&val)
			assert.NoError(collect, err)
			assert.Equal(collect, "44262:ON", val)
		}, 10*time.Second, 200*time.Millisecond)
		require.NotEqual(t, "44262:ON", queryString(ctx, t, dbB, "SELECT @@SESSION.tidb_opt_fix_control"))

		// Process FD count stays O(1) bounded across multiple active keyspaces.
		if fds, fdErr := os.ReadDir(fmt.Sprintf("/proc/%d/fd", tidbPID)); fdErr == nil {
			require.Less(t, len(fds), 512, "expected O(1) bounded file descriptors with shared transport")
		}

		require.NoError(t, dbA.Close())
		require.NoError(t, dbB.Close())
	})

	// Scenario 5: Concurrent DDL/DML isolation across ks_a and ks_b.
	t.Run("4_concurrent_ddl_dml_isolation", func(t *testing.T) {
		dbA := openMultiKSDB(t, sqlAddr, ksA+".root", "")
		dbB := openMultiKSDB(t, sqlAddr, ksB+".root", "")

		var wg sync.WaitGroup
		errCh := make(chan error, 2)
		for _, tc := range []struct {
			ks string
			db *sql.DB
		}{
			{ks: ksA, db: dbA},
			{ks: ksB, db: dbB},
		} {
			wg.Add(1)
			go func(ks string, db *sql.DB) {
				defer wg.Done()
				if err := execSQL(ctx, db, "CREATE DATABASE IF NOT EXISTS e2e_iso"); err != nil {
					errCh <- fmt.Errorf("%s create db: %w", ks, err)
					return
				}
				if err := execSQL(ctx, db, "DROP TABLE IF EXISTS e2e_iso.items"); err != nil {
					errCh <- fmt.Errorf("%s drop table: %w", ks, err)
					return
				}
				if err := execSQL(ctx, db, "CREATE TABLE e2e_iso.items (id INT PRIMARY KEY, tenant VARCHAR(32))"); err != nil {
					errCh <- fmt.Errorf("%s create table: %w", ks, err)
					return
				}
				for i := 1; i <= 5; i++ {
					if err := execSQL(ctx, db, fmt.Sprintf("INSERT INTO e2e_iso.items VALUES (%d, '%s-%d')", i, ks, i)); err != nil {
						errCh <- fmt.Errorf("%s insert %d: %w", ks, i, err)
						return
					}
				}
			}(tc.ks, tc.db)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			require.NoError(t, err)
		}

		require.Equal(t, 5, queryInt(ctx, t, dbA, "SELECT COUNT(*) FROM e2e_iso.items"))
		require.Equal(t, 0, queryInt(ctx, t, dbA, fmt.Sprintf("SELECT COUNT(*) FROM e2e_iso.items WHERE tenant LIKE '%s%%'", ksB)))
		require.Equal(t, ksA+"-1", queryString(ctx, t, dbA, "SELECT tenant FROM e2e_iso.items WHERE id = 1"))

		require.Equal(t, 5, queryInt(ctx, t, dbB, "SELECT COUNT(*) FROM e2e_iso.items"))
		require.Equal(t, 0, queryInt(ctx, t, dbB, fmt.Sprintf("SELECT COUNT(*) FROM e2e_iso.items WHERE tenant LIKE '%s%%'", ksA)))
		require.Equal(t, ksB+"-1", queryString(ctx, t, dbB, "SELECT tenant FROM e2e_iso.items WHERE id = 1"))

		require.NoError(t, dbA.Close())
		require.NoError(t, dbB.Close())
	})

	// Scenario 6: LazyDDL wake/sleep lifecycle on ks_c.
	t.Run("5_lazy_ddl_wake_and_sleep", func(t *testing.T) {
		waitForKeyspaceIdleOrEvicted(ctx, t, statusURL, ksA)
		waitForKeyspaceIdleOrEvicted(ctx, t, statusURL, ksB)

		dbC := openMultiKSDB(t, sqlAddr, ksC+".root", "")
		require.Equal(t, "1", queryString(ctx, t, dbC, "SELECT 1"))

		rt, ok := findRuntimeStatus(fetchMultiKSStatus(ctx, t, statusURL), ksC)
		require.True(t, ok, "expected %s to be hydrated", ksC)
		require.Equal(t, "dormant", rt.DDLState)

		require.NoError(t, execSQL(ctx, dbC, "CREATE DATABASE IF NOT EXISTS e2e_lazy_ddl"))
		require.NoError(t, execSQL(ctx, dbC, "DROP TABLE IF EXISTS e2e_lazy_ddl.t"))
		require.NoError(t, execSQL(ctx, dbC, "CREATE TABLE e2e_lazy_ddl.t (id INT PRIMARY KEY)"))

		rt, ok = findRuntimeStatus(fetchMultiKSStatus(ctx, t, statusURL), ksC)
		require.True(t, ok)
		require.Equal(t, "active", rt.DDLState)

		// Wait past ddl-idle-timeout (1s) for LazyDDL to transition to sleeping.
		require.EventuallyWithT(t, func(collect *assert.CollectT) {
			cur, found := findRuntimeStatus(fetchMultiKSStatus(ctx, t, statusURL), ksC)
			if !assert.True(collect, found) {
				return
			}
			assert.Equal(collect, "sleeping", cur.DDLState)
		}, 10*time.Second, 200*time.Millisecond)

		// Subsequent DDL wakes DDL runtime back to active and succeeds.
		require.NoError(t, execSQL(ctx, dbC, "ALTER TABLE e2e_lazy_ddl.t ADD COLUMN c INT DEFAULT 0"))
		rt, ok = findRuntimeStatus(fetchMultiKSStatus(ctx, t, statusURL), ksC)
		require.True(t, ok)
		require.Equal(t, "active", rt.DDLState)

		require.NoError(t, dbC.Close())
		waitForKeyspaceIdleOrEvicted(ctx, t, statusURL, ksC)
	})

	// Scenario 7: KeyspaceVars, diagnostic table isolation, and IMPORT INTO fail-fast.
	t.Run("6_keyspace_vars_diagnostics_and_import_fail_fast", func(t *testing.T) {
		dbA := openMultiKSDB(t, sqlAddr, ksA+".root", "")
		dbB := openMultiKSDB(t, sqlAddr, ksB+".root", "")

		// Prepare diagnostic tables before toggling super_read_only.
		require.NoError(t, execSQL(ctx, dbA, "CREATE DATABASE IF NOT EXISTS diag_ks_a"))
		require.NoError(t, execSQL(ctx, dbA, "DROP TABLE IF EXISTS diag_ks_a.ss_ks_a"))
		require.NoError(t, execSQL(ctx, dbA, "CREATE TABLE diag_ks_a.ss_ks_a (id INT PRIMARY KEY, v INT)"))
		require.NoError(t, execSQL(ctx, dbA, "INSERT INTO diag_ks_a.ss_ks_a VALUES (1, 10), (2, 20)"))
		require.NoError(t, execSQL(ctx, dbA, "DROP TABLE IF EXISTS diag_ks_a.dl_t"))
		require.NoError(t, execSQL(ctx, dbA, "CREATE TABLE diag_ks_a.dl_t (id INT PRIMARY KEY, v INT)"))
		require.NoError(t, execSQL(ctx, dbA, "INSERT INTO diag_ks_a.dl_t VALUES (1, 10), (2, 20)"))
		require.NoError(t, execSQL(ctx, dbA, "DROP TABLE IF EXISTS diag_ks_a.trx_ks_a_t"))
		require.NoError(t, execSQL(ctx, dbA, "CREATE TABLE diag_ks_a.trx_ks_a_t (id INT PRIMARY KEY, v VARCHAR(32))"))

		// KeyspaceVars isolation: tidb_enable_foreign_key & tidb_super_read_only.
		require.NoError(t, execSQL(ctx, dbA, "SET GLOBAL tidb_enable_foreign_key = OFF"))
		require.NoError(t, execSQL(ctx, dbA, "SET GLOBAL tidb_super_read_only = ON"))
		t.Cleanup(func() {
			cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cleanCancel()
			resetDB := openMultiKSDB(t, sqlAddr, ksA+".root", "")
			_ = execSQL(cleanCtx, resetDB, "SET GLOBAL tidb_super_read_only = OFF")
			_ = execSQL(cleanCtx, resetDB, "SET GLOBAL tidb_enable_foreign_key = ON")
			_ = resetDB.Close()
		})

		require.Equal(t, "0", queryString(ctx, t, dbA, "SELECT @@GLOBAL.tidb_enable_foreign_key"))
		require.Equal(t, "1", queryString(ctx, t, dbB, "SELECT @@GLOBAL.tidb_enable_foreign_key"))
		require.Equal(t, "1", queryString(ctx, t, dbA, "SELECT @@GLOBAL.tidb_super_read_only"))
		require.Equal(t, "0", queryString(ctx, t, dbB, "SELECT @@GLOBAL.tidb_super_read_only"))

		requireErrorContains(t, execSQL(ctx, dbA, "INSERT INTO diag_ks_a.ss_ks_a VALUES (99, 99)"), "read-only")
		require.NoError(t, execSQL(ctx, dbB, "INSERT INTO e2e_iso.items VALUES (99, 'ks_b_writable') ON DUPLICATE KEY UPDATE tenant='ks_b_writable'"))
		require.NoError(t, execSQL(ctx, dbA, "SET GLOBAL tidb_super_read_only = OFF"))

		// 1. STATEMENTS_SUMMARY, STATEMENTS_SUMMARY_HISTORY, STATEMENTS_SUMMARY_EVICTED.
		// Run ksA's burst first so ksA does not evict pre-existing ksB entries from the
		// shared 4-slot LRU after ksB's baseline is captured.
		const evictedSumSQL = "SELECT COALESCE(SUM(EVICTED_COUNT), 0) FROM INFORMATION_SCHEMA.STATEMENTS_SUMMARY_EVICTED"
		evictedBeforeA := queryInt(ctx, t, dbA, evictedSumSQL)

		// Exceed tidb_stmt_summary_max_stmt_count=4 in ksA with distinct SQL digests.
		for _, q := range []string{
			"SELECT COUNT(*) FROM diag_ks_a.ss_ks_a",
			"SELECT MIN(v) FROM diag_ks_a.ss_ks_a",
			"SELECT MAX(v) FROM diag_ks_a.ss_ks_a",
			"SELECT SUM(v) FROM diag_ks_a.ss_ks_a",
			"SELECT AVG(v) FROM diag_ks_a.ss_ks_a",
			"SELECT DISTINCT id FROM diag_ks_a.ss_ks_a",
		} {
			_ = queryString(ctx, t, dbA, q)
		}

		require.GreaterOrEqual(t, queryInt(ctx, t, dbA,
			"SELECT COUNT(*) FROM INFORMATION_SCHEMA.STATEMENTS_SUMMARY WHERE DIGEST_TEXT LIKE '%ss_ks_a%'"), 1)
		require.GreaterOrEqual(t, queryInt(ctx, t, dbA,
			"SELECT COUNT(*) FROM INFORMATION_SCHEMA.STATEMENTS_SUMMARY_HISTORY WHERE DIGEST_TEXT LIKE '%ss_ks_a%'"), 1)
		require.Greater(t, queryInt(ctx, t, dbA, evictedSumSQL), evictedBeforeA)

		evictedBeforeB := queryInt(ctx, t, dbB, evictedSumSQL)
		require.Equal(t, 0, queryInt(ctx, t, dbB,
			"SELECT COUNT(*) FROM INFORMATION_SCHEMA.STATEMENTS_SUMMARY WHERE DIGEST_TEXT LIKE '%ss_ks_a%' OR SCHEMA_NAME = 'diag_ks_a'"))
		require.Equal(t, 0, queryInt(ctx, t, dbB,
			"SELECT COUNT(*) FROM INFORMATION_SCHEMA.STATEMENTS_SUMMARY_HISTORY WHERE DIGEST_TEXT LIKE '%ss_ks_a%' OR SCHEMA_NAME = 'diag_ks_a'"))
		require.Equal(t, evictedBeforeB, queryInt(ctx, t, dbB, evictedSumSQL),
			"ks_b must not observe evicted summary counts from ks_a")

		// 2. SLOW_QUERY isolation (tidb_slow_log_threshold = 20ms).
		require.Equal(t, "2", queryString(ctx, t, dbA, "SELECT COUNT(*) FROM diag_ks_a.ss_ks_a WHERE SLEEP(0.05) = 0"))
		require.EventuallyWithT(t, func(collect *assert.CollectT) {
			var cnt int
			err := dbA.QueryRowContext(ctx,
				"SELECT COUNT(*) FROM INFORMATION_SCHEMA.SLOW_QUERY WHERE Query LIKE '%ss_ks_a%'").Scan(&cnt)
			assert.NoError(collect, err)
			assert.GreaterOrEqual(collect, cnt, 1)
		}, 10*time.Second, 200*time.Millisecond)
		require.Equal(t, 0, queryInt(ctx, t, dbB,
			"SELECT COUNT(*) FROM INFORMATION_SCHEMA.SLOW_QUERY WHERE Query LIKE '%ss_ks_a%'"))

		// 3. DEADLOCKS isolation: two concurrent pessimistic transactions locking rows 1 and 2 in opposite order.
		triggerDeadlock(ctx, t, dbA, "diag_ks_a.dl_t")
		require.GreaterOrEqual(t, queryInt(ctx, t, dbA,
			"SELECT COUNT(*) FROM INFORMATION_SCHEMA.DEADLOCKS WHERE CURRENT_SQL_DIGEST_TEXT LIKE '%dl_t%'"), 1)
		require.Equal(t, 0, queryInt(ctx, t, dbB,
			"SELECT COUNT(*) FROM INFORMATION_SCHEMA.DEADLOCKS"))

		// 4. TRX_SUMMARY isolation (transaction-id-digest-min-duration = 10ms).
		// Keep the transaction to <= 3 distinct digests (BEGIN, INSERT, COMMIT) and
		// query TRX_SUMMARY in ksA immediately so TIDB_DECODE_SQL_DIGESTS resolves
		// trx_ks_a_t before the 4-slot StmtSummary LRU can evict it.
		txnConn, err := dbA.Conn(ctx)
		require.NoError(t, err)
		require.NoError(t, execConnSQL(ctx, txnConn, "BEGIN"))
		require.NoError(t, execConnSQL(ctx, txnConn, "INSERT INTO diag_ks_a.trx_ks_a_t VALUES (1, 'one') ON DUPLICATE KEY UPDATE v='two'"))
		time.Sleep(40 * time.Millisecond)
		require.NoError(t, execConnSQL(ctx, txnConn, "COMMIT"))
		require.NoError(t, txnConn.Close())

		require.GreaterOrEqual(t, queryInt(ctx, t, dbA,
			"SELECT COUNT(*) FROM INFORMATION_SCHEMA.TRX_SUMMARY WHERE TIDB_DECODE_SQL_DIGESTS(ALL_SQL_DIGESTS) LIKE '%trx_ks_a_t%'"), 1)
		trxDigestA := queryString(ctx, t, dbA,
			"SELECT DIGEST FROM INFORMATION_SCHEMA.TRX_SUMMARY WHERE TIDB_DECODE_SQL_DIGESTS(ALL_SQL_DIGESTS) LIKE '%trx_ks_a_t%' LIMIT 1")
		require.NotEmpty(t, trxDigestA)

		var digestMatchCountB int
		require.NoError(t, dbB.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM INFORMATION_SCHEMA.TRX_SUMMARY WHERE DIGEST = ?", trxDigestA).Scan(&digestMatchCountB))
		require.Equal(t, 0, digestMatchCountB)
		require.Equal(t, 0, queryInt(ctx, t, dbB,
			"SELECT COUNT(*) FROM INFORMATION_SCHEMA.TRX_SUMMARY WHERE TIDB_DECODE_SQL_DIGESTS(ALL_SQL_DIGESTS) LIKE '%trx_ks_a_t%'"))

		// 5. IMPORT INTO fail-fast guardrail in multi-keyspace thin pool mode.
		impCtx, impCancel := context.WithTimeout(ctx, 5*time.Second)
		defer impCancel()
		start := time.Now()
		err = execSQL(impCtx, dbA, "IMPORT INTO diag_ks_a.ss_ks_a FROM 's3://bucket/nonexistent.csv'")
		require.Error(t, err)
		require.NotErrorIs(t, err, context.DeadlineExceeded)
		require.Less(t, time.Since(start), 3*time.Second)
		require.Contains(t, err.Error(), "multi-keyspace thin pool mode")

		require.NoError(t, dbA.Close())
		require.NoError(t, dbB.Close())
	})

	// Scenario 8: pkg/extworkload per-tenant gRPC reporting (Ping, RegisterTTLTask, DeleteTTLTableInfo).
	t.Run("7_extworkload_ttl_grpc_reporting", func(t *testing.T) {
		dbA := openMultiKSDB(t, sqlAddr, ksA+".root", "")
		dbB := openMultiKSDB(t, sqlAddr, ksB+".root", "")

		ksIDA := queryUint32(ctx, t, dbA, "SELECT KEYSPACE_ID FROM INFORMATION_SCHEMA.KEYSPACE_META")
		ksIDB := queryUint32(ctx, t, dbB, "SELECT KEYSPACE_ID FROM INFORMATION_SCHEMA.KEYSPACE_META")
		require.NotEqual(t, ksIDA, ksIDB)

		for _, tc := range []struct {
			ks string
			db *sql.DB
		}{
			{ks: ksA, db: dbA},
			{ks: ksB, db: dbB},
		} {
			require.NoError(t, execSQL(ctx, tc.db, "CREATE DATABASE IF NOT EXISTS e2e_ttl_db"))
			require.NoError(t, execSQL(ctx, tc.db, "DROP TABLE IF EXISTS e2e_ttl_db.ttl_t"))
			require.NoError(t, execSQL(ctx, tc.db,
				"CREATE TABLE e2e_ttl_db.ttl_t (id INT PRIMARY KEY, ts TIMESTAMP) TTL = ts + INTERVAL 1 DAY"))
			require.NoError(t, execSQL(ctx, tc.db, "DROP TABLE e2e_ttl_db.ttl_t"))
		}

		require.EventuallyWithT(t, func(collect *assert.CollectT) {
			calls := controller.snapshotCalls()
			var pingCount int
			for _, c := range calls {
				if c.method == "Ping" {
					pingCount++
				}
			}
			assert.GreaterOrEqual(collect, pingCount, 2, "expected Ping calls for hydrated keyspaces")
			for _, tenant := range []struct {
				name string
				id   uint32
			}{
				{name: ksA, id: ksIDA},
				{name: ksB, id: ksIDB},
			} {
				for _, method := range []string{"RegisterTTLTask", "DeleteTTLTableInfo"} {
					assert.Truef(collect, hasExtWorkloadCall(calls, method, tenant.name, tenant.id, multiKSTestPoolName),
						"missing %s call for keyspace=%s id=%d pool=%s", method, tenant.name, tenant.id, multiKSTestPoolName)
				}
			}
		}, 10*time.Second, 200*time.Millisecond)

		require.NoError(t, dbA.Close())
		require.NoError(t, dbB.Close())
	})

	// Scenario 9: LRU eviction (max-active-keyspaces=2), TTL eviction (idle-timeout=2s), and cold re-hydration.
	t.Run("8_lru_ttl_eviction_and_cold_rehydration", func(t *testing.T) {
		dbA := openMultiKSDB(t, sqlAddr, ksA+".root", "")
		dbB := openMultiKSDB(t, sqlAddr, ksB+".root", "")

		require.NoError(t, execSQL(ctx, dbA,
			"INSERT INTO e2e_iso.items VALUES (100, 'persisted-cold-a') ON DUPLICATE KEY UPDATE tenant='persisted-cold-a'"))

		// Hold an active connection on ksB so ksA becomes the sole idle LRU victim.
		connB, err := dbB.Conn(ctx)
		require.NoError(t, err)
		require.NoError(t, connB.PingContext(ctx))

		// Release ksA completely and wait until active_conns drops to 0.
		require.NoError(t, dbA.Close())
		waitForKeyspaceIdleOrEvicted(ctx, t, statusURL, ksA)

		evictionsBefore := fetchMultiKSStatus(ctx, t, statusURL).TotalEvictions

		// Connect to ksC while max-active-keyspaces=2 -> triggers LRU eviction of ksA.
		dbC := openMultiKSDB(t, sqlAddr, ksC+".root", "")
		require.Equal(t, "1", queryString(ctx, t, dbC, "SELECT 1"))

		snap := fetchMultiKSStatus(ctx, t, statusURL)
		require.GreaterOrEqual(t, snap.TotalEvictions, evictionsBefore+1)
		require.Equal(t, 2, snap.TotalHydrated)
		_, hasA := findRuntimeStatus(snap, ksA)
		_, hasB := findRuntimeStatus(snap, ksB)
		_, hasC := findRuntimeStatus(snap, ksC)
		require.False(t, hasA, "%s should be LRU-evicted", ksA)
		require.True(t, hasB, "%s should remain hydrated while pinned", ksB)
		require.True(t, hasC, "%s should be hydrated", ksC)

		// Close all remaining connections and wait past idle-timeout (2s) -> TTL eviction drains pool.
		require.NoError(t, connB.Close())
		require.NoError(t, dbB.Close())
		require.NoError(t, dbC.Close())

		require.EventuallyWithT(t, func(collect *assert.CollectT) {
			cur := fetchMultiKSStatus(ctx, t, statusURL)
			assert.Equal(collect, 0, cur.TotalHydrated)
			assert.Equal(collect, 0, cur.ActiveKeyspaces)
			assert.Equal(collect, 0, cur.WarmIdleKeyspaces)
		}, 12*time.Second, 200*time.Millisecond)

		// Cold re-hydration of ksA preserves committed rows.
		dbAReopen := openMultiKSDB(t, sqlAddr, ksA+".root", "")
		require.Equal(t, "persisted-cold-a", queryString(ctx, t, dbAReopen, "SELECT tenant FROM e2e_iso.items WHERE id = 100"))
		require.NoError(t, dbAReopen.Close())
	})
}

func requireMultiKSEnv(t *testing.T) multiKSEnv {
	t.Helper()
	pdAddr := strings.TrimSpace(os.Getenv(envMultiKSPDAddr))
	if pdAddr == "" {
		t.Skipf("%s is not set; skipping RealTiKV NextGen multi-keyspace E2E test", envMultiKSPDAddr)
	}
	tidbBin := strings.TrimSpace(os.Getenv(envMultiKSTiDBBin))
	if tidbBin == "" {
		t.Skipf("%s is not set; skipping RealTiKV NextGen multi-keyspace E2E test", envMultiKSTiDBBin)
	}
	info, err := os.Stat(tidbBin)
	require.NoError(t, err, "tidb-server binary not found at %s", tidbBin)
	require.False(t, info.IsDir(), "tidb-server path %s is a directory", tidbBin)

	rawKS := strings.TrimSpace(os.Getenv(envMultiKSKeyspaces))
	if rawKS == "" {
		rawKS = "ks_a,ks_b,ks_c"
	}
	var keyspaces []string
	seen := make(map[string]struct{})
	for _, part := range strings.Split(rawKS, ",") {
		ks := strings.TrimSpace(part)
		if ks == "" {
			continue
		}
		if _, dup := seen[ks]; !dup {
			seen[ks] = struct{}{}
			keyspaces = append(keyspaces, ks)
		}
	}
	require.GreaterOrEqual(t, len(keyspaces), 3, "need at least 3 distinct keyspaces in %s", envMultiKSKeyspaces)

	pdStatusURL := strings.TrimRight(strings.TrimSpace(os.Getenv(envMultiKSPDStatusURL)), "/")
	if pdStatusURL == "" {
		pdStatusURL = "http://" + pdAddr
	}

	return multiKSEnv{
		pdAddr:      pdAddr,
		pdStatusURL: pdStatusURL,
		tidbBin:     tidbBin,
		workerURL:   strings.TrimSpace(os.Getenv(envMultiKSWorkerURL)),
		keyspaces:   keyspaces,
	}
}

func startMockExtWorkloadController(t *testing.T) (*mockExternalWorkloadController, string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	ctrl := &mockExternalWorkloadController{}
	srv := grpc.NewServer()
	pb.RegisterExternalWorkloadControllerServer(srv, ctrl)
	go func() {
		_ = srv.Serve(ln)
	}()
	t.Cleanup(func() {
		srv.GracefulStop()
		_ = ln.Close()
	})
	return ctrl, ln.Addr().String()
}

func startStarterMultiKSServer(t *testing.T, env multiKSEnv, grpcAddr string) (sqlAddr, statusURL string, pid int) {
	t.Helper()
	tmpDir := t.TempDir()
	cfgPath := filepath.Join(tmpDir, "tidb-multiks.toml")
	logPath := filepath.Join(tmpDir, "tidb-multiks.log")
	slowLogPath := filepath.Join(tmpDir, "tidb-slow.log")

	var cfgBuf strings.Builder
	cfgBuf.WriteString("deploy-mode = \"starter\"\n")
	if env.workerURL != "" {
		fmt.Fprintf(&cfgBuf, "tikv-worker-url = %q\n", env.workerURL)
	}
	fmt.Fprintf(&cfgBuf, `
[log]
slow-query-file = %q

[instance]
tidb_slow_log_threshold = 20
tidb_stmt_summary_max_stmt_count = 4
tidb_enable_collect_execution_info = true

[transaction-summary]
transaction-summary-capacity = 500
transaction-id-digest-min-duration = 10

[multi-keyspace]
enabled = true
max-active-keyspaces = 2
idle-timeout = "2s"
ddl-idle-timeout = "1s"
shared-transport = true
run-ddl = true
lazy-ddl = true

[external-workload]
enable = true
role = "master"
tidb-pool = %q
controller-addr = %q
`, slowLogPath, multiKSTestPoolName, "http://"+grpcAddr)

	require.NoError(t, os.WriteFile(cfgPath, []byte(cfgBuf.String()), 0o600))

	sqlPort := reserveFreePort(t)
	statusPort := reserveFreePort(t)
	sqlAddr = fmt.Sprintf("127.0.0.1:%d", sqlPort)
	statusURL = fmt.Sprintf("http://127.0.0.1:%d", statusPort)

	cmd := exec.Command(env.tidbBin,
		"-P", strconv.Itoa(sqlPort),
		"-status", strconv.Itoa(statusPort),
		"-host", "127.0.0.1",
		"-advertise-address", "127.0.0.1",
		"-store", "tikv",
		"-path", env.pdAddr,
		"-config", cfgPath,
		"-log-file", logPath,
	)
	stdoutPipe, err := os.Create(filepath.Join(tmpDir, "tidb-stdout.log"))
	require.NoError(t, err)
	cmd.Stdout = stdoutPipe
	cmd.Stderr = stdoutPipe
	require.NoError(t, cmd.Start())

	waitDone := make(chan error, 1)
	go func() {
		waitDone <- cmd.Wait()
	}()

	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Signal(syscall.SIGTERM)
			select {
			case <-waitDone:
			case <-time.After(10 * time.Second):
				_ = cmd.Process.Kill()
				<-waitDone
			}
		}
		_ = stdoutPipe.Close()
		if t.Failed() {
			if data, readErr := os.ReadFile(logPath); readErr == nil {
				const maxTail = 8192
				if len(data) > maxTail {
					data = data[len(data)-maxTail:]
				}
				t.Logf("tidb-multiks.log tail:\n%s", string(data))
			}
		}
	})

	readyCtx, readyCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer readyCancel()
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		select {
		case exitErr := <-waitDone:
			waitDone <- exitErr
			assert.FailNowf(collect, "tidb-server exited prematurely", "err=%v", exitErr)
		default:
		}
		code, _, statusErr := tryStarterStatusPath(readyCtx, statusURL, "/status")
		assert.NoError(collect, statusErr)
		assert.Equal(collect, http.StatusOK, code)
		mkCode, _, mkErr := tryStarterStatusPath(readyCtx, statusURL, "/multi-keyspace/status")
		assert.NoError(collect, mkErr)
		assert.Equal(collect, http.StatusOK, mkCode)
	}, 30*time.Second, 200*time.Millisecond)

	return sqlAddr, statusURL, cmd.Process.Pid
}

func reserveFreePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := ln.Addr().(*net.TCPAddr).Port
	require.NoError(t, ln.Close())
	return port
}

func formatMultiKSDSN(addr, user, password string) string {
	cfg := mysql.NewConfig()
	cfg.User = user
	cfg.Passwd = password
	cfg.Net = "tcp"
	cfg.Addr = addr
	cfg.Timeout = 10 * time.Second
	cfg.ReadTimeout = 30 * time.Second
	cfg.WriteTimeout = 30 * time.Second
	return cfg.FormatDSN()
}

func openMultiKSDB(t *testing.T, addr, user, password string) *sql.DB {
	t.Helper()
	return openStarterDBWithDSN(t, formatMultiKSDSN(addr, user, password))
}

func fetchMultiKSStatus(ctx context.Context, t *testing.T, statusURL string) multiKSStatusSnapshot {
	t.Helper()
	code, body := getStarterStatusPath(ctx, t, statusURL, "/multi-keyspace/status")
	require.Equal(t, http.StatusOK, code, string(body))
	var snap multiKSStatusSnapshot
	require.NoError(t, json.Unmarshal(body, &snap))
	return snap
}

func findRuntimeStatus(snap multiKSStatusSnapshot, ks string) (multiKSRuntimeStatus, bool) {
	for _, rt := range snap.Runtimes {
		if rt.Keyspace == ks {
			return rt, true
		}
	}
	return multiKSRuntimeStatus{}, false
}

func waitForKeyspaceIdleOrEvicted(ctx context.Context, t *testing.T, statusURL, ks string) {
	t.Helper()
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		snap := fetchMultiKSStatus(ctx, t, statusURL)
		rt, ok := findRuntimeStatus(snap, ks)
		if !ok {
			return
		}
		assert.Equal(collect, int64(0), rt.ActiveConns)
	}, 10*time.Second, 100*time.Millisecond)
}

func queryUint32(ctx context.Context, t *testing.T, db *sql.DB, query string) uint32 {
	t.Helper()
	raw := queryString(ctx, t, db, query)
	v, err := strconv.ParseUint(raw, 10, 32)
	require.NoError(t, err)
	return uint32(v)
}

func execConnSQL(ctx context.Context, conn *sql.Conn, query string) error {
	_, err := conn.ExecContext(ctx, query)
	return err
}

func triggerDeadlock(ctx context.Context, t *testing.T, db *sql.DB, tableName string) {
	t.Helper()
	c1, err := db.Conn(ctx)
	require.NoError(t, err)
	defer c1.Close()
	c2, err := db.Conn(ctx)
	require.NoError(t, err)
	defer c2.Close()

	require.NoError(t, execConnSQL(ctx, c1, "BEGIN PESSIMISTIC"))
	require.NoError(t, execConnSQL(ctx, c2, "BEGIN PESSIMISTIC"))
	defer func() {
		_, _ = c1.ExecContext(ctx, "ROLLBACK")
		_, _ = c2.ExecContext(ctx, "ROLLBACK")
	}()

	var v int
	require.NoError(t, c1.QueryRowContext(ctx, fmt.Sprintf("SELECT v FROM %s WHERE id = 1 FOR UPDATE", tableName)).Scan(&v))
	require.NoError(t, c2.QueryRowContext(ctx, fmt.Sprintf("SELECT v FROM %s WHERE id = 2 FOR UPDATE", tableName)).Scan(&v))

	errCh := make(chan error, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		var x int
		errCh <- c1.QueryRowContext(ctx, fmt.Sprintf("SELECT v FROM %s WHERE id = 2 FOR UPDATE", tableName)).Scan(&x)
	}()
	go func() {
		defer wg.Done()
		var x int
		errCh <- c2.QueryRowContext(ctx, fmt.Sprintf("SELECT v FROM %s WHERE id = 1 FOR UPDATE", tableName)).Scan(&x)
	}()
	wg.Wait()
	close(errCh)

	sawDeadlock := false
	for qErr := range errCh {
		if qErr == nil {
			continue
		}
		var myErr *mysql.MySQLError
		if errors.As(qErr, &myErr) && myErr.Number == 1213 {
			sawDeadlock = true
		} else if strings.Contains(qErr.Error(), "Deadlock") {
			sawDeadlock = true
		}
	}
	require.True(t, sawDeadlock, "expected MySQL deadlock error 1213")
}

func hasExtWorkloadCall(calls []recordedExtWorkloadCall, method, ksName string, ksID uint32, pool string) bool {
	for _, c := range calls {
		if c.method == method && c.keyspaceName == ksName && c.keyspaceID == ksID && c.tidbPool == pool {
			return true
		}
	}
	return false
}

// execMySQLQueryWithAttrs connects over raw MySQL TCP using ClientConnectAtts so
// connect_attrs routing ("keyspace=<ks>") can be tested regardless of driver version.
func execMySQLQueryWithAttrs(ctx context.Context, addr, user, password string, attrs map[string]string, query string) (string, error) {
	dialer := &net.Dialer{}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return "", err
	}
	defer conn.Close()
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}

	// 1. Read Initial Handshake Packet (v10).
	pkt, seq, err := readMySQLPacket(conn)
	if err != nil {
		return "", err
	}
	if len(pkt) < 1 || pkt[0] != 10 {
		return "", fmt.Errorf("unexpected handshake protocol version: %v", pkt)
	}
	idx := bytes.IndexByte(pkt[1:], 0)
	if idx < 0 {
		return "", fmt.Errorf("malformed handshake server version")
	}
	pos := 1 + idx + 1 + 4 // version + NUL + connID
	if len(pkt) < pos+8+1+2+1+2+2+1+10 {
		return "", fmt.Errorf("truncated handshake packet")
	}
	salt := make([]byte, 0, 20)
	salt = append(salt, pkt[pos:pos+8]...)
	pos += 8 + 1 + 2 + 1 + 2 + 2 // filler + capLow + charset + status + capHigh
	authPluginLen := int(pkt[pos])
	pos += 1 + 10
	part2Len := 13
	if authPluginLen > 8 {
		part2Len = authPluginLen - 8
	}
	if len(pkt) < pos+part2Len {
		return "", fmt.Errorf("truncated handshake salt part 2")
	}
	salt = append(salt, bytes.TrimRight(pkt[pos:pos+part2Len], "\x00")...)
	if len(salt) > 20 {
		salt = salt[:20]
	}

	// 2. Build HandshakeResponse41 with ClientConnectAtts.
	const (
		clientLongPassword     = 1 << 0
		clientProtocol41       = 1 << 9
		clientTransactions     = 1 << 13
		clientSecureConnection = 1 << 15
		clientPluginAuth       = 1 << 19
		clientConnectAtts      = 1 << 20
	)
	capFlags := uint32(clientLongPassword | clientProtocol41 | clientTransactions | clientSecureConnection | clientPluginAuth | clientConnectAtts)

	var body bytes.Buffer
	var hdr [32]byte
	binary.LittleEndian.PutUint32(hdr[0:4], capFlags)
	binary.LittleEndian.PutUint32(hdr[4:8], 1<<24)
	hdr[8] = 45 // utf8mb4_general_ci
	body.Write(hdr[:])
	body.WriteString(user)
	body.WriteByte(0)

	var authResp []byte
	if password != "" {
		authResp = scrambleMySQLNativePassword(salt, password)
	}
	body.WriteByte(byte(len(authResp)))
	body.Write(authResp)
	body.WriteString("mysql_native_password")
	body.WriteByte(0)

	var attrsBuf bytes.Buffer
	for k, v := range attrs {
		writeLenEncString(&attrsBuf, k)
		writeLenEncString(&attrsBuf, v)
	}
	writeLenEncUint(&body, uint64(attrsBuf.Len()))
	body.Write(attrsBuf.Bytes())

	seq++
	if err := writeMySQLPacket(conn, seq, body.Bytes()); err != nil {
		return "", err
	}

	// 3. Read Auth Response (OK or ERR).
	respPkt, _, err := readMySQLPacket(conn)
	if err != nil {
		return "", err
	}
	if len(respPkt) == 0 {
		return "", fmt.Errorf("empty auth response")
	}
	if respPkt[0] == 0xff {
		return "", parseMySQLErrPacket(respPkt)
	}
	if respPkt[0] != 0x00 {
		return "", fmt.Errorf("unexpected auth response header 0x%02x", respPkt[0])
	}

	// 4. Send COM_QUERY and decode single-cell string result.
	var qBuf bytes.Buffer
	qBuf.WriteByte(0x03) // COM_QUERY
	qBuf.WriteString(query)
	if err := writeMySQLPacket(conn, 0, qBuf.Bytes()); err != nil {
		return "", err
	}

	colCountPkt, _, err := readMySQLPacket(conn)
	if err != nil {
		return "", err
	}
	if len(colCountPkt) > 0 && colCountPkt[0] == 0xff {
		return "", parseMySQLErrPacket(colCountPkt)
	}
	colCount, _, ok := readLenEncUint(colCountPkt)
	if !ok || colCount == 0 {
		return "", fmt.Errorf("unexpected column count packet: %v", colCountPkt)
	}
	// Skip column definition packets + EOF.
	for range colCount {
		if _, _, err := readMySQLPacket(conn); err != nil {
			return "", err
		}
	}
	eofPkt, _, err := readMySQLPacket(conn)
	if err != nil {
		return "", err
	}
	if len(eofPkt) == 0 || eofPkt[0] != 0xfe {
		return "", fmt.Errorf("expected EOF after column definitions, got %v", eofPkt)
	}

	rowPkt, _, err := readMySQLPacket(conn)
	if err != nil {
		return "", err
	}
	if len(rowPkt) > 0 && rowPkt[0] == 0xff {
		return "", parseMySQLErrPacket(rowPkt)
	}
	if len(rowPkt) > 0 && rowPkt[0] == 0xfe {
		return "", fmt.Errorf("query returned zero rows")
	}
	val, _, ok := readLenEncString(rowPkt)
	if !ok {
		return "", fmt.Errorf("failed to decode row value")
	}
	// Drain trailing EOF.
	_, _, _ = readMySQLPacket(conn)
	_ = writeMySQLPacket(conn, 0, []byte{0x01}) // COM_QUIT
	return val, nil
}

func scrambleMySQLNativePassword(salt []byte, password string) []byte {
	s1 := sha1.Sum([]byte(password))
	s2 := sha1.Sum(s1[:])
	h := sha1.New()
	h.Write(salt)
	h.Write(s2[:])
	scramble := h.Sum(nil)
	for i := range scramble {
		scramble[i] ^= s1[i]
	}
	return scramble
}

func readMySQLPacket(r io.Reader) ([]byte, byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, 0, err
	}
	length := int(hdr[0]) | int(hdr[1])<<8 | int(hdr[2])<<16
	payload := make([]byte, length)
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, 0, err
	}
	return payload, hdr[3], nil
}

func writeMySQLPacket(w io.Writer, seq byte, payload []byte) error {
	var hdr [4]byte
	n := len(payload)
	hdr[0] = byte(n)
	hdr[1] = byte(n >> 8)
	hdr[2] = byte(n >> 16)
	hdr[3] = seq
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err := w.Write(payload)
	return err
}

func writeLenEncUint(buf *bytes.Buffer, v uint64) {
	switch {
	case v < 251:
		buf.WriteByte(byte(v))
	case v < 1<<16:
		buf.WriteByte(0xfc)
		buf.WriteByte(byte(v))
		buf.WriteByte(byte(v >> 8))
	case v < 1<<24:
		buf.WriteByte(0xfd)
		buf.WriteByte(byte(v))
		buf.WriteByte(byte(v >> 8))
		buf.WriteByte(byte(v >> 16))
	default:
		buf.WriteByte(0xfe)
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], v)
		buf.Write(b[:])
	}
}

func writeLenEncString(buf *bytes.Buffer, s string) {
	writeLenEncUint(buf, uint64(len(s)))
	buf.WriteString(s)
}

func readLenEncUint(b []byte) (uint64, int, bool) {
	if len(b) == 0 {
		return 0, 0, false
	}
	switch b[0] {
	case 0xfb:
		return 0, 1, false
	case 0xfc:
		if len(b) < 3 {
			return 0, 0, false
		}
		return uint64(binary.LittleEndian.Uint16(b[1:3])), 3, true
	case 0xfd:
		if len(b) < 4 {
			return 0, 0, false
		}
		return uint64(b[1]) | uint64(b[2])<<8 | uint64(b[3])<<16, 4, true
	case 0xfe:
		if len(b) < 9 {
			return 0, 0, false
		}
		return binary.LittleEndian.Uint64(b[1:9]), 9, true
	default:
		return uint64(b[0]), 1, true
	}
}

func readLenEncString(b []byte) (string, int, bool) {
	n, off, ok := readLenEncUint(b)
	if !ok || len(b) < off+int(n) {
		return "", 0, false
	}
	return string(b[off : off+int(n)]), off + int(n), true
}

func parseMySQLErrPacket(pkt []byte) error {
	if len(pkt) < 3 {
		return fmt.Errorf("malformed MySQL error packet: %v", pkt)
	}
	code := binary.LittleEndian.Uint16(pkt[1:3])
	msgOffset := 3
	if len(pkt) >= 9 && pkt[3] == '#' {
		msgOffset = 9
	}
	return fmt.Errorf("Error %d: %s", code, string(pkt[msgOffset:]))
}
