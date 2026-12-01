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

package server_test

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/multiks"
	"github.com/pingcap/tidb/pkg/server"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/stretchr/testify/require"
)

func TestExtractKeyspaceAndUser(t *testing.T) {
	ks, user := server.ExtractKeyspaceAndUser("ks_001.root", nil)
	require.Equal(t, "ks_001", ks)
	require.Equal(t, "root", user)

	ks, user = server.ExtractKeyspaceAndUser("root", map[string]string{"keyspace": "ks_002"})
	require.Equal(t, "ks_002", ks)
	require.Equal(t, "root", user)

	ks, user = server.ExtractKeyspaceAndUser("ks_002.alice", map[string]string{"keyspace": "ks_002"})
	require.Equal(t, "ks_002", ks)
	require.Equal(t, "alice", user)

	ks, user = server.ExtractKeyspaceAndUser("root", nil)
	require.Equal(t, "", ks)
	require.Equal(t, "root", user)
}

func FuzzExtractKeyspaceAndUser(f *testing.F) {
	f.Add("ks1.root", "")
	f.Add("ks1.app.user", "")
	f.Add(".root", "")
	f.Add("root.", "")
	f.Add("root", "ks_attr")
	f.Add("ks_attr.root", "  ks_attr  ")
	f.Add("other_ks.root", "ks_attr")
	f.Add("ks1.u1", "   ")

	f.Fuzz(func(t *testing.T, user string, attrKS string) {
		var attrs map[string]string
		if attrKS != "" {
			attrs = map[string]string{"keyspace": attrKS}
		}
		ks, bareUser := server.ExtractKeyspaceAndUser(user, attrs)
		trimmedAttr := strings.TrimSpace(attrKS)
		if trimmedAttr != "" {
			require.Equal(t, trimmedAttr, ks)
			if strings.HasPrefix(user, trimmedAttr+".") && len(user) > len(trimmedAttr)+1 {
				require.Equal(t, user[len(trimmedAttr)+1:], bareUser)
			} else {
				require.Equal(t, user, bareUser)
			}
			return
		}
		idx := strings.IndexByte(user, '.')
		if idx > 0 && idx < len(user)-1 {
			require.Equal(t, user[:idx], ks)
			require.Equal(t, user[idx+1:], bareUser)
			require.Equal(t, user, ks+"."+bareUser)
		} else {
			require.Empty(t, ks)
			require.Equal(t, user, bareUser)
		}
	})
}

func TestMultiKeyspaceServerEndToEndMySQLProtocol(t *testing.T) {
	stores := make(map[string]kv.Storage)
	var mu sync.Mutex
	for _, ks := range []string{"ks_alpha", "ks_beta"} {
		st, err := mockstore.NewMockStore(mockstore.WithStoreType(mockstore.EmbedUnistore))
		require.NoError(t, err)
		stores[ks] = st
		t.Cleanup(func() { _ = st.Close() })
	}

	mgr := multiks.NewManager(
		multiks.Config{
			IdleTimeout: 0,
			MaxActive:   10,
			RunDDL:      true,
		},
		multiks.WithHydrateFunc(func(ctx context.Context, ks string) (kv.Storage, *domain.Domain, error) {
			mu.Lock()
			st, ok := stores[ks]
			mu.Unlock()
			if !ok {
				return nil, nil, fmt.Errorf("unknown keyspace %q", ks)
			}
			dom, err := session.BootstrapThinKeyspaceSession(ctx, st, true)
			if err != nil {
				return nil, nil, err
			}
			return st, dom, nil
		}),
		multiks.WithCloseRuntimeFunc(func(_ kv.Storage, dom *domain.Domain) {
			if dom != nil {
				dom.Close()
			}
		}),
	)
	defer mgr.Close()

	cfg := config.NewConfig()
	cfg.Host = "127.0.0.1"
	cfg.Port = 0
	cfg.Socket = ""
	cfg.Status.ReportStatus = false
	cfg.MultiKeyspace.Enabled = true

	server.RunInGoTest = true
	server.RunInGoTestChan = make(chan struct{})
	svr, err := server.NewMultiKeyspaceServer(cfg, server.NewMultiKeyspaceDriver(mgr))
	require.NoError(t, err)
	go func() {
		_ = svr.Run(nil)
	}()
	<-server.RunInGoTestChan
	defer svr.Close()

	addr := svr.ListenAddr().String()

	// Connect to ks_alpha and ks_beta over standard MySQL TCP on the SAME port.
	dbAlpha, err := sql.Open("mysql", fmt.Sprintf("ks_alpha.root@tcp(%s)/", addr))
	require.NoError(t, err)
	dbBeta, err := sql.Open("mysql", fmt.Sprintf("ks_beta.root@tcp(%s)/", addr))
	require.NoError(t, err)

	// Both create identically named databases and tables with independent rows.
	_, err = dbAlpha.Exec("CREATE DATABASE app")
	require.NoError(t, err)
	_, err = dbAlpha.Exec("CREATE TABLE app.notes (id INT PRIMARY KEY, body VARCHAR(64))")
	require.NoError(t, err)
	_, err = dbAlpha.Exec("INSERT INTO app.notes VALUES (1, 'from-alpha')")
	require.NoError(t, err)

	_, err = dbBeta.Exec("CREATE DATABASE app")
	require.NoError(t, err)
	_, err = dbBeta.Exec("CREATE TABLE app.notes (id INT PRIMARY KEY, body VARCHAR(64))")
	require.NoError(t, err)
	_, err = dbBeta.Exec("INSERT INTO app.notes VALUES (1, 'from-beta')")
	require.NoError(t, err)

	var alphaVal, betaVal string
	require.NoError(t, dbAlpha.QueryRow("SELECT body FROM app.notes WHERE id = 1").Scan(&alphaVal))
	require.NoError(t, dbBeta.QueryRow("SELECT body FROM app.notes WHERE id = 1").Scan(&betaVal))
	require.Equal(t, "from-alpha", alphaVal)
	require.Equal(t, "from-beta", betaVal)

	// Verify active refcount in manager status.
	snap := mgr.SnapshotStatus()
	require.Equal(t, 2, snap.ActiveKeyspaces)
	require.Equal(t, int64(2), snap.TotalHydrations)

	// Verify strict per-keyspace SHOW PROCESSLIST / INFORMATION_SCHEMA.PROCESSLIST
	// and cross-keyspace KILL isolation over real MySQL protocol connections.
	var alphaConnID, betaConnID uint64
	require.NoError(t, dbAlpha.QueryRow("SELECT CONNECTION_ID()").Scan(&alphaConnID))
	require.NoError(t, dbBeta.QueryRow("SELECT CONNECTION_ID()").Scan(&betaConnID))
	require.NotEqual(t, alphaConnID, betaConnID)

	rows, err := dbAlpha.Query("SELECT ID FROM INFORMATION_SCHEMA.PROCESSLIST")
	require.NoError(t, err)
	var alphaVisibleIDs []uint64
	for rows.Next() {
		var id uint64
		require.NoError(t, rows.Scan(&id))
		alphaVisibleIDs = append(alphaVisibleIDs, id)
	}
	require.NoError(t, rows.Close())
	require.Contains(t, alphaVisibleIDs, alphaConnID)
	require.NotContains(t, alphaVisibleIDs, betaConnID, "ks_alpha must not see ks_beta connections in PROCESSLIST")

	// Cross-keyspace KILL must be silently blocked and leave ks_beta unaffected.
	_, err = dbAlpha.Exec(fmt.Sprintf("KILL %d", betaConnID))
	require.NoError(t, err)
	var pingBeta int
	require.NoError(t, dbBeta.QueryRow("SELECT 1").Scan(&pingBeta))
	require.Equal(t, 1, pingBeta, "ks_beta connection must survive cross-keyspace KILL from ks_alpha")

	// Closing both pools releases handles so eviction reclaims both runtimes.
	require.NoError(t, dbAlpha.Close())
	require.NoError(t, dbBeta.Close())
	require.Eventually(t, func() bool {
		return mgr.SnapshotStatus().ActiveKeyspaces == 0
	}, 3*time.Second, 20*time.Millisecond)

	require.Equal(t, 2, mgr.EvictIdleNow())
	require.Equal(t, 0, mgr.SnapshotStatus().TotalHydrated)

	// Reconnecting to ks_alpha re-hydrates lazily and preserves persisted data.
	dbAlpha2, err := sql.Open("mysql", fmt.Sprintf("ks_alpha.root@tcp(%s)/app", addr))
	require.NoError(t, err)
	defer dbAlpha2.Close()
	var reloaded string
	require.NoError(t, dbAlpha2.QueryRow("SELECT body FROM notes WHERE id = 1").Scan(&reloaded))
	require.Equal(t, "from-alpha", reloaded)
	require.Equal(t, int64(3), mgr.SnapshotStatus().TotalHydrations)

	// Audit regression: KillNonFlashbackClusterConn on an idle keyspace connection
	// (where ShowProcess() or StmtCtx is nil) must NOT panic, and concurrent
	// CheckOldRunningTxn calls across keyspace session managers must be race-free.
	hAlpha, err := mgr.Acquire(context.Background(), "ks_alpha")
	require.NoError(t, err)
	defer hAlpha.Release()
	hBeta, err := mgr.Acquire(context.Background(), "ks_beta")
	require.NoError(t, err)
	defer hBeta.Release()

	dbBetaIdle, err := sql.Open("mysql", fmt.Sprintf("ks_beta.root@tcp(%s)/", addr))
	require.NoError(t, err)
	defer dbBetaIdle.Close()
	var one int
	require.NoError(t, dbBetaIdle.QueryRow("SELECT 1").Scan(&one))

	smAlpha := hAlpha.Domain().InfoSyncer().GetSessionManager()
	smBeta := hBeta.Domain().InfoSyncer().GetSessionManager()
	require.NotNil(t, smAlpha)
	require.NotNil(t, smBeta)

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			smAlpha.CheckOldRunningTxn(nil)
		}()
		go func() {
			defer wg.Done()
			smBeta.CheckOldRunningTxn(nil)
		}()
	}
	wg.Wait()

	require.NotPanics(t, func() {
		smAlpha.KillNonFlashbackClusterConn()
	})
	// Beta's idle connection must remain alive after Alpha's KillNonFlashbackClusterConn.
	require.NoError(t, dbBetaIdle.QueryRow("SELECT 1").Scan(&one))
}
