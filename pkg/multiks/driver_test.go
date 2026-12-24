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
	"database/sql"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/deploymode"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/multiks"
	"github.com/pingcap/tidb/pkg/server"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/util/globalconn"
	"github.com/stretchr/testify/require"
)

func TestExtractKeyspaceAndUser(t *testing.T) {
	ks, user := multiks.ExtractKeyspaceAndUser("ks_001.root", nil)
	require.Equal(t, "ks_001", ks)
	require.Equal(t, "root", user)

	ks, user = multiks.ExtractKeyspaceAndUser("root", map[string]string{"keyspace": "ks_002"})
	require.Equal(t, "ks_002", ks)
	require.Equal(t, "root", user)

	ks, user = multiks.ExtractKeyspaceAndUser("ks_002.alice", map[string]string{"keyspace": "ks_002"})
	require.Equal(t, "ks_002", ks)
	require.Equal(t, "alice", user)

	ks, user = multiks.ExtractKeyspaceAndUser("root", nil)
	require.Equal(t, "", ks)
	require.Equal(t, "root", user)
}

func TestMultiKeyspaceChangeUser(t *testing.T) {
	mgr := multiks.NewManager(multiks.Config{MaxActive: 1})
	t.Cleanup(mgr.Close)
	driver := multiks.NewDriver(mgr)
	_, _, err := driver.ResolveKeyspace("root", nil, "")
	require.ErrorContains(t, err, "keyspace is required")
	ks, user, err := driver.ResolveKeyspace("alice", nil, "ks")
	require.NoError(t, err)
	require.Equal(t, "ks", ks)
	require.Equal(t, "alice", user)
	_, _, err = driver.ResolveKeyspace("other.alice", nil, "ks")
	require.ErrorContains(t, err, "cannot switch keyspace")
	_, _, err = driver.ResolveKeyspace("ks.alice", map[string]string{"keyspace": "other"}, "ks")
	require.ErrorContains(t, err, "cannot switch keyspace")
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
		ks, bareUser := multiks.ExtractKeyspaceAndUser(user, attrs)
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

func startTestMultiKSServer(t *testing.T, ksIDs map[string]uint32) (*multiks.Manager, string) {
	t.Helper()
	stores := make(map[string]kv.Storage, len(ksIDs))
	for ks, id := range ksIDs {
		opts := []mockstore.MockTiKVStoreOption{mockstore.WithStoreType(mockstore.EmbedUnistore)}
		if id > 0 {
			opts = append(opts,
				mockstore.WithPath(t.TempDir()),
				mockstore.WithCurrentKeyspaceMeta(&keyspacepb.KeyspaceMeta{
					Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: id},
					Name:     ks,
					State:    keyspacepb.KeyspaceState_ENABLED,
				}),
			)
		}
		st, err := mockstore.NewMockStore(opts...)
		require.NoError(t, err)
		stores[ks] = st
		t.Cleanup(func() { _ = st.Close() })
	}

	var mgr *multiks.Manager
	mgr = multiks.NewManager(
		multiks.Config{
			IdleTimeout: 0,
			MaxActive:   10,
			RunDDL:      true,
		},
		multiks.WithHydrateFunc(func(ctx context.Context, ks string) (kv.Storage, *domain.Domain, error) {
			st, ok := stores[ks]
			if !ok {
				return nil, nil, fmt.Errorf("unknown keyspace %q", ks)
			}
			dom, err := session.BootstrapSessionMultiKS(ctx, st, session.MultiKSBootstrapOptions{
				PodServerID: mgr.ServerID(),
				RunDDL:      true,
				LazyDDL:     true,
			})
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
	t.Cleanup(mgr.Close)

	cfg := config.NewConfig()
	cfg.Host = "127.0.0.1"
	cfg.Port = 0
	cfg.Socket = ""
	cfg.Status.ReportStatus = false
	cfg.DeployMode = deploymode.Get()
	cfg.MultiKeyspace.Enabled = true

	server.RunInGoTest = true
	server.RunInGoTestChan = make(chan struct{})
	svr, err := server.NewMultiKeyspaceServer(cfg, multiks.NewDriver(mgr))
	require.NoError(t, err)
	require.NotZero(t, svr.ServerID())
	require.Equal(t, mgr.ServerID(), svr.ServerID())
	go func() {
		_ = svr.Run(nil)
	}()
	<-server.RunInGoTestChan
	t.Cleanup(svr.Close)

	return mgr, svr.ListenAddr().String()
}

func TestMultiKSKillAndMySQLProtocol(t *testing.T) {
	mgr, addr := startTestMultiKSServer(t, map[string]uint32{"ks_alpha": 0, "ks_beta": 0})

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
	require.Len(t, snap.Runtimes, 2)
	for _, runtime := range snap.Runtimes {
		require.EqualValues(t, 1, runtime.ActiveConns)
	}
	require.Equal(t, int64(2), snap.TotalHydrations)

	// Verify strict per-keyspace SHOW PROCESSLIST / INFORMATION_SCHEMA.PROCESSLIST
	// and cross-keyspace KILL isolation over real MySQL protocol connections.
	var alphaConnID, betaConnID uint64
	require.NoError(t, dbAlpha.QueryRow("SELECT CONNECTION_ID()").Scan(&alphaConnID))
	require.NoError(t, dbBeta.QueryRow("SELECT CONNECTION_ID()").Scan(&betaConnID))
	require.NotEqual(t, alphaConnID, betaConnID)
	for ks, id := range map[string]uint64{"ks_alpha": alphaConnID, "ks_beta": betaConnID} {
		gcid, truncated, err := globalconn.ParseConnID(id)
		require.NoError(t, err)
		require.False(t, truncated)
		require.Equal(t, mgr.ServerID(), gcid.ServerID)
		h, err := mgr.Acquire(t.Context(), ks)
		require.NoError(t, err)
		require.Equal(t, gcid.ServerID, h.Domain().ServerID())
		h.Release()
	}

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
	var survivor uint64
	require.NoError(t, dbBeta.QueryRow("SELECT CONNECTION_ID()").Scan(&survivor))
	require.Equal(t, betaConnID, survivor, "ks_beta must survive KILL without reconnecting")

	// Closing both pools releases handles so eviction reclaims both runtimes.
	require.NoError(t, dbAlpha.Close())
	require.NoError(t, dbBeta.Close())
	require.Eventually(t, func() bool {
		return mgr.SnapshotStatus().WarmIdleKeyspaces == 2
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

	pool := hAlpha.Domain().SysSessionPool()
	internal, err := pool.Get()
	require.NoError(t, err)
	require.True(t, smAlpha.ContainsInternalSession(internal))
	require.False(t, smBeta.ContainsInternalSession(internal))
	pool.Put(internal)
	require.False(t, smAlpha.ContainsInternalSession(internal))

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

func TestMultiKeyspaceSetNormalClosedConnIsolation(t *testing.T) {
	mgr := multiks.NewManager(multiks.Config{MaxActive: 4})
	defer mgr.Close()

	cfg := config.NewConfig()
	cfg.Host = "127.0.0.1"
	cfg.Port = 0
	cfg.Socket = ""
	cfg.Status.ReportStatus = false
	cfg.MultiKeyspace.Enabled = true

	svr, err := server.NewMultiKeyspaceServer(cfg, multiks.NewDriver(mgr))
	require.NoError(t, err)
	defer svr.Close()

	svr.SetNormalClosedConn("ks_alpha", "gw-1", "killed-alpha")
	svr.SetNormalClosedConn("ks_beta", "gw-1", "killed-beta")
	require.Equal(t, "killed-alpha", svr.GetNormalClosedConn("ks_alpha", "gw-1"))
	require.Equal(t, "killed-beta", svr.GetNormalClosedConn("ks_beta", "gw-1"))
	require.Empty(t, svr.GetNormalClosedConn("ks_gamma", "gw-1"))
}

func TestMultiKeyspaceStarterUsernamePolicy(t *testing.T) {
	if !kerneltype.IsNextGen() {
		t.Skip("starter deploy mode is nextgen-only")
	}

	restoreConfig := config.RestoreFunc()
	originalMode := deploymode.Get()
	t.Cleanup(func() {
		restoreConfig()
		require.NoError(t, deploymode.Set(originalMode))
	})
	require.NoError(t, deploymode.Set(deploymode.Starter))
	config.UpdateGlobal(func(conf *config.Config) {
		conf.KeyspaceName = "unrelated_global_ks"
		conf.MultiKeyspace.Enabled = true
	})

	_, addr := startTestMultiKSServer(t, map[string]uint32{"ks_alpha": 101, "ks_beta": 102})

	dbAlpha, err := sql.Open("mysql", fmt.Sprintf("ks_alpha.root@tcp(%s)/", addr))
	require.NoError(t, err)
	defer dbAlpha.Close()
	dbBeta, err := sql.Open("mysql", fmt.Sprintf("ks_beta.root@tcp(%s)/", addr))
	require.NoError(t, err)
	defer dbBeta.Close()

	_, err = dbAlpha.Exec("CREATE USER 'bare_user'@'%'")
	require.Error(t, err)
	require.Contains(t, err.Error(), "ks_alpha")

	_, err = dbAlpha.Exec("CREATE USER 'ks_beta.appuser'@'%'")
	require.Error(t, err)
	require.Contains(t, err.Error(), "ks_alpha")

	_, err = dbAlpha.Exec("CREATE USER 'ks_alpha.appuser'@'%' IDENTIFIED BY 'pass_a'")
	require.NoError(t, err)
	_, err = dbBeta.Exec("CREATE USER 'ks_beta.appuser'@'%' IDENTIFIED BY 'pass_b'")
	require.NoError(t, err)
	_, err = dbAlpha.Exec("CREATE USER 'ks_alpha.attr_user'@'%'")
	require.NoError(t, err)
	_, err = dbBeta.Exec("CREATE USER 'ks_beta.attr_user'@'%'")
	require.NoError(t, err)

	// Direct prefix login succeeds.
	dbAlphaUser, err := sql.Open("mysql", fmt.Sprintf("ks_alpha.appuser:pass_a@tcp(%s)/", addr))
	require.NoError(t, err)
	defer dbAlphaUser.Close()
	var currentUser string
	require.NoError(t, dbAlphaUser.QueryRow("SELECT CURRENT_USER()").Scan(&currentUser))
	require.Equal(t, "ks_alpha.appuser@%", currentUser)

	// Bare username with connection attribute keyspace=ks_alpha resolves via ks_alpha prefix variant.
	require.NoError(t, mysqlHandshakeWithKeyspaceAttr(addr, "attr_user", "ks_alpha"))

	// Mismatched prefix username with connection attribute keyspace=ks_alpha must be rejected.
	err = mysqlHandshakeWithKeyspaceAttr(addr, "ks_beta.attr_user", "ks_alpha")
	require.Error(t, err)
	require.Contains(t, err.Error(), "prefix")
}

func mysqlHandshakeWithKeyspaceAttr(addr, user, ksAttr string) error {
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	readPkt := func() ([]byte, byte, error) {
		var hdr [4]byte
		if _, err := io.ReadFull(conn, hdr[:]); err != nil {
			return nil, 0, err
		}
		pktLen := int(hdr[0]) | int(hdr[1])<<8 | int(hdr[2])<<16
		payload := make([]byte, pktLen)
		if _, err := io.ReadFull(conn, payload); err != nil {
			return nil, 0, err
		}
		return payload, hdr[3], nil
	}

	_, seq, err := readPkt()
	if err != nil {
		return err
	}

	const (
		clientProtocol41       = 1 << 9
		clientSecureConnection = 1 << 15
		clientPluginAuth       = 1 << 19
		clientConnectAtts      = 1 << 20
	)
	capFlags := uint32(clientProtocol41 | clientSecureConnection | clientPluginAuth | clientConnectAtts)
	var body bytes.Buffer
	var hdr [32]byte
	binary.LittleEndian.PutUint32(hdr[0:4], capFlags)
	binary.LittleEndian.PutUint32(hdr[4:8], 1<<24)
	hdr[8] = 45
	body.Write(hdr[:])
	body.WriteString(user)
	body.WriteByte(0)
	body.WriteByte(0) // empty auth response
	body.WriteString("mysql_native_password")
	body.WriteByte(0)

	var attrs bytes.Buffer
	attrs.WriteByte(byte(len("keyspace")))
	attrs.WriteString("keyspace")
	attrs.WriteByte(byte(len(ksAttr)))
	attrs.WriteString(ksAttr)
	body.WriteByte(byte(attrs.Len()))
	body.Write(attrs.Bytes())

	pktLen := body.Len()
	out := make([]byte, 4+pktLen)
	out[0] = byte(pktLen)
	out[1] = byte(pktLen >> 8)
	out[2] = byte(pktLen >> 16)
	out[3] = seq + 1
	copy(out[4:], body.Bytes())
	if _, err := conn.Write(out); err != nil {
		return err
	}

	resp, _, err := readPkt()
	if err != nil {
		return err
	}
	if len(resp) > 0 && resp[0] == 0xff {
		if len(resp) >= 9 && resp[3] == '#' {
			return fmt.Errorf("%s", string(resp[9:]))
		}
		return fmt.Errorf("mysql error packet: %x", resp)
	}
	return nil
}

func TestMultiKeyspaceSessionResourceGroup(t *testing.T) {
	m, addr := startTestMultiKSServer(t, map[string]uint32{"ks": 0})
	driver := multiks.NewDriver(m)
	tenant := multiks.CloudTenantContext{KeyspaceName: "ks", KeyspaceID: 42}
	for _, group := range []string{"default", "rg", "export"} {
		if group == "rg" {
			tenant.ResourceGroup = group
		}
		if group == "export" {
			tenant.ExportID = group
		}
		_, err := m.Reserve(t.Context(), tenant, false, false)
		require.NoError(t, err)
		tc, err := driver.OpenCtx(t.Context(), 1, 0, 45, "", "ks", nil, nil)
		require.NoError(t, err)
		require.Equal(t, group, tc.GetSessionVars().ResourceGroupName)
		require.Equal(t, group, tc.GetSessionVars().StmtCtx.ResourceGroupName)
		if group != "default" {
			vars := tc.GetSessionVars()
			vars.SetResourceGroupName("other")
			require.Equal(t, group, vars.ResourceGroupName)
		}
		require.NoError(t, tc.Close())
		db, err := sql.Open("mysql", fmt.Sprintf("ks.root@tcp(%s)/", addr))
		require.NoError(t, err)
		var actual string
		if group == "default" {
			_, err = db.Exec(`UPDATE mysql.user SET user_attributes='{"resource_group":"other"}' WHERE user='root'`)
			require.NoError(t, err)
			_, err = db.Exec("FLUSH PRIVILEGES")
			require.NoError(t, err)
		} else {
			require.NoError(t, db.QueryRow("SELECT CURRENT_RESOURCE_GROUP()").Scan(&actual))
			require.Equal(t, group, actual)
			_, err = db.Exec("SET RESOURCE GROUP `default`")
			require.NoError(t, err)
		}
		err = db.QueryRow("SELECT /*+ RESOURCE_GROUP(`default`) */ CURRENT_RESOURCE_GROUP()").Scan(&actual)
		require.NoError(t, db.Close())
		require.NoError(t, err)
		require.Equal(t, group, actual)
	}
}
