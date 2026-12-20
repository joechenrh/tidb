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
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/session/sessmgr"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/stretchr/testify/require"
)

func newPlacementManager() *Manager {
	return NewManager(Config{MaxActive: 1, SweepInterval: time.Second}, WithHydrateFunc(func(context.Context, string) (kv.Storage, *domain.Domain, error) {
		return nil, domain.NewMockDomain(), nil
	}), WithCloseRuntimeFunc(func(kv.Storage, *domain.Domain) {}))
}

func TestPlacementReserve(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newPlacementManager()
		defer m.Close()
		ctx := t.Context()
		tenant := CloudTenantContext{
			KeyspaceName: "ks", KeyspaceID: 42, TenantID: "t", ProjectID: "p", ClusterID: "c",
			ExportID: "export", ResourceGroup: "group", PlacementEpoch: 1, MaxIdleTimeout: time.Second,
		}
		result, err := m.Reserve(ctx, tenant, true, true)
		require.NoError(t, err)
		require.Equal(t, PlacementResult{Keyspace: "ks", State: "authorized", PlacementEpoch: 1, Pinned: true, Warmed: true}, result)
		h, err := m.Acquire(ctx, "ks")
		require.NoError(t, err)
		require.Equal(t, tenant, h.TenantContext())
		require.Equal(t, "export", tenant.EffectiveResourceGroup())
		tenant.ExportID = ""
		require.Equal(t, "group", tenant.EffectiveResourceGroup())
		tenant.ResourceGroup = ""
		require.Equal(t, "42", tenant.EffectiveResourceGroup())
		tenant.KeyspaceID = 0
		_, err = m.Reserve(ctx, tenant, true, false)
		require.NoError(t, err)
		require.Equal(t, "export", h.TenantContext().ExportID)
		rpc, ok := m.AcquireHydratedForRPC("ks", 0)
		require.True(t, ok)
		require.Equal(t, uint32(42), rpc.TenantContext().KeyspaceID)
		rpc.Release()
		h.Release()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		require.Zero(t, m.EvictIdleNow())
		_, err = m.Acquire(ctx, "other")
		require.ErrorIs(t, err, errMaxActiveKeyspacesReached)
		st := m.SnapshotStatus().Runtimes[0]
		require.True(t, st.Pinned)
		require.Equal(t, uint64(1), st.PlacementEpoch)
		_, err = m.Reserve(ctx, tenant, false, false)
		require.NoError(t, err)
		time.Sleep(time.Second)
		synctest.Wait()
		require.Zero(t, m.SnapshotStatus().TotalHydrated)
	})
}

func TestPlacementDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newPlacementManager()
		defer m.Close()
		ctx := t.Context()
		tenant := CloudTenantContext{KeyspaceName: "ks", PlacementEpoch: 1}
		_, err := m.Reserve(ctx, tenant, true, false)
		require.NoError(t, err)
		h, err := m.Acquire(ctx, "ks")
		require.NoError(t, err)
		done := make(chan error, 1)
		go func() { _, err := m.Drain(ctx, "ks", 1); done <- err }()
		synctest.Wait()
		_, err = m.Acquire(ctx, "ks")
		require.ErrorIs(t, err, ErrKeyspaceDraining)
		snap := m.SnapshotStatus()
		require.Equal(t, 1, snap.DrainingKeyspaces)
		require.Equal(t, "draining", snap.Runtimes[0].State)
		h.Release()
		require.NoError(t, <-done)
		result, err := m.Drain(ctx, "ks", 1)
		require.NoError(t, err)
		require.Equal(t, PlacementResult{Keyspace: "ks", State: "revoked", PlacementEpoch: 1}, result)
		_, err = m.Acquire(ctx, "ks")
		require.ErrorIs(t, err, ErrKeyspaceRevoked)
		require.Zero(t, m.SnapshotStatus().TotalHydrated)
		require.Equal(t, int64(1), m.SnapshotStatus().TotalHydrations)
		_, err = m.Revoke("ks", 1)
		require.NoError(t, err)
		_, err = m.Reserve(ctx, tenant, false, false)
		require.ErrorIs(t, err, ErrStalePlacementEpoch)
		tenant.PlacementEpoch++
		_, err = m.Reserve(ctx, tenant, false, false)
		require.NoError(t, err)
		h, err = m.Acquire(ctx, "ks")
		require.NoError(t, err)
		go func() { _, err := m.Drain(ctx, "ks", 2); done <- err }()
		synctest.Wait()
		tenant.PlacementEpoch++
		_, err = m.Reserve(ctx, tenant, false, false)
		require.NoError(t, err)
		require.ErrorIs(t, <-done, ErrStalePlacementEpoch)
		result, err = m.Revoke("ks", 3)
		require.NoError(t, err)
		require.Equal(t, PlacementResult{Keyspace: "ks", State: "revoked", PlacementEpoch: 3, Warmed: true}, result)
		go func() { _, err := m.Drain(ctx, "ks", 3); done <- err }()
		synctest.Wait()
		_, ok := m.AcquireHydratedForRPC("ks", 0)
		require.False(t, ok)
		h.Release()
		require.NoError(t, <-done)
		require.Zero(t, m.SnapshotStatus().TotalHydrated)
	})
}

func TestPlacementColdDrain(t *testing.T) {
	for _, supersede := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			resume := make(chan struct{})
			closing := make(chan struct{})
			finishClose := make(chan struct{})
			m := NewManager(Config{}, WithHydrateFunc(func(context.Context, string) (kv.Storage, *domain.Domain, error) {
				<-resume
				return nil, nil, nil
			}), WithCloseRuntimeFunc(func(kv.Storage, *domain.Domain) {
				select {
				case <-closing:
					return
				default:
					close(closing)
					<-finishClose
				}
			}))
			defer m.Close()
			result, done := make(chan error, 1), make(chan error, 1)
			go func() { _, err := m.Acquire(t.Context(), "ks"); result <- err }()
			synctest.Wait()
			go func() { _, err := m.Drain(t.Context(), "ks", 1); done <- err }()
			synctest.Wait()
			close(resume)
			<-closing
			synctest.Wait()
			require.Empty(t, done)
			require.Zero(t, m.SnapshotStatus().TotalHydrated)
			warmed := make(chan error, 1)
			if supersede {
				go func() {
					_, err := m.Reserve(t.Context(), CloudTenantContext{KeyspaceName: "ks", PlacementEpoch: 2}, false, true)
					warmed <- err
				}()
				synctest.Wait()
			}
			close(finishClose)
			require.ErrorIs(t, <-result, ErrKeyspaceDraining)
			if supersede {
				require.ErrorIs(t, <-done, ErrStalePlacementEpoch)
				require.NoError(t, <-warmed)
				require.Equal(t, uint64(2), m.SnapshotStatus().Runtimes[0].PlacementEpoch)
			} else {
				require.NoError(t, <-done)
				require.Zero(t, m.SnapshotStatus().TotalHydrations)
			}
		})
	}
}

type placementSessions struct {
	sessmgr.Manager
	proc sessmgr.ProcessInfo
}

func (s *placementSessions) ShowProcessList() map[uint64]*sessmgr.ProcessInfo {
	return map[uint64]*sessmgr.ProcessInfo{1: &s.proc}
}

func TestPlacementConnectedIdle(t *testing.T) {
	store, err := mockstore.NewMockStore(mockstore.WithStoreType(mockstore.EmbedUnistore))
	require.NoError(t, err)
	m := NewManager(Config{}, WithHydrateFunc(func(ctx context.Context, _ string) (kv.Storage, *domain.Domain, error) {
		dom, err := session.BootstrapThinKeyspaceSession(ctx, store, session.ThinBootstrapOptions{RunDDL: true, LazyDDL: true})
		return store, dom, err
	}))
	defer m.Close()
	sm := &placementSessions{}
	m.SetSessionManagerFactory(func(string, *domain.Domain) sessmgr.Manager { return sm })
	h, err := m.Acquire(t.Context(), "ks")
	require.NoError(t, err)
	defer h.Release()
	sm.proc.Command = mysql.ComSleep
	snap := m.SnapshotStatus()
	require.Equal(t, 1, snap.ConnectedIdleKeyspaces)
	require.Equal(t, "connected_idle", snap.Runtimes[0].State)
	sm.proc.State = mysql.ServerStatusInTrans
	snap = m.SnapshotStatus()
	require.Equal(t, 1, snap.Runtimes[0].InTransConns)
	require.Equal(t, "active", snap.Runtimes[0].State)
	sm.proc.State = 0
	sm.proc.Command = mysql.ComQuery
	require.Equal(t, 1, m.SnapshotStatus().ActiveKeyspaces)
}

func TestPlacementHandler(t *testing.T) {
	m := newPlacementManager()
	defer m.Close()
	check := func(method, action, body string, code int) {
		t.Helper()
		w := httptest.NewRecorder()
		m.PlacementHandler()(w, httptest.NewRequest(method, "/multi-keyspace/placements/ks/"+action, strings.NewReader(body)))
		require.Equal(t, code, w.Code)
		if code == http.StatusOK {
			require.Contains(t, w.Body.String(), `"keyspace":"ks"`)
			require.NotContains(t, w.Body.String(), "runtimes")
		}
	}
	check("GET", "reserve", "", 405)
	check("POST", "bad", "{}", 400)
	check("POST", "reserve", `{"keyspace":"other","placement_epoch":1}`, 400)
	check("POST", "reserve", `{"placement_epoch":1,"pin":true,"warm":true}`, 200)
	require.True(t, m.SnapshotStatus().Runtimes[0].Pinned)
	check("POST", "drain", `{"epoch":1,"timeout":"bad"}`, 400)
	h, err := m.Acquire(t.Context(), "ks")
	require.NoError(t, err)
	check("POST", "drain", `{"epoch":1,"timeout":"1ns"}`, 504)
	h.Release()
	check("POST", "drain", `{"epoch":1}`, 200)
	check("POST", "reserve", `{"placement_epoch":1}`, 409)
	check("POST", "reserve", `{"placement_epoch":2,"warm":true}`, 200)
	check("POST", "revoke", `{"epoch":1}`, 409)
	check("POST", "revoke", `{"epoch":2}`, 200)
	require.Zero(t, m.SnapshotStatus().TotalHydrated)
}

func TestPlacementWarmRollback(t *testing.T) {
	m := newPlacementManager()
	defer m.Close()
	old := CloudTenantContext{KeyspaceName: "ks", PlacementEpoch: 1}
	_, err := m.Reserve(t.Context(), old, true, true)
	require.NoError(t, err)
	require.False(t, m.EvictKeyspace("ks"))
	next := CloudTenantContext{KeyspaceName: "other", PlacementEpoch: 2}
	_, err = m.Reserve(t.Context(), next, true, true)
	require.ErrorIs(t, err, errMaxActiveKeyspacesReached)
	require.Nil(t, m.placements["other"])
	next.PlacementEpoch = 1
	_, err = m.Reserve(t.Context(), next, false, false)
	require.NoError(t, err)
	next.PlacementEpoch++
	_, err = m.Reserve(t.Context(), next, true, true)
	require.ErrorIs(t, err, errMaxActiveKeyspacesReached)
	require.False(t, m.placements["other"].pinned)
	require.EqualValues(t, 1, m.placements["other"].ctx.PlacementEpoch)
}

func TestPlacementRequired(t *testing.T) {
	defer config.RestoreFunc()()
	require.False(t, config.NewConfig().MultiKeyspace.RequirePlacement)
	config.UpdateGlobal(func(c *config.Config) { c.MultiKeyspace.RequirePlacement = true })
	m := NewManager(ConfigFromGlobal(), WithHydrateFunc(func(context.Context, string) (kv.Storage, *domain.Domain, error) {
		return nil, nil, context.Canceled
	}))
	defer m.Close()
	_, err := m.Acquire(t.Context(), "ks")
	require.ErrorContains(t, err, "placement required")
	_, err = m.Reserve(t.Context(), CloudTenantContext{KeyspaceName: "ks"}, true, true)
	require.ErrorIs(t, err, context.Canceled)
	_, err = m.Acquire(t.Context(), "ks")
	require.ErrorContains(t, err, "placement required")
}
