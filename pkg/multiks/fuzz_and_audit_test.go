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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/multiks"
	"github.com/pingcap/tidb/pkg/session"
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
