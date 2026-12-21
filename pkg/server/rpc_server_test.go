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

package server

import (
	"context"
	"testing"

	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/tikvpb"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/session/sessionapi"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/util/memory"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestUnsupportedTiKVRPC(t *testing.T) {
	var srv tikvpb.TikvServer = &rpcServer{}
	ctx := context.Background()
	calls := map[string]func() error{
		"prewrite": func() error {
			_, err := srv.KvPrewrite(ctx, &kvrpcpb.PrewriteRequest{})
			return err
		},
		"commit": func() error {
			_, err := srv.KvCommit(ctx, &kvrpcpb.CommitRequest{})
			return err
		},
		"raw get": func() error {
			_, err := srv.RawGet(ctx, &kvrpcpb.RawGetRequest{})
			return err
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			var err error
			require.NotPanics(t, func() { err = call() })
			require.Equal(t, codes.Unimplemented, status.Code(err))
		})
	}
}

type rpcMemoryGuard struct {
	tracker *memory.Tracker
}

func (g rpcMemoryGuard) MemTracker() *memory.Tracker { return g.tracker }

func (rpcMemoryGuard) Admit(context.Context, ast.StmtNode, *variable.SessionVars) (domain.QuerySlot, error) {
	return nil, nil
}

func TestRPCServerThinMemory(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(c *config.Config) {
		c.MultiKeyspace.Enabled = true
		c.MultiKeyspace.PerQueryMemQuotaMB = 8
	})
	st, err := mockstore.NewMockStore(mockstore.WithStoreType(mockstore.EmbedUnistore))
	require.NoError(t, err)
	defer st.Close()
	guard := rpcMemoryGuard{tracker: memory.NewTracker(memory.LabelForSession, 64<<20)}
	dom, err := session.BootstrapThinKeyspaceSession(t.Context(), st, session.ThinBootstrapOptions{QueryGuard: guard})
	require.NoError(t, err)
	defer dom.Close()
	se, _, err := (&rpcServer{dom: dom}).createSession(nil)
	require.NoError(t, err)
	defer se.Close()
	tracker := se.GetSessionVars().StmtCtx.MemTracker
	defer tracker.Detach()
	require.EqualValues(t, 8<<20, tracker.GetBytesLimit())
	before := guard.MemTracker().BytesConsumed()
	tracker.Consume(123)
	require.Equal(t, before+123, guard.MemTracker().BytesConsumed())
	tracker.Consume(-123)
}

func TestInternalSessionIsolation(t *testing.T) {
	st, err := mockstore.NewMockStore(mockstore.WithStoreType(mockstore.EmbedUnistore))
	require.NoError(t, err)
	defer st.Close()
	dom, err := session.BootstrapThinKeyspaceSession(t.Context(), st, session.ThinBootstrapOptions{})
	require.NoError(t, err)
	defer dom.Close()
	s := &Server{}
	a := s.newKeyspaceSessionManager("a", dom)
	b := s.newKeyspaceSessionManager("b", nil)
	dom.InfoSyncer().SetSessionManager(a)
	res, err := dom.SysSessionPool().Get()
	require.NoError(t, err)
	defer dom.SysSessionPool().Put(res)
	require.True(t, a.ContainsInternalSession(res))
	require.False(t, b.ContainsInternalSession(res))
	se := res.(sessionapi.Session)
	ctx := kv.WithInternalSourceType(t.Context(), kv.InternalTxnOthers)
	_, err = se.Execute(ctx, "begin")
	require.NoError(t, err)
	defer se.RollbackTxn(ctx)
	txn, err := se.Txn(true)
	require.NoError(t, err)
	require.Contains(t, a.GetInternalSessionStartTSList(), txn.StartTS())
	require.Empty(t, b.GetInternalSessionStartTSList())
}
