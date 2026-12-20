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

package session

import (
	"context"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/pingcap/tidb/pkg/util/timeutil"
	"github.com/stretchr/testify/require"
)

func TestThinQueryResult(t *testing.T) {
	store, err := mockstore.NewMockStore(mockstore.WithStoreType(mockstore.EmbedUnistore))
	require.NoError(t, err)
	defer store.Close()
	heavy := make(chan struct{}, 1)
	dom, err := BootstrapThinKeyspaceSession(t.Context(), store, ThinBootstrapOptions{RunDDL: true, LazyDDL: true, GlobalHeavyQuerySem: heavy})
	require.NoError(t, err)
	defer dom.Close()
	se, err := CreateSessionWithDomain(store, dom)
	require.NoError(t, err)
	defer se.Close()

	se.SetConnectionID(12345)
	checkActive := func(t *testing.T, want int64) {
		t.Helper()
		active, _, _ := dom.ThinMetrics()
		require.Equal(t, want, active)
	}

	MustExec(t, se, "create table test.t (a int primary key)")
	rs := MustExecToRecodeSet(t, se, "select * from test.t")
	checkActive(t, 1)
	require.Implements(t, (*sqlexec.DetachableRecordSet)(nil), rs)
	se.GetSessionVars().SetStatusFlag(mysql.ServerStatusCursorExists, true)
	cursor, detached, err := rs.(sqlexec.DetachableRecordSet).TryDetach()
	require.NoError(t, err)
	require.True(t, detached)
	checkActive(t, 0)
	require.Empty(t, heavy)
	t.Run("lazy cursor", func(t *testing.T) {
		chk := cursor.NewChunk(nil)
		heavy <- struct{}{}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		err := cursor.Next(ctx, chk)
		<-heavy
		require.ErrorIs(t, err, context.Canceled)
		checkActive(t, 0)
		_, before := dom.ThinQueryTotals()
		require.NoError(t, cursor.Next(t.Context(), chk))
		_, after := dom.ThinQueryTotals()
		require.Equal(t, before+1, after)
		require.Empty(t, heavy)
		checkActive(t, 0)
	})
	require.NoError(t, cursor.Close())
	se.GetSessionVars().SetStatusFlag(mysql.ServerStatusCursorExists, false)
	checkActive(t, 0)

	t.Run("point get detach", func(t *testing.T) {
		release, err := dom.AcquireThinQuerySlot(t.Context(), true)
		require.NoError(t, err)
		defer release()
		mock := &detachablePointGet{onNext: func() {
			checkActive(t, 1)
			require.Len(t, heavy, 1)
		}}
		result := &thinPointGetResult{pointGetResult: mock, slot: &thinQuerySlot{dom: dom, heavy: true, releaseFn: release}}
		cursor, ok, err := result.TryDetach()
		require.NoError(t, err)
		require.True(t, ok)
		checkActive(t, 0)
		require.Empty(t, heavy)
		require.NoError(t, cursor.Next(t.Context(), nil))
		checkActive(t, 0)
		require.Empty(t, heavy)
	})

	t.Run("point get error", func(t *testing.T) {
		id, _, _, err := se.PrepareStmt("select * from test.t where a = 1")
		require.NoError(t, err)
		rs, err := se.ExecutePreparedStmt(t.Context(), id, nil)
		require.NoError(t, err)
		require.NoError(t, rs.Close())
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/statementRUPointGetErrorForTest", "return(12345)")
		rs, err = se.ExecutePreparedStmt(t.Context(), id, nil)
		require.ErrorContains(t, err, "statement RU PointGet test error")
		checkActive(t, 0)
		require.True(t, rs == nil)
	})

	rs = MustExecToRecodeSet(t, se, "select 1")
	checkActive(t, 1)
	finisher, ok := rs.(interface{ Finish() error })
	require.True(t, ok)
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/session/finishStmtError", "return(12345)")
	require.ErrorContains(t, finisher.Finish(), "occur an error after finishStmt")
	checkActive(t, 1)
	for range 2 {
		require.NoError(t, rs.Close())
		checkActive(t, 0)
	}
}

type detachablePointGet struct {
	pointGetResult
	onNext func()
}

func (r *detachablePointGet) TryDetach() (sqlexec.RecordSet, bool, error) {
	return r, true, nil
}

func (r *detachablePointGet) Next(context.Context, *chunk.Chunk) error {
	r.onNext()
	return nil
}

func TestClassifyThinDDL(t *testing.T) {
	p := parser.New()
	for _, sql := range []string{
		"ALTER TABLE t ADD COLUMN a INT",
		"CREATE TABLE t (a INT)",
		"CREATE INDEX idx ON t (a)",
		"DROP TABLE t",
	} {
		stmt, err := p.ParseOneStmt(sql, "", "")
		require.NoError(t, err)
		guard, heavy := classifyThinQuery(stmt, nil)
		require.False(t, guard, sql)
		require.False(t, heavy, sql)
	}
}

func TestClassifyThinQuery(t *testing.T) {
	p := parser.New()
	for _, tc := range []struct {
		sql   string
		heavy bool
	}{
		{"SELECT v FROM t WHERE id = ?", false},
		{"INSERT INTO t VALUES (?, ?)", false},
		{"UPDATE t SET v=1", true},
		{"DELETE FROM t", true},
		{"SELECT * FROM t LIMIT 1000", false},
		{"SELECT * FROM t LIMIT 1001", true},
		{"SELECT * FROM t LIMIT ?", true},
		{"WITH u AS (SELECT 1) SELECT * FROM u LIMIT 1", true},
		{"INSERT INTO t VALUES " + strings.Repeat("(1),", 100) + "(1)", true},
		{"INSERT INTO t SELECT * FROM u", true},
		{"SELECT t.v FROM t JOIN u ON t.id = u.id WHERE t.id = ?", true},
		{"SELECT COUNT(*) FROM t WHERE id = ?", true},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmt, err := p.ParseOneStmt(tc.sql, "", "")
			require.NoError(t, err)
			prepared := &plannercore.PlanCacheStmt{PreparedAst: &ast.Prepared{Stmt: stmt}}
			vars := &variable.SessionVars{
				PreparedStmts:        map[uint32]any{1: prepared},
				PreparedStmtNameToID: map[string]uint32{"s": 1},
			}
			for name, exec := range map[string]*ast.ExecuteStmt{
				"binary": {PrepStmt: prepared},
				"named":  {Name: "s"},
			} {
				t.Run(name, func(t *testing.T) {
					guard, heavy := classifyThinQuery(exec, vars)
					require.True(t, guard)
					require.Equal(t, tc.heavy, heavy)
				})
			}
		})
	}
}

func TestThinRejectsIncompatibleSystemTZ(t *testing.T) {
	st, err := mockstore.NewMockStore(mockstore.WithStoreType(mockstore.EmbedUnistore))
	require.NoError(t, err)
	defer st.Close()
	before, _ := timeutil.GetSystemTZ()
	sysTZ := variable.GetSysVar(vardef.SystemTimeZone).Value
	cacheSize := vardef.SchemaCacheSize.Load()
	dom, err := BootstrapThinKeyspaceSession(t.Context(), st, ThinBootstrapOptions{})
	require.NoError(t, err)
	defer dom.Close()
	after, _ := timeutil.GetSystemTZ()
	require.Equal(t, before, after)
	require.Equal(t, sysTZ, variable.GetSysVar(vardef.SystemTimeZone).Value)
	require.Equal(t, cacheSize, vardef.SchemaCacheSize.Load())
	se, err := CreateSessionWithDomain(st, dom)
	require.NoError(t, err)
	defer se.Close()
	MustExec(t, se, "update mysql.tidb set variable_value=if(variable_value='UTC','Asia/Tokyo','UTC') where variable_name='system_tz'")
	require.ErrorContains(t, validateAndInitThinSystemDBBaseline(t.Context(), st, dom), "system_tz")
}

func TestThinConcurrencyDefaults(t *testing.T) {
	for _, tc := range []struct {
		persisted      map[string]string
		executor, scan string
	}{
		{nil, "2", "4"},
		{map[string]string{vardef.TiDBExecutorConcurrency: "7", vardef.TiDBDistSQLScanConcurrency: "9"}, "7", "9"},
	} {
		cache, _, _ := variable.SysVarCacheValuesAndHooks(tc.persisted, true)
		require.Equal(t, tc.executor, cache[vardef.TiDBExecutorConcurrency])
		require.Equal(t, tc.scan, cache[vardef.TiDBDistSQLScanConcurrency])
	}
}
