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
	"testing"

	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/stretchr/testify/require"
)

func TestThinQueryResult(t *testing.T) {
	store, err := mockstore.NewMockStore(mockstore.WithStoreType(mockstore.EmbedUnistore))
	require.NoError(t, err)
	defer store.Close()
	dom, err := BootstrapThinKeyspaceSession(t.Context(), store, ThinBootstrapOptions{RunDDL: true, LazyDDL: true})
	require.NoError(t, err)
	defer dom.Close()
	se, err := CreateSessionWithDomain(store, dom)
	require.NoError(t, err)
	defer se.Close()

	se.SetConnectionID(12345)
	checkActive := func(want int64) {
		t.Helper()
		active, _, _ := dom.ThinMetrics()
		require.Equal(t, want, active)
	}

	MustExec(t, se, "create table test.t (a int)")
	rs := MustExecToRecodeSet(t, se, "select * from test.t")
	checkActive(1)
	require.Implements(t, (*sqlexec.DetachableRecordSet)(nil), rs)
	se.GetSessionVars().SetStatusFlag(mysql.ServerStatusCursorExists, true)
	cursor, detached, err := rs.(sqlexec.DetachableRecordSet).TryDetach()
	require.NoError(t, err)
	require.True(t, detached)
	require.NoError(t, cursor.Close())
	se.GetSessionVars().SetStatusFlag(mysql.ServerStatusCursorExists, false)
	checkActive(0)

	rs = MustExecToRecodeSet(t, se, "select 1")
	checkActive(1)
	finisher, ok := rs.(interface{ Finish() error })
	require.True(t, ok)
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/session/finishStmtError", "return(12345)")
	require.ErrorContains(t, finisher.Finish(), "occur an error after finishStmt")
	checkActive(1)
	for range 2 {
		require.NoError(t, rs.Close())
		checkActive(0)
	}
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
