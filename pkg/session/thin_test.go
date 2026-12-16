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
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/stretchr/testify/require"
)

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
