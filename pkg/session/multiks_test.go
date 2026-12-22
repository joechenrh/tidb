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

	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/sessionctx/variable"
	"github.com/pingcap/tidb/pkg/store/mockstore"
	"github.com/pingcap/tidb/pkg/util/timeutil"
	"github.com/stretchr/testify/require"
)

func TestMultiKSRejectsIncompatibleSystemTZ(t *testing.T) {
	st, err := mockstore.NewMockStore(mockstore.WithStoreType(mockstore.EmbedUnistore))
	require.NoError(t, err)
	defer st.Close()
	before, _ := timeutil.GetSystemTZ()
	sysTZ := variable.GetSysVar(vardef.SystemTimeZone).Value
	cacheSize := vardef.SchemaCacheSize.Load()
	dom, err := BootstrapSessionMultiKS(t.Context(), st, MultiKSBootstrapOptions{})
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
	require.ErrorContains(t, validateAndInitMultiKSSystemDBBaseline(t.Context(), st, dom), "system_tz")
}

func TestMultiKSConcurrencyDefaults(t *testing.T) {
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
